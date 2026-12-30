package client

import (
	"context"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
)

type WriterOptions struct {
	BatchRows     int           // Default 4096.
	FlushInterval time.Duration // Default 10 ms from the first pending point.
}
type job struct {
	rows    []Point
	barrier chan struct{}
	stop    bool
}

// Writer batches a single table in admission order with bounded backpressure.
// It stops permanently at the first failed write.
type Writer struct {
	c         *Client
	table     Table
	opt       WriterOptions
	gate      chan struct{}
	closed    bool
	jobs      chan job
	done      chan struct{}
	err       error // published by closing done
	confirmed atomic.Uint64
}

func (c *Client) NewWriter(t Table, o WriterOptions) (*Writer, error) {
	if c.root.Err() != nil {
		return nil, ErrClosed
	}
	if !valid(t) || o.BatchRows < 0 || o.BatchRows > wire.MaxRows || o.FlushInterval < 0 {
		return nil, ErrInvalid
	}
	if o.BatchRows == 0 {
		o.BatchRows = wire.MaxRows
	}
	if o.FlushInterval == 0 {
		o.FlushInterval = 10 * time.Millisecond
	}
	w := &Writer{c: c, table: t, opt: o, gate: make(chan struct{}, 1), jobs: make(chan job, 4), done: make(chan struct{})}
	go w.run()
	return w, nil
}

func (w *Writer) status() error {
	if w.err != nil {
		return w.err
	}
	return ErrClosed
}
func (w *Writer) enqueue(ctx context.Context, j job) error {
	select {
	case w.gate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return w.status()
	}
	defer func() { <-w.gate }()
	select {
	case <-w.done:
		return w.status()
	default:
	}
	if w.closed {
		return ErrClosed
	}
	if len(j.rows) > 0 {
		rows := make([]Point, len(j.rows))
		for i, p := range j.rows {
			if i > 0 && rows[i-1].Tag == p.Tag {
				p.Tag = rows[i-1].Tag
			} else {
				p.Tag = strings.Clone(p.Tag)
			}
			p.Text = strings.Clone(p.Text)
			rows[i] = p
		}
		j.rows = rows
	}
	if e := ctx.Err(); e != nil {
		return e
	}
	select {
	case w.jobs <- j:
		w.closed = j.stop
		select {
		case <-w.done:
			return w.status()
		default:
			return nil
		}
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return w.status()
	}
}

// Append copies one submission into the bounded queue. Its context controls
// admission only. Use Flush or Close for a durable acknowledgement.
func (w *Writer) Append(ctx context.Context, rows []Point) error {
	if len(rows) == 0 || len(rows) > wire.MaxRows {
		return ErrInvalid
	}
	size := 0
	for _, p := range rows {
		if !wire.ValidRow(w.table.Kind, p) {
			return ErrInvalid
		}
		size += len(p.Tag) + len(p.Text) + 22
		if size > wire.MaxBytes {
			return ErrInvalid
		}
	}
	return w.enqueue(ctx, job{rows: rows})
}

// Confirmed counts the prefix of points with durable receipts.
func (w *Writer) Confirmed() uint64 { return w.confirmed.Load() }
func (w *Writer) Flush(ctx context.Context) error {
	b := make(chan struct{})
	if e := w.enqueue(ctx, job{barrier: b}); e != nil {
		return e
	}
	select {
	case <-b:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return w.err
	}
}

// Close drains the queue. On timeout call Close again to obtain the final result.
func (w *Writer) Close(ctx context.Context) error {
	if e := w.enqueue(ctx, job{stop: true}); e != nil && e != ErrClosed {
		select {
		case <-w.done:
			return w.err
		default:
			return e
		}
	}
	select {
	case <-w.done:
		return w.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *Writer) run() {
	defer close(w.done)
	timer := time.NewTimer(w.opt.FlushInterval)
	timer.Stop()
	defer timer.Stop()
	rows := make([]Point, 0, w.opt.BatchRows)
	left := wire.MaxBytes - 16384
	flush := func() bool {
		if len(rows) == 0 {
			return true
		}
		timer.Stop()
		if e := w.c.Write(w.c.root, w.table, rows); e != nil {
			w.err = e
			return false
		}
		w.confirmed.Add(uint64(len(rows)))
		clear(rows)
		rows = rows[:0]
		left = wire.MaxBytes - 16384
		return true
	}
	for {
		select {
		case <-w.c.root.Done():
			w.err = ErrClosed
			return
		case <-timer.C:
			if !flush() {
				return
			}
		case j := <-w.jobs:
			if j.stop || j.barrier != nil {
				if !flush() {
					return
				}
				if j.stop {
					return
				}
				close(j.barrier)
				continue
			}
			for _, p := range j.rows {
				size := 22 + len(p.Tag) + len(p.Text)
				if left < size && !flush() {
					return
				}
				if len(rows) == 0 {
					timer.Reset(w.opt.FlushInterval)
				}
				rows = append(rows, p)
				left -= size
				if len(rows) == cap(rows) && !flush() {
					return
				}
			}
		}
	}
}
