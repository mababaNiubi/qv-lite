package client

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
)

type WriterOptions struct {
	BatchRows     int           // Default 4096. Caps shared physical batches for this source.
	FlushInterval time.Duration // Default 10 ms from the oldest unsubmitted row.
}

type job struct {
	rows   []Point
	holder *[]Point
	size   int
	bar    chan struct{}
	stop   bool
	arriv  time.Time
}

// Writer submits ordered points for one table with bounded per-source
// backpressure. Writers on the same Client and table share physical batches
// through a table coordinator, while Confirmed, Flush barriers, Close and
// failures remain scoped to each Writer's own admission prefix.
//
// A Writer stops permanently on an outcome-unknown failure (ErrUnknown) or a
// non-transient explicit server rejection of its batch. Outcome-unknown data is
// never replayed.
type Writer struct {
	c            *Client
	lane         *tableLane
	table        Table
	opt          WriterOptions
	slots        chan struct{} // admission semaphore: max 4 unsubmitted jobs per source
	done         chan struct{} // closed once by lane when settled/failed/closed
	closed       bool          // guarded by qmu
	err          error         // guarded by qmu, published on done close
	doneClosed   bool          // owned by lane goroutine
	inflightRows int           // owned by lane goroutine: staged + unconfirmed points

	qmu   sync.Mutex
	jobs  []job
	jhead int

	confirmed atomic.Uint64
	segs      []segItem // owned by lane goroutine after registration
}

// segItem is one contiguous piece of a Writer's admitted data, or a barrier/stop
// marker. Data segments point to a physical laneBatch whose state advances the
// durable prefix.
type segItem struct {
	b    *laneBatch
	n    int
	bar  chan struct{}
	stop bool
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
	l := c.tableLane(t)
	w := &Writer{
		c: c, lane: l, table: t, opt: o,
		slots: make(chan struct{}, 4), done: make(chan struct{}),
		jobs: make([]job, 0, 4),
	}
	l.addWriter(w)
	return w, nil
}

func (w *Writer) status() error {
	w.qmu.Lock()
	defer w.qmu.Unlock()
	if w.err != nil {
		return w.err
	}
	return ErrClosed
}

// enqueue copies the submission into Writer-owned memory and queues it in
// admission order. ctx controls admission only.
func (w *Writer) enqueue(ctx context.Context, j job) error {
	select {
	case w.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return w.status()
	}
	release := true
	defer func() {
		if release {
			<-w.slots
		}
	}()

	if len(j.rows) > 0 {
		holder := borrowRows(len(j.rows))
		rows := (*holder)[:len(j.rows)]
		// Intern tags within this submission so repeated series do not clone
		// strings once per point; text values are owned copies.
		var tags map[string]string
		if len(rows) > 16 {
			tags = make(map[string]string, 16)
		}
		for i, p := range j.rows {
			p.Kind = "" // Kind is carried by the physical batch header.
			if p.Tag != "" {
				if tags != nil {
					if s, ok := tags[p.Tag]; ok {
						p.Tag = s
					} else {
						s := strings.Clone(p.Tag)
						tags[p.Tag] = s
						p.Tag = s
					}
				} else if i > 0 && rows[i-1].Tag == p.Tag {
					p.Tag = rows[i-1].Tag
				} else {
					p.Tag = strings.Clone(p.Tag)
				}
			}
			if p.Text != "" {
				p.Text = strings.Clone(p.Text)
			}
			rows[i] = p
		}
		j.rows = rows
		j.holder = holder
		j.arriv = time.Now()
	}
	if err := ctx.Err(); err != nil {
		returnRows(j.holder)
		return err
	}
	w.qmu.Lock()
	if w.closed || w.err != nil {
		returnRows(j.holder)
		w.qmu.Unlock()
		return w.status()
	}
	if j.stop {
		w.closed = true
	}
	w.jobs = append(w.jobs, j)
	w.qmu.Unlock()
	release = false
	w.lane.notifyTransport()
	return nil
}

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
	return w.enqueue(ctx, job{rows: rows, size: size})
}

// Confirmed counts the prefix of points with durable persistence receipts.
func (w *Writer) Confirmed() uint64 { return w.confirmed.Load() }

func (w *Writer) Flush(ctx context.Context) error {
	b := make(chan struct{})
	if e := w.enqueue(ctx, job{bar: b}); e != nil {
		return e
	}
	select {
	case <-b:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		// The barrier may have succeeded just before Close finished.
		select {
		case <-b:
			return nil
		default:
		}
		return w.status()
	}
}

// Close drains data accepted before Close and returns nil only after that
// prefix is durably confirmed. On timeout call Close again with a fresh
// context; concurrent Close calls are safe and share the same drain.
func (w *Writer) Close(ctx context.Context) error {
	if e := w.enqueue(ctx, job{stop: true}); e != nil && e != ErrClosed {
		select {
		case <-w.done:
			return w.closeResult()
		default:
			return e
		}
	}
	select {
	case <-w.done:
		return w.closeResult()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *Writer) closeResult() error {
	w.qmu.Lock()
	defer w.qmu.Unlock()
	return w.err
}

// Reusable Point slices for submission copies. Pools store a holder pointer so
// borrowing and returning never allocate an interface-wrapped slice.
var rowPools = [4]sync.Pool{
	{New: func() any { r := make([]Point, 0, 64); return &r }},
	{New: func() any { r := make([]Point, 0, 512); return &r }},
	{New: func() any { r := make([]Point, 0, 2048); return &r }},
	{New: func() any { r := make([]Point, 0, wire.MaxRows); return &r }},
}

func rowPoolIdx(n int) int {
	switch {
	case n <= 64:
		return 0
	case n <= 512:
		return 1
	case n <= 2048:
		return 2
	default:
		return 3
	}
}

func borrowRows(n int) *[]Point {
	return rowPools[rowPoolIdx(n)].Get().(*[]Point)
}

func returnRows(holder *[]Point) {
	if holder == nil {
		return
	}
	i := rowPoolIdx(cap(*holder))
	clear(*holder)
	*holder = (*holder)[:0]
	rowPools[i].Put(holder)
}
