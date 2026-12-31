// Overlay fragment. Use one producer, one Client and the same ordered
// schedule for both organizations of the SDK buffers.
package main

// DRIVER
func paced(start, end time.Time, offsets []atomic.Int64, stopped *atomic.Bool, fail func(error)) {
	c := open()
	defer c.Close()
	var sources [12][]string
	for i := range sources {
		sources[i] = tags(i)
	}
	type timing struct {
		k         int
		due, call time.Time
	}
	rows := make([]client.Point, batch)
	for ix, n := range []int{6, 1, 1, 6, 1, 6, 6, 1, 1} {
		var delivery, planned, request, late hist
		var signals, postNS atomic.Uint64
		var err error
		slots := make([]chan timing, n)
		writers := make([]*client.Writer, n)
		started := time.Now()
		for q := range n {
			slots[q] = make(chan timing, 64)
			w, e := c.NewWriter(table, client.WriterOptions{Probe: func(count int, d time.Duration, early bool) {
				if early {
					signals.Add(1)
				}
				request.add(d)
				postNS.Add(uint64(d))
				now := time.Now()
				if count%batch != 0 {
					panic("unexpected split")
				}
				for j := 0; j < count; j += batch {
					b := <-slots[q]
					delivery.add(now.Sub(b.call))
					planned.add(now.Sub(b.due))
					offsets[b.k].Add(batch)
				}
			}})
			must(e)
			writers[q] = w
		}
		var submitted int64
		for j := 0; j < 6000 && !stopped.Load() && time.Now().Before(end.Add(5*time.Second)); j++ {
			due := start.Add(time.Duration(ix*6000+j) * 2500 * time.Microsecond)
			time.Sleep(time.Until(due))
			k := j % 12
			q := k % n
			off := int64(ix*500+j/12) * batch
			for z := range rows {
				rows[z] = point(k, sources[k], off+int64(z))
			}
			now := time.Now()
			late.add(now.Sub(due))
			slots[q] <- timing{k, due, now}
			if err = writers[q].Append(ctx, rows); err != nil {
				break
			}
			submitted += batch
		}
		var confirmed uint64
		for _, w := range writers {
			if e := w.Close(ctx); e != nil {
				err = e
			}
			confirmed += w.Confirmed()
		}
		emit(map[string]any{"phase": ix, "limit": n, "submitted": submitted, "durable": confirmed, "early": signals.Load(), "rpcNS": postNS.Load(), "rpc": request.report(), "delivery": delivery.report(), "planned": planned.report(), "lateSource": late.report(), "elapsed": time.Since(started).Seconds(), "endTime": time.Since(start).Seconds(), "error": fmt.Sprint(err)})
		if err != nil {
			fail(err)
			return
		}
		if stopped.Load() {
			return
		}
	}
}
