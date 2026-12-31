// Overlay fragments used only by stage.py.
package main

// DRIVER
func produce(k int, start, end time.Time, offset *atomic.Int64, stopped *atomic.Bool, fail func(error)) {
	c := open()
	defer c.Close()
	a := tags(k)
	rows := make([]client.Point, batch)
	off := int64(0)
	for ix, limit := range []int{1024, 4096, 4096, 1024, 4096, 1024, 1024, 4096, 4096} {
		until := start.Add(time.Duration(ix+1) * 15 * time.Second)
		if ix == 8 {
			until = end.Add(5 * time.Second)
		}
		var delivery, request hist
		var signals, postNS uint64
		sent := make(chan time.Time, 64)
		from := time.Now()
		before := off
		w, e := c.NewWriter(table, client.WriterOptions{BatchRows: limit, Probe: func(n int, elapsed time.Duration, early bool) {
			if early {
				signals++
			}
			request.add(elapsed)
			postNS += uint64(elapsed)
			if n%batch != 0 {
				panic("partial input")
			}
			now := time.Now()
			for j := 0; j < n; j += batch {
				delivery.add(now.Sub(<-sent))
			}
			offset.Add(int64(n))
		}})
		must(e)
		for !stopped.Load() && time.Now().Before(until) {
			for j := range rows {
				rows[j] = point(k, a, off+int64(j))
			}
			sent <- time.Now()
			if e = w.Append(ctx, rows); e != nil {
				break
			}
			off += batch
		}
		if err := w.Close(ctx); err != nil {
			e = err
		}
		duration := time.Since(from)
		if before+int64(w.Confirmed()) != offset.Load() {
			panic("observer mismatch")
		}
		emit(map[string]any{"phase": ix, "k": k, "limit": limit, "submitted": off - before, "durable": w.Confirmed(), "early": signals, "rpcNS": postNS, "rpc": request.report(), "delivery": delivery.report(), "elapsed": duration.Seconds(), "error": fmt.Sprint(e)})
		if e != nil {
			fail(e)
			return
		}
		if stopped.Load() {
			return
		}
	}
}
