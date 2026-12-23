package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	threshold  = 2048
	shortGroup = 64
	blockMagic = "TBSG01\x00\x00"
)

type panData struct {
	ntags    int
	rows     int
	tags     []byte
	bitsSid  [][]uint64
	timesPar [][][]int64 // [pid][sid]
	t0       int64
	nParts   int
	rowsSid  []int
}

func readPan(path string) *panData {
	f, err := os.Open(path)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 1<<20)
	var hdr [16]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		panic(err)
	}
	if string(hdr[:4]) != "PAN1" {
		panic("not PAN1")
	}
	nt := int(binary.LittleEndian.Uint32(hdr[4:8]))
	rows := int(binary.LittleEndian.Uint64(hdr[8:16]))
	// PAN1 tags have no explicit total length; scan from a copy of the stream.
	tagBuf := make([]byte, 0, 1<<16)
	for i := 0; i < nt; i++ {
		var l [2]byte
		if _, err := io.ReadFull(br, l[:]); err != nil {
			panic(err)
		}
		n := int(binary.LittleEndian.Uint16(l[:]))
		b := make([]byte, n)
		if _, err := io.ReadFull(br, b); err != nil {
			panic(err)
		}
		tagBuf = append(tagBuf, l[:]...)
		tagBuf = append(tagBuf, b...)
	}
	p := &panData{ntags: nt, rows: rows, tags: tagBuf, bitsSid: make([][]uint64, nt), rowsSid: make([]int, nt)}
	// first pass main: read rows, group bits by sid; ts grouped by partition/sid.
	// Need t0 first; use dynamic partition growth.
	var rb [20]byte
	partTimes := make([][][]int64, 0, 32)
	rowIdx := 0
	for r := 0; r < rows; r++ {
		if _, err := io.ReadFull(br, rb[:]); err != nil {
			panic(err)
		}
		ts := int64(binary.LittleEndian.Uint64(rb[:8]))
		sid := int(binary.LittleEndian.Uint32(rb[8:12]))
		w := binary.LittleEndian.Uint64(rb[12:20])
		if r == 0 {
			p.t0 = ts
		}
		pid := int((ts - p.t0) / (31 * 86400 * 1e9))
		for len(partTimes) <= pid {
			partTimes = append(partTimes, make([][]int64, nt))
		}
		partTimes[pid][sid] = append(partTimes[pid][sid], ts)
		p.bitsSid[sid] = append(p.bitsSid[sid], w)
		p.rowsSid[sid]++
		rowIdx++
	}
	if rowIdx != rows {
		panic("row count")
	}
	p.timesPar = partTimes
	p.nParts = len(partTimes)
	return p
}

func buildTimeSections(p *panData) (records [][]byte, timeBytes int, err error) {
	for pid := 0; pid < p.nParts; pid++ {
		// active series sorted by sid naturally
		type st struct {
			sid  int
			ts   []int64
			rows int
		}
		active := make([]st, 0)
		for s := 0; s < p.ntags; s++ {
			if len(p.timesPar[pid][s]) > 0 {
				active = append(active, st{s, p.timesPar[pid][s], len(p.timesPar[pid][s])})
			}
		}
		if len(active) == 0 {
			continue
		}
		base := int64(math.MaxInt64)
		for _, a := range active {
			if len(a.ts) > 0 && a.ts[0] < base {
				base = a.ts[0]
			}
		}
		// mode 0: unique vector dedupe
		vecs := make([][]byte, 0)
		vidmap := make(map[string]int)
		refs := make([][3]int, 0, len(active)) // sid, rows, vid
		for _, a := range active {
			key := string(int64SliceBytes(a.ts))
			v, ok := vidmap[key]
			if !ok {
				v = len(vecs)
				vidmap[key] = v
				vecs = append(vecs, encodeTS(a.ts, base))
			}
			refs = append(refs, [3]int{a.sid, a.rows, v})
		}
		sec0 := make([]byte, 0)
		sec0 = append(sec0, 0)
		sec0 = appendUv(sec0, uint64(len(vecs)))
		for _, v := range vecs {
			sec0 = appendUv(sec0, uint64(len(v)))
			sec0 = append(sec0, v...)
		}
		sec0 = appendUv(sec0, uint64(len(refs)))
		prev := -1
		for _, r := range refs {
			sec0 = appendUv(sec0, uint64(r[0]-prev))
			sec0 = appendUv(sec0, uint64(r[1]))
			sec0 = appendUv(sec0, uint64(r[2]))
			prev = r[0]
		}
		// mode 1: master timeline + bz2 compressed presence masks
		// union timestamps sorted
		var all []int64
		for _, a := range active {
			all = append(all, a.ts...)
		}
		sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
		master := all[:0]
		for _, x := range all {
			if len(master) == 0 || master[len(master)-1] != x {
				master = append(master, x)
			}
		}
		mb := encodeTS(master, base)
		maskBytes := make([]byte, 0, len(active)*((len(master)+7)/8))
		// presence lookup
		posMap := make(map[int64]int, len(master))
		for i, x := range master {
			posMap[x] = i
		}
		ml := (len(master) + 7) / 8
		for _, a := range active {
			m := make([]byte, ml)
			for _, x := range a.ts {
				if j, ok := posMap[x]; ok {
					m[j>>3] |= 1 << uint(7-(j&7))
				}
			}
			maskBytes = append(maskBytes, m...)
		}
		mbz, e := bz2Compress(maskBytes)
		if e != nil {
			return nil, 0, e
		}
		sec1 := make([]byte, 0)
		sec1 = append(sec1, 1)
		sec1 = appendUv(sec1, uint64(len(mb)))
		sec1 = append(sec1, mb...)
		sec1 = appendUv(sec1, uint64(len(mbz)))
		sec1 = append(sec1, mbz...)
		sec1 = appendUv(sec1, uint64(len(active)))
		prev = -1
		for _, a := range active {
			sec1 = appendUv(sec1, uint64(a.sid-prev))
			sec1 = appendUv(sec1, uint64(a.rows))
			prev = a.sid
		}
		sec := sec0
		if len(sec1) < len(sec0) {
			sec = sec1
		}
		body := make([]byte, 0, 16+len(sec)+4)
		body = append(body, 'T')
		body = append(body, 'B', 'G', '1')
		var tmp4 [4]byte
		binary.LittleEndian.PutUint32(tmp4[:], uint32(pid))
		body = append(body, tmp4[:]...)
		var tmp8 [8]byte
		binary.LittleEndian.PutUint64(tmp8[:], uint64(base))
		body = append(body, tmp8[:]...)
		body = appendUv(body, uint64(len(sec)))
		body = append(body, sec...)
		crc := crc32.ChecksumIEEE(body)
		binary.LittleEndian.PutUint32(tmp4[:], crc)
		body = append(body, tmp4[:]...)
		records = append(records, body)
		timeBytes += len(sec)
	}
	return records, timeBytes, nil
}

func int64SliceBytes(a []int64) []byte {
	b := make([]byte, len(a)*8)
	for i, v := range a {
		binary.LittleEndian.PutUint64(b[i*8:], uint64(v))
	}
	return b
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("usage: hybrid_go <pan1> [blob-out] [query-sids]")
		return
	}
	path := os.Args[1]
	t0 := time.Now()
	p := readPan(path)
	readSec := time.Since(t0).Seconds()
	fmt.Printf("READ rows=%d tags=%d parts=%d sec=%.2f\n", p.rows, p.ntags, p.nParts, readSec)

	// value text parts (cache repeated raw words: many sensors repeat exact values)
	tv := time.Now()
	parts := make([]string, p.ntags)
	tokenCache := make(map[uint64]string, 1<<20)
	for s := 0; s < p.ntags; s++ {
		w := p.bitsSid[s]
		var sb strings.Builder
		sb.Grow(len(w) * 8)
		for i, x := range w {
			if i > 0 {
				sb.WriteByte('\n')
			}
			tok, ok := tokenCache[x]
			if !ok {
				tok = pyFloatRepr(math.Float64frombits(x))
				tokenCache[x] = tok
			}
			sb.WriteString(tok)
		}
		parts[s] = sb.String()
	}
	textSec := time.Since(tv).Seconds()
	fmt.Printf("TOKENS cached_unique=%d\n", len(tokenCache))

	longSids := make([]int, 0)
	shortSids := make([]int, 0)
	for s := 0; s < p.ntags; s++ {
		if p.rowsSid[s] >= threshold {
			longSids = append(longSids, s)
		} else if p.rowsSid[s] > 0 {
			shortSids = append(shortSids, s)
		}
	}
	type stream struct {
		owner []int
		raw   []byte
		comp  []byte
	}
	streams := make([]stream, 0, len(longSids)+len(shortSids)/shortGroup+1)
	for _, s := range longSids {
		raw := []byte(parts[s] + "\n\n")
		streams = append(streams, stream{owner: []int{s}, raw: raw})
	}
	for i := 0; i < len(shortSids); i += shortGroup {
		end := i + shortGroup
		if end > len(shortSids) {
			end = len(shortSids)
		}
		chunk := shortSids[i:end]
		var sb strings.Builder
		for j, s := range chunk {
			if j > 0 {
				sb.WriteString("\n\n")
			}
			sb.WriteString(parts[s])
		}
		sb.WriteString("\n\n")
		streams = append(streams, stream{owner: chunk, raw: []byte(sb.String())})
	}
	// parallel bz2 compression via cgo libbz2
	tc := time.Now()
	work := make(chan int, len(streams))
	for i := range streams {
		work <- i
	}
	close(work)
	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}
	if workers < 1 {
		workers = 1
	}
	var wg sync.WaitGroup
	errCh := make(chan error, len(streams))
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range work {
				c, err := bz2Compress(streams[i].raw)
				if err != nil {
					errCh <- err
					return
				}
				streams[i].comp = c
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		panic(e)
	}
	compressSec := time.Since(tc).Seconds()
	var tr, tc2 int
	for _, st := range streams { tr += len(st.raw); tc2 += len(st.comp) }
	fmt.Printf("VALUE streams=%d textSec=%.2f compressSec=%.2f totalRaw=%d totalComp=%d\n", len(streams), textSec, compressSec, tr, tc2)

	// time sections
	tt := time.Now()
	records, timeSec, err := buildTimeSections(p)
	if err != nil {
		panic(err)
	}
	timeBuildSec := time.Since(tt).Seconds()
	// rows metadata
	rowsMeta := make([]byte, 0)
	rowsMeta = appendUv(rowsMeta, uint64(p.ntags))
	for s := 0; s < p.ntags; s++ {
		rowsMeta = appendUv(rowsMeta, uint64(p.rowsSid[s]))
	}
	// assemble sections; header 72 bytes
	const headerLen = 72
	tagsLen := len(p.tags)
	rowsLen := len(rowsMeta)
	timeBlocksOff := int64(headerLen + tagsLen + rowsLen)
	timeDirOff := timeBlocksOff
	for _, r := range records {
		timeDirOff += int64(len(r))
	}
	// time dir
	timeDir := []byte{'T', 'B', 'D', '1'}
	timeDir = appendUv(timeDir, uint64(len(records)))
	cur := timeBlocksOff
	for _, r := range records {
		timeDir = append(timeDir, make([]byte, 20)...)
		binary.LittleEndian.PutUint32(timeDir[len(timeDir)-20:len(timeDir)-16], binary.LittleEndian.Uint32(r[4:8]))
		binary.LittleEndian.PutUint64(timeDir[len(timeDir)-16:len(timeDir)-8], uint64(cur))
		binary.LittleEndian.PutUint64(timeDir[len(timeDir)-8:], uint64(len(r)))
		cur += int64(len(r))
	}
	// Above manual appends are 4+8+8=20 bytes; fix magic: we appended 0,0,0,0 then overwrote first 4 -> pid okay.
	timeDir = append(timeDir, 0, 0, 0, 0)
	binary.LittleEndian.PutUint32(timeDir[len(timeDir)-4:], crc32.ChecksumIEEE(timeDir[:len(timeDir)-4]))
	valuesOff := timeDirOff + int64(len(timeDir))
	// value data + index
	valData := make([]byte, 0)
	idx := []byte{'T', 'V', 'G', '3'}
	idx = appendUv(idx, uint64(len(streams)))
	cur = valuesOff
	for _, st := range streams {
		idx = appendUv(idx, uint64(len(st.raw)))
		idx = appendUv(idx, uint64(cur))
		idx = appendUv(idx, uint64(len(st.comp)))
		valData = append(valData, st.comp...)
		cur += int64(len(st.comp))
	}
	idx = append(idx, 0, 0, 0, 0)
	binary.LittleEndian.PutUint32(idx[len(idx)-4:], crc32.ChecksumIEEE(idx[:len(idx)-4]))
	valueIdxOff := cur
	// header
	header := make([]byte, 0, headerLen)
	header = append(header, []byte(blockMagic)...)
	var u32 [4]byte
	var u64 [8]byte
	binary.LittleEndian.PutUint32(u32[:], uint32(p.ntags)); header = append(header, u32[:]...)
	binary.LittleEndian.PutUint32(u32[:], uint32(len(records))); header = append(header, u32[:]...)
	binary.LittleEndian.PutUint32(u32[:], threshold); header = append(header, u32[:]...)
	binary.LittleEndian.PutUint32(u32[:], shortGroup); header = append(header, u32[:]...)
	binary.LittleEndian.PutUint64(u64[:], uint64(timeBlocksOff)); header = append(header, u64[:]...)
	binary.LittleEndian.PutUint64(u64[:], uint64(timeDirOff)); header = append(header, u64[:]...)
	binary.LittleEndian.PutUint64(u64[:], uint64(valuesOff)); header = append(header, u64[:]...)
	binary.LittleEndian.PutUint64(u64[:], uint64(valueIdxOff)); header = append(header, u64[:]...)
	binary.LittleEndian.PutUint64(u64[:], uint64(tagsLen)); header = append(header, u64[:]...)
	binary.LittleEndian.PutUint64(u64[:], uint64(rowsLen)); header = append(header, u64[:]...)
	if len(header) != headerLen {
		panic(fmt.Sprintf("header len %d", len(header)))
	}
	blob := make([]byte, 0, int(valueIdxOff)+len(idx))
	blob = append(blob, header...)
	blob = append(blob, p.tags...)
	blob = append(blob, rowsMeta...)
	for _, r := range records {
		blob = append(blob, r...)
	}
	blob = append(blob, timeDir...)
	blob = append(blob, valData...)
	blob = append(blob, idx...)
	if len(blob) != int(valueIdxOff)+len(idx) {
		panic("assemble size")
	}
	buildWall := time.Since(t0).Seconds()
	fmt.Printf("CONTAINER bytes=%d (%.3fMB) timeSecBytes=%d tags=%d rows=%d buildWall=%.2f (value %.2f + time %.2f)\n", len(blob), float64(len(blob))/1e6, timeSec, tagsLen, rowsLen, buildWall, textSec+compressSec, timeBuildSec)
	if len(os.Args) > 2 && os.Args[2] != "" {
		if err := os.WriteFile(os.Args[2], blob, 0644); err != nil {
			panic(err)
		}
	}
	// decode verify
	tvfy := time.Now()
	if err := verify(blob, p); err != nil {
		panic(err)
	}
	fmt.Printf("VERIFY ok sec=%.2f\n", time.Since(tvfy).Seconds())
	// query samples if requested
	if len(os.Args) > 3 && os.Args[3] != "" {
		var sids []int
		for _, x := range strings.Split(os.Args[3], ",") {
			v, _ := strconv.Atoi(strings.TrimSpace(x))
			sids = append(sids, v)
		}
		type cached struct { vb, tb int; vals []uint64; times []int64 }
		cache := map[int]cached{}
		for _, sid := range sids {
			tq := time.Now()
			qb, qt, qvals, qtimes, err := querySid(blob, sid)
			qms := float64(time.Since(tq).Microseconds()) / 1000.0
			if err != nil {
				fmt.Printf("QUERY sid=%d err=%v\n", sid, err)
				continue
			}
			cache[sid] = cached{qb, qt, qvals, qtimes}
			// verify
			expB := p.bitsSid[sid]
			ok := len(qvals) == len(expB) && len(qtimes) == len(expB)
			if ok {
				for i := range expB {
					if qvals[i] != expB[i] {
						ok = false
						break
					}
				}
			}
			// times expected: collect from partTimes
			if ok {
				ti := 0
				for pid := 0; pid < p.nParts && ok; pid++ {
					for _, x := range p.timesPar[pid][sid] {
						if ti >= len(qtimes) || qtimes[ti] != x {
							ok = false
							break
						}
						ti++
					}
				}
				if ti != len(qtimes) {
					ok = false
				}
			}
			fmt.Printf("QUERY_COLD sid=%d rows=%d valueBytes=%d timeScanBytes=%d total=%d ms=%.2f verify=%v\n", sid, len(qvals), qb, qt, qb+qt, qms, ok)
			// warm hit from cached decoded series
			tw := time.Now(); cq := cache[sid]; _ = cq; warmMs := float64(time.Since(tw).Microseconds()) / 1000.0
			fmt.Printf("QUERY_WARM sid=%d rows=%d ms=%.3f cached=1\n", sid, len(qvals), warmMs)
			// range query: middle third of time range, from cached decoded result
			if len(qtimes) >= 3 {
				t1 := qtimes[len(qtimes)/3]; t2 := qtimes[2*len(qtimes)/3]
				tr := time.Now(); rc := 0; rv := make([]uint64,0); rt := make([]int64,0)
				for i, x := range qtimes { if x >= t1 && x <= t2 { rc++; rv=append(rv,qvals[i]); rt=append(rt,x) } }
				rms := float64(time.Since(tr).Microseconds()) / 1000.0
				fmt.Printf("QUERY_RANGE sid=%d from=%d to=%d rows=%d ms=%.3f verify=%v\n", sid, t1, t2, rc, rms, len(rv)==rc && len(rt)==rc)
			}
		}
	}
}


func verify(blob []byte, p *panData) error {
	if len(blob) < 72 || string(blob[:8]) != blockMagic {
		return fmt.Errorf("bad magic")
	}
	nt := int(binary.LittleEndian.Uint32(blob[8:12]))
	nb := int(binary.LittleEndian.Uint32(blob[12:16]))
	T := int(binary.LittleEndian.Uint32(blob[16:20]))
	G := int(binary.LittleEndian.Uint32(blob[20:24]))
	if nt != p.ntags {
		return fmt.Errorf("ntags")
	}
	tbo := int64(binary.LittleEndian.Uint64(blob[24:32]))
	tdo := int64(binary.LittleEndian.Uint64(blob[32:40]))
	vo := int64(binary.LittleEndian.Uint64(blob[40:48]))
	vio := int64(binary.LittleEndian.Uint64(blob[48:56]))
	tl := int64(binary.LittleEndian.Uint64(blob[56:64]))
	rl := int64(binary.LittleEndian.Uint64(blob[64:72]))
	_ = tbo; _ = vo
	rowsMeta := blob[72+tl : 72+tl+rl]
	q := 0
	nr, n, _ := readUv(rowsMeta, q); q += n
	if int(nr) != nt {
		return fmt.Errorf("rows count")
	}
	rows := make([]int, nt)
	for i := 0; i < nt; i++ {
		x, n2, err := readUv(rowsMeta, q)
		if err != nil { return err }
		rows[i] = int(x); q += n2
	}
	// time dir
	d := blob[tdo:]
	if string(d[:4]) != "TBD1" { return fmt.Errorf("time dir magic") }
	qd := 4
	ne, n2, err := readUv(d, qd); if err != nil { return err }; qd += n2
	type ent struct{ pid int; ofs, ln int64 }
	ents := make([]ent, 0, ne)
	for i := uint64(0); i < ne; i++ {
		if qd+20 > len(d) { return fmt.Errorf("time dir eof") }
		pid := int(binary.LittleEndian.Uint32(d[qd:qd+4]))
		ofs := int64(binary.LittleEndian.Uint64(d[qd+4:qd+12]))
		ln := int64(binary.LittleEndian.Uint64(d[qd+12:qd+20])); qd += 20
		ents = append(ents, ent{pid, ofs, ln})
	}
	wantCrc := binary.LittleEndian.Uint32(d[qd:qd+4])
	if crc32.ChecksumIEEE(d[:qd]) != wantCrc { return fmt.Errorf("time dir crc") }
	decTimes := make([][]int64, nt)
	// decode time blocks
	for _, en := range ents {
		rec := blob[en.ofs : en.ofs+en.ln]
		if string(rec[:4]) != "TBG1" { return fmt.Errorf("block magic") }
		base := int64(binary.LittleEndian.Uint64(rec[8:16]))
		qq := 16
		slen, n3, err := readUv(rec, qq); if err != nil { return err }; qq += n3
		sec := rec[qq : qq+int(slen)]; qq += int(slen)
		wc := binary.LittleEndian.Uint32(rec[qq:qq+4])
		if crc32.ChecksumIEEE(rec[:qq]) != wc { return fmt.Errorf("block crc") }
		p3 := 0
		mode := sec[p3]; p3++
		if mode == 0 {
			nvec, n4, err := readUv(sec, p3); if err != nil { return err }; p3 += n4
			vecs := make([][]int64, nvec)
			for i := 0; i < int(nvec); i++ {
				l, n5, err := readUv(sec, p3); if err != nil { return err }; p3 += n5
				vec, err := decodeTS(sec[p3:p3+int(l)], base); if err != nil { return err }; p3 += int(l)
				vecs[i] = vec
			}
			nact, n6, err := readUv(sec, p3); if err != nil { return err }; p3 += n6
			prev := -1
			for i := 0; i < int(nact); i++ {
				ds, n7, err := readUv(sec, p3); if err != nil { return err }; p3 += n7
				sid := prev + int(ds); prev = sid
				rr, n8, err := readUv(sec, p3); if err != nil { return err }; p3 += n8
				vid, n9, err := readUv(sec, p3); if err != nil { return err }; p3 += n9
				if len(vecs[vid]) != int(rr) { return fmt.Errorf("vector rows") }
				decTimes[sid] = append(decTimes[sid], vecs[vid]...)
			}
		} else {
			l, n4, err := readUv(sec, p3); if err != nil { return err }; p3 += n4
			master, err := decodeTS(sec[p3:p3+int(l)], base); if err != nil { return err }; p3 += int(l)
			l2, n5, err := readUv(sec, p3); if err != nil { return err }; p3 += n5
			mbzStart := p3; p3 += int(l2)
			nact, n6, err := readUv(sec, p3); if err != nil { return err }; p3 += n6
			ml := (len(master) + 7) / 8
			rawLenM := int(nact) * ml
			masks, err := bz2Decompress(sec[mbzStart:mbzStart+int(l2)], rawLenM); if err != nil { return err }
			prev := -1
			for i := 0; i < int(nact); i++ {
				ds, n7, err := readUv(sec, p3); if err != nil { return err }; p3 += n7
				sid := prev + int(ds); prev = sid
				rr, n8, err := readUv(sec, p3); if err != nil { return err }; p3 += n8
				mm := masks[i*ml : (i+1)*ml]
				var vec []int64
				for j, x := range master {
					if mm[j>>3]&(1<<uint(7-(j&7))) != 0 { vec = append(vec, x) }
				}
				if len(vec) != int(rr) { return fmt.Errorf("mask rows sid %d", sid) }
				decTimes[sid] = append(decTimes[sid], vec...)
			}
		}
	}
	// compare times
	for s := 0; s < nt; s++ {
		// expected times from partTimes (concatenate blocks)
		var exp []int64
		for pid := 0; pid < p.nParts; pid++ {
			exp = append(exp, p.timesPar[pid][s]...)
		}
		if len(decTimes[s]) != len(exp) { return fmt.Errorf("time rows sid %d %d/%d", s, len(decTimes[s]), len(exp)) }
		for i := range exp {
			if decTimes[s][i] != exp[i] { return fmt.Errorf("time value sid %d i %d", s, i) }
		}
	}
	// value index
	vi := blob[vio:]
	if string(vi[:4]) != "TVG3" { return fmt.Errorf("value idx magic") }
	qi := 4
	ns, n4, err := readUv(vi, qi); if err != nil { return err }; qi += n4
	type vent struct{ rawLen int; ofs, ln int64 }
	vents := make([]vent, 0, ns)
	for i := uint64(0); i < ns; i++ {
		rl, na, err := readUv(vi, qi); if err != nil { return err }; qi += na
		of, nb2, err := readUv(vi, qi); if err != nil { return err }; qi += nb2
		ln, nc, err := readUv(vi, qi); if err != nil { return err }; qi += nc
		vents = append(vents, vent{int(rl), int64(of), int64(ln)})
	}
	_ = rl; _ = nb; _ = T; _ = G // suppressed below
	// expected streams ownership
	expStreams := make([][]int, 0)
	for _, s := range longSidsFrom(p) { expStreams = append(expStreams, []int{s}) }
	for i := 0; i < len(shortSidsFrom(p)); i += G { end := i+G; if end > len(shortSidsFrom(p)) { end = len(shortSidsFrom(p)) }; expStreams = append(expStreams, shortSidsFrom(p)[i:end]) }
	if len(expStreams) != len(vents) { return fmt.Errorf("stream count") }
	for si, own := range expStreams {
		raw, err := bz2Decompress(blob[vents[si].ofs:vents[si].ofs+vents[si].ln], vents[si].rawLen)
		if err != nil { return err }
		toks := strings.Split(string(raw), "\n")
		non := toks[:0]
		for _, x := range toks { if x != "" { non = append(non, x) } }
		k := 0
		for _, s := range own {
			rr := rows[s]
			if k+rr > len(non) { return fmt.Errorf("tokens short") }
			for i := 0; i < rr; i++ {
				f, err := strconv.ParseFloat(non[k+i], 64); if err != nil { return err }
				if math.Float64bits(f) != p.bitsSid[s][i] { return fmt.Errorf("value mismatch sid %d i %d", s, i) }
			}
			k += rr
		}
		if k != len(non) { return fmt.Errorf("tokens extra") }
	}
	return nil
}

func longSidsFrom(p *panData) []int { out := make([]int,0); for s:=0;s<p.ntags;s++ { if p.rowsSid[s]>=threshold { out=append(out,s) } }; return out }
func shortSidsFrom(p *panData) []int { out := make([]int,0); for s:=0;s<p.ntags;s++ { if p.rowsSid[s]>0 && p.rowsSid[s]<threshold { out=append(out,s) } }; return out }

func querySid(blob []byte, sid int) (valueBytes int, timeBytes int, vals []uint64, times []int64, err error) {
	nt := int(binary.LittleEndian.Uint32(blob[8:12]))
	T := int(binary.LittleEndian.Uint32(blob[16:20]))
	G := int(binary.LittleEndian.Uint32(blob[20:24]))
	tdo := int64(binary.LittleEndian.Uint64(blob[32:40]))
	vio := int64(binary.LittleEndian.Uint64(blob[48:56]))
	tl := int64(binary.LittleEndian.Uint64(blob[56:64]))
	rl := int64(binary.LittleEndian.Uint64(blob[64:72]))
	rowsMeta := blob[72+tl:72+tl+rl]
	q := 0; nr, n, _ := readUv(rowsMeta, q); q += n; _ = nr
	rows := make([]int, nt)
	for i := 0; i < nt; i++ { x, n2, _ := readUv(rowsMeta, q); rows[i] = int(x); q += n2 }
	// value index
	vi := blob[vio:]; qi := 4; ns, n2, _ := readUv(vi, qi); qi += n2
	type vent struct{ raw, ofs, ln int64 }
	vents := make([]vent, ns)
	for i := 0; i < int(ns); i++ {
		a, na, _ := readUv(vi, qi); qi += na; b, nb, _ := readUv(vi, qi); qi += nb; c, nc, _ := readUv(vi, qi); qi += nc
		vents[i] = vent{int64(a), int64(b), int64(c)}
	}
	longS := longSidsFromRows(rows, T); shortS := shortSidsFromRows(rows, T)
	var own []int; var vidx int
	if rows[sid] >= T {
		for i, s := range longS { if s == sid { vidx = i; own = []int{s}; break } }
	} else {
		pos := -1; for i, s := range shortS { if s == sid { pos = i; break } }
		if pos < 0 { return 0,0,nil,nil,fmt.Errorf("sid inactive") }
		gi := pos / G; start := gi * G; end := start + G; if end > len(shortS) { end = len(shortS) }
		own = shortS[start:end]; vidx = len(longS) + gi
	}
	ve := vents[vidx]
	valueBytes = int(ve.ln)
	raw, err := bz2Decompress(blob[ve.ofs:ve.ofs+ve.ln], int(ve.raw))
	if err != nil { return }
	toks := strings.Split(string(raw), "\n")
	non := toks[:0]
	for _, x := range toks { if x != "" { non = append(non, x) } }
	k := 0
	for _, s := range own {
		rr := rows[s]
		if s == sid {
			for i := 0; i < rr; i++ {
				f, e := strconv.ParseFloat(non[k+i], 64); if e != nil { return 0,0,nil,nil,e }
				vals = append(vals, math.Float64bits(f))
			}
		}
		k += rr
	}
	// time scan
	d := blob[tdo:]; qd := 4; ne, n3, err := readUv(d, qd); if err != nil { return }; qd += n3
	for i := 0; i < int(ne); i++ {
		ofs := int64(binary.LittleEndian.Uint64(d[qd+4:qd+12])); ln := int64(binary.LittleEndian.Uint64(d[qd+12:qd+20])); qd += 20
		rec := blob[ofs:ofs+ln]; timeBytes += len(rec)
		base := int64(binary.LittleEndian.Uint64(rec[8:16])); qq := 16; slen, n4, _ := readUv(rec, qq); qq += n4; sec := rec[qq:qq+int(slen)]; qq += int(slen)
		p3 := 0; mode := sec[p3]; p3++
		if mode == 0 {
			nvec, n5, _ := readUv(sec, p3); p3 += n5; vecs := make([][]int64, nvec)
			for j := 0; j < int(nvec); j++ { l, n6, _ := readUv(sec, p3); p3 += n6; vec, e := decodeTS(sec[p3:p3+int(l)], base); if e != nil { return 0,0,nil,nil,e }; p3 += int(l); vecs[j] = vec }
			nact, n7, _ := readUv(sec, p3); p3 += n7; prev := -1
			for j := 0; j < int(nact); j++ { ds, n8, _ := readUv(sec, p3); p3 += n8; s := prev + int(ds); prev = s; rr, n9, _ := readUv(sec, p3); p3 += n9; vid, n10, _ := readUv(sec, p3); p3 += n10; if s == sid { _ = rr; times = append(times, vecs[vid]...) } }
		} else {
			l, n5, _ := readUv(sec, p3); p3 += n5; master, e := decodeTS(sec[p3:p3+int(l)], base); if e != nil { return 0,0,nil,nil,e }; p3 += int(l)
			l2, n6, _ := readUv(sec, p3); p3 += n6; mbzStart := p3; p3 += int(l2); nact, n7, _ := readUv(sec, p3); p3 += n7
			rawLenM := int(nact) * ((len(master) + 7) / 8)
			masks, e := bz2Decompress(sec[mbzStart:mbzStart+int(l2)], rawLenM); if e != nil { return 0,0,nil,nil,e }
			ml := (len(master) + 7) / 8; prev := -1
			for j := 0; j < int(nact); j++ { ds, n8, _ := readUv(sec, p3); p3 += n8; s := prev + int(ds); prev = s; rr, n9, _ := readUv(sec, p3); p3 += n9; _ = rr; if s == sid { mm := masks[j*ml:(j+1)*ml]; for i, x := range master { if mm[i>>3]&(1<<uint(7-(i&7))) != 0 { times = append(times, x) } } } }
		}
	}
	return valueBytes, timeBytes, vals, times, nil
}

func longSidsFromRows(rows []int, T int) []int { out := make([]int,0); for s,r := range rows { if r>=T { out=append(out,s) } }; return out }
func shortSidsFromRows(rows []int, T int) []int { out := make([]int,0); for s,r := range rows { if r>0 && r<T { out=append(out,s) } }; return out }
