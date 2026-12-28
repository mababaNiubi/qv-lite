package main

import (
	"fmt"
	m "github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
	"math"
	"os"
	"runtime"
	"sync"
	"syscall"
	"unsafe"
)

type R = m.Row

const N = 4000000
const B = 2000
const limit = 32 << 20
const mark = uint32(1 << 31)

type page struct {
	one, id uint32
	arr     *[256]uint32
}
type pool struct {
	mu                     sync.RWMutex
	pages                  map[uint32]page
	slabs                  [600]*[4096]R
	hi, used               uint32
	arrays, slots, maximum int
}

func (p *pool) cost() int64 {
	return int64(unsafe.Sizeof(*p)) + int64(p.hi)*65536 + int64(len(p.pages))*96 + int64(p.arrays)*1024
}
func (p *pool) alloc(n uint32) uint32 {
	if p.hi == 0 || p.used+n > 4096 {
		p.slabs[p.hi] = new([4096]R)
		p.hi++
		p.used = 0
	}
	i := (p.hi-1)*4096 + p.used
	p.used += n
	return i + 1
}
func (p *pool) at(x uint32) *R { x--; return &p.slabs[x>>12][x&4095] }
func (p *pool) add(id uint32, r R) {
	k := id >> 8
	v := p.pages[k]
	if v.arr == nil {
		if v.one == 0 {
			a := p.alloc(1)
			*p.at(a) = r
			p.pages[k] = page{a, id, nil}
			p.slots++
			return
		}
		if v.id == id {
			v.one = p.push(v.one, r)
			p.pages[k] = v
			return
		}
		v.arr = new([256]uint32)
		v.arr[v.id&255] = v.one
		p.arrays++
		p.pages[k] = v
	}
	x := &v.arr[id&255]
	if *x == 0 {
		p.slots++
	}
	*x = p.push(*x, r)
}

// Marked offsets point at a header. TS holds previous head and capacity, Word holds total and used.
func (p *pool) push(x uint32, r R) uint32 {
	if x == 0 {
		a := p.alloc(1)
		*p.at(a) = r
		return a
	}
	n, total := uint32(1), uint32(1)
	if x&mark != 0 {
		a := x &^ mark
		h := p.at(a)
		u := uint32(h.Word)
		c := uint32(h.TS)
		total = uint32(h.Word >> 32)
		if u < c {
			*p.at(a + 1 + u) = r
			h.Word += (1 << 32) + 1
			return x
		}
		n = min(c*2, uint32(p.maximum))
	}
	a := p.alloc(n + 1)
	*p.at(a) = R{TS: int64(x)<<32 | int64(n), Word: uint64(total+1)<<32 | 1}
	*p.at(a + 1) = r
	return a | mark
}
func (p *pool) read(id uint32, d []R, width int) []R {
	p.mu.RLock()
	defer p.mu.RUnlock()
	v := p.pages[id>>8]
	x := v.one
	if v.arr != nil {
		x = v.arr[id&255]
	} else if v.id != id {
		return d[:0]
	}
	if x == 0 {
		return d[:0]
	}
	n := 1
	if x&mark != 0 {
		n = int(p.at(x&^mark).Word >> 32)
	}
	n = min(n, width)
	if cap(d) < n {
		d = make([]R, n)
	}
	d = d[:n]
	for n > 0 {
		if x&mark == 0 {
			d[n-1] = *p.at(x)
			break
		}
		a := x &^ mark
		h := p.at(a)
		u := int(uint32(h.Word))
		l := min(n, u)
		pos := int((a-1)&4095) + 1 + u
		copy(d[n-l:n], p.slabs[(a-1)>>12][pos-l:pos])
		n -= l
		x = uint32(h.TS >> 32)
	}
	return d
}

type table struct {
	b m.Table
	p *pool
}

func fresh(maximum int) *table {
	t := &table{b: m.New(0)}
	if maximum > 0 {
		t.p = &pool{maximum: maximum, pages: make(map[uint32]page)}
	}
	return t
}
func (t *table) cost() int64 {
	if t.p != nil {
		return t.p.cost()
	}
	return t.b.CapacityBytes() + int64(unsafe.Sizeof(t.b))
}
func (t *table) read(id uint32, d []R, width int) []R {
	if t.p != nil {
		return t.p.read(id, d, width)
	}
	a, _, _, _, _ := t.b.Lookup(id, true)
	return append(d[:0], a[max(0, len(a)-width):]...)
}

type input struct {
	s *m.Series
	r R
}

func (t *table) write(a []input) {
	if t.p != nil {
		t.p.mu.Lock()
		for i := range a {
			t.p.add(a[i].s.ID, a[i].r)
		}
		t.p.mu.Unlock()
		return
	}
	t.b.BeginBlock()
	for i := range a {
		t.b.Append(a[i].s, a[i].r, true)
	}
	t.b.Publish()
}

var clk = syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceCounter")

func tick() int64 { var v int64; clk.Call(uintptr(unsafe.Pointer(&v))); return v }

var hz int64

func main() {
	syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceFrequency").Call(uintptr(unsafe.Pointer(&hz)))
	if len(os.Args) > 1 {
		equal()
		return
	}
	fmt.Println("case cap first generations groups single runs512 peakBytes write_ns_pt tail_ns_q full_ns_q full_rows_q")
	for _, c := range []struct {
		name string
		k    int
	}{{"long", 1000}, {"medium", 100000}, {"fixed", 1000000}, {"change", 1000000}, {"shuffle", 1000000}, {"spread", 1000000}, {"far", 1500000}, {"skew", 1000000}} {
		k := c.k
		ss := make([]m.Series, k+N/101+2)
		live := make([]int, k)
		for i := range ss {
			ss[i].ID = uint32(i + 1)
			if c.name == "spread" {
				ss[i].ID *= 2654435761
			}
		}
		a := make([]input, N)
		for i := range a {
			j := i % k
			switch c.name {
			case "change":
				if i%101 == 0 {
					live[j] = k + i/101
				}
				if live[j] != 0 {
					j = live[j]
				}
			case "shuffle":
				j = (j*[]int{1, 7919, 65537, 999983}[i/k] + i/k*317) % k
			case "skew":
				if i%2 == 0 {
					j = (i / 2) % 1000
				} else {
					j = 1000 + (i/2)%(k-1000)
				}
			}
			a[i] = input{&ss[j], R{TS: int64(i), Word: math.Float64bits(float64(10000+(i%k)%1000+((i/k)*7+i%k)%37) / 100)}}
		}
		for _, capRows := range []int{0, 32, 128} {
			run(c.name, capRows, a)
		}
	}
}
func run(name string, c int, a []input) {
	var cuts []int
	t := fresh(c)
	for i := 0; i < N; i += B {
		t.write(a[i : i+B])
		if t.cost() > limit {
			cuts = append(cuts, i)
			t.b.Detach()
			t = fresh(c)
			t.write(a[i : i+B])
		}
	}
	t.b.Detach()
	cuts = append(cuts, N)
	runtime.GC()
	var peak, wt, qt, qf int64
	var groups, single, runs, queries, rows, lo int
	seen := make([]bool, N)
	buf := make([]R, 0, 10000)
	for _, end := range cuts {
		st := tick()
		t = fresh(c)
		for i := lo; i < end; i += B {
			t.write(a[i : i+B])
		}
		wt += tick() - st
		peak = max(peak, t.cost())
		if t.cost() > limit {
			panic("budget")
		}
		sizes := [2]int{32, N}
		for _, size := range sizes {
			st = tick()
			for j := 0; j < 4096; j++ {
				id := a[lo+(j*7919)%(end-lo)].s.ID
				buf = t.read(id, buf, size)
				if size == N {
					rows += len(buf)
				}
			}
			if size == N {
				qf += tick() - st
			} else {
				qt += tick() - st
			}
		}
		queries += 4096
		for i := lo; i < end; i++ {
			if seen[i] {
				continue
			}
			id := a[i].s.ID
			buf = t.read(id, buf, N)
			if len(buf) == 0 {
				panic("missing")
			}
			groups++
			runs += (len(buf) + 511) / 512
			if len(buf) == 1 {
				single++
			}
			prev := -1
			for _, r := range buf {
				j := int(r.TS)
				if j <= prev || j < lo || j >= end || seen[j] || a[j].s.ID != id || a[j].r != r {
					panic("data")
				}
				prev = j
				seen[j] = true
			}
			if !seen[i] {
				panic("lost")
			}
			tail := t.read(id, nil, 32)
			if len(tail) != min(32, len(buf)) {
				panic("tail")
			}
			for j, r := range tail {
				if r != buf[len(buf)-len(tail)+j] {
					panic("suffix")
				}
			}
		}
		t.b.Detach()
		lo = end
	}
	ns := 1e9 / float64(hz)
	fmt.Printf("%s %d %d %d %d %d %d %d %.2f %.2f %.2f %.2f\n", name, c, cuts[0], len(cuts), groups, single, runs, peak, float64(wt)*ns/N, float64(qt)*ns/float64(queries), float64(qf)*ns/float64(queries), float64(rows)/float64(queries))
}

func equal() {
	fmt.Println("k rows cap capacity tail_ns full_ns")
	for _, v := range [][2]int{{1000, 1600}, {100000, 8}, {280000, 1}} {
		k, n := v[0], v[1]
		ss := make([]m.Series, k)
		a := make([]input, k*n)
		for i := range a {
			j := i % k
			ss[j].ID = uint32(j + 1)
			a[i] = input{&ss[j], R{TS: int64(i), Word: uint64(i)}}
		}
		for _, c := range []int{0, 32, 128, 128, 32, 0} {
			runtime.GC()
			t := fresh(c)
			for i := 0; i < len(a); i += B {
				t.write(a[i : i+B])
			}
			if t.cost() > limit {
				panic("limit")
			}
			fmt.Print(k, " ", n, " ", c, " ", t.cost())
			buf := make([]R, 0, n)
			for _, w := range []int{32, N} {
				for j := 0; j < k; j++ {
					buf = t.read(uint32(j+1), buf, w)
					if len(buf) != min(n, w) {
						panic("length")
					}
					for l, r := range buf {
						if r != a[(n-len(buf)+l)*k+j].r {
							panic("value")
						}
					}
				}
				start := tick()
				for j := 0; j < 32768; j++ {
					buf = t.read(uint32((j*7919)%k+1), buf, w)
				}
				fmt.Printf(" %.2f", float64(tick()-start)*1e9/float64(hz)/32768)
			}
			fmt.Println()
			t.b.Detach()
		}
	}
}
