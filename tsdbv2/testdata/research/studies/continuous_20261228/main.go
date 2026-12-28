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
	headers                [512]*[1024][]R
	count                  uint32
	live, copied           int64
	mu                     sync.RWMutex
	pages                  map[uint32]page
	slabs                  [600]*[4096]R
	hi, used               uint32
	arrays, slots, maximum int
}

func (p *pool) cost() int64 {
	return int64((p.count+1023)/1024)*24576 + p.live + int64(unsafe.Sizeof(*p)) + int64(p.hi)*65536 + int64(len(p.pages))*96 + int64(p.arrays)*1024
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

const pair = uint32(1 << 30)

func (p *pool) view(x uint32) []R {
	if x == 0 {
		return nil
	}
	if x&mark != 0 {
		i := x &^ mark
		v := p.headers[i/1024][i%1024]
		return v[:len(v):len(v)]
	}
	n := uint32(1)
	if x&pair != 0 {
		n = 2
		x &^= pair
	}
	x--
	o := x % 4096
	return p.slabs[x/4096][o : o+n : o+n]
}
func (p *pool) push(x uint32, r R) uint32 {
	if x == 0 {
		a := p.alloc(1)
		*p.at(a) = r
		return a
	}
	if x&mark == 0 {
		if p.maximum == 3 && x&pair == 0 {
			a := p.alloc(2)
			*p.at(a) = *p.at(x)
			*p.at(a + 1) = r
			p.copied += 16
			return pair | a
		}
		i := p.count
		p.count++
		if i%1024 == 0 {
			p.headers[i/1024] = new([1024][]R)
		}
		old := p.view(x)
		v := make([]R, len(old)+1, len(old)*2)
		copy(v, old)
		v[len(old)] = r
		p.headers[i/1024][i%1024] = v
		p.copied += int64(len(old)) * 16
		p.live += int64(cap(v)) * 16
		return mark | i
	}
	i := x &^ mark
	v := &p.headers[i/1024][i%1024]
	c := cap(*v)
	*v = append(*v, r)
	if c != cap(*v) {
		p.live += int64(cap(*v)-c) * 16
		p.copied += int64(c) * 16
	}
	return x
}
func (p *pool) prefix(id uint32) []R {
	p.mu.RLock()
	defer p.mu.RUnlock()
	v := p.pages[id>>8]
	if v.arr != nil {
		return p.view(v.arr[id&255])
	}
	if v.id != id {
		return nil
	}
	return p.view(v.one)
}
func (p *pool) read(id uint32, d []R, width int) []R {
	a := p.prefix(id)
	return append(d[:0], a[max(0, len(a)-width):]...)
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
	if len(os.Args) > 1 && os.Args[1] == "paired" {
		paired()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "pin" {
		pressure()
		return
	}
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
		for _, capRows := range []int{0, 2, 3} {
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
			var tailbuf [32]R
			tail := t.read(id, tailbuf[:0], 32)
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
	for _, v := range [][2]int{{1000, 1600}, {100000, 8}, {100000, 2}, {100000, 3}, {280000, 1}} {
		k, n := v[0], v[1]
		ss := make([]m.Series, k)
		a := make([]input, k*n)
		for i := range a {
			j := i % k
			ss[j].ID = uint32(j + 1)
			a[i] = input{&ss[j], R{TS: int64(i), Word: uint64(i)}}
		}
		for _, c := range []int{0, 2, 3, 3, 2, 0} {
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
func (t *table) prefix(id uint32) []R {
	if t.p != nil {
		return t.p.prefix(id)
	}
	v, _, _, _, _ := t.b.Lookup(id, true)
	return v
}
func pressure() {
	fmt.Println("k mode rows active retained copied oldSlices")
	for _, k := range []int{2000, 100000, 240000} {
		for _, mode := range []int{0, 2, 3} {
			runtime.GC()
			t := fresh(mode)
			ss := make([]m.Series, k)
			batch := make([]input, B)
			last := make([][]R, k)
			var held [][]R
			var retained, copied int64
			var first bool
			for cycle := 0; ; cycle++ {
				for j := 0; j < k; j += B {
					for i := range batch {
						x := i + j
						ss[x].ID = uint32(x + 1)
						batch[i] = input{&ss[x], R{TS: int64(cycle), Word: uint64(x)}}
					}
					t.write(batch)
					for i := j; i < j+B; i++ {
						v := t.prefix(uint32(i + 1))
						prev := last[i]
						if len(v) != cycle+1 || v[cycle].Word != uint64(i) {
							panic("length")
						}
						if len(prev) > 0 && &prev[0] != &v[0] {
							held = append(held, prev)
							copied += int64(len(prev)) * 16
							if (mode == 0 && len(prev) > 4) || (mode != 0 && len(prev) >= mode) {
								retained += int64(len(prev)) * 16
							}
						}
						last[i] = v
					}
					if t.cost()+retained > limit {
						if !first {
							fmt.Println(k, mode, cycle*k+j+B, t.cost(), retained, copied, len(held))
							first = true
						}
						if t.cost() > limit {
							fmt.Println(k, mode, cycle*k+j+B, t.cost(), retained, copied, len(held))
							goto check
						}
					}
				}
			}
		check:
			for _, arr := range held {
				for i, r := range arr {
					if r.Word != arr[0].Word || r.TS != int64(i) {
						panic("prefix")
					}
				}
			}
			if mode != 0 && copied != t.p.copied {
				panic("copy count")
			}
			runtime.KeepAlive(held)
			t.b.Detach()
		}
	}
}

func paired() {
	fmt.Println("k n pass mode write_ns tail_ns full_ns")
	for _, v := range [][2]int{{280000, 1}, {100000, 8}, {1000, 1600}} {
		k, n := v[0], v[1]
		ss := make([]m.Series, k)
		a := make([]input, k*n)
		for i := range a {
			j := i % k
			ss[j].ID = uint32(j + 1)
			a[i] = input{&ss[j], R{TS: int64(i), Word: uint64(i)}}
		}
		for pass, order := range [][3]int{{0, 2, 3}, {3, 2, 0}, {2, 3, 0}, {0, 3, 2}, {3, 0, 2}, {2, 0, 3}} {
			for _, mode := range order {
				runtime.GC()
				st := tick()
				t := fresh(mode)
				for i := 0; i < len(a); i += B {
					t.write(a[i : i+B])
				}
				elapsed := tick() - st
				if t.cost() > limit {
					panic("budget")
				}
				fmt.Printf("%d %d %d %d %.2f", k, n, pass, mode, float64(elapsed)*1e9/float64(hz)/float64(len(a)))
				buf := make([]R, 0, n)
				for _, width := range []int{32, N} {
					st = tick()
					for j := 0; j < 16384; j++ {
						buf = t.read(uint32(j*7919%k+1), buf, width)
					}
					fmt.Printf(" %.2f", float64(tick()-st)*1e9/float64(hz)/16384)
				}
				for j := 0; j < k; j++ {
					buf = t.read(uint32(j+1), buf, N)
					if len(buf) != n {
						panic("length")
					}
					for l, r := range buf {
						if r != a[l*k+j].r {
							panic("value")
						}
					}
				}
				fmt.Println()
				t.b.Detach()
			}
		}
	}
}
