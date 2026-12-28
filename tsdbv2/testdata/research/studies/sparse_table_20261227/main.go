package main

import (
	"fmt"
	m "github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
	"math"
	"unsafe"
)

const N = 4000000
const B = 2000
const page = 65536

func main() {
	t := m.New(0)
	ss := make([]m.Series, 300000)
	for i := range ss {
		if i%B == 0 {
			t.BeginBlock()
		}
		ss[i].ID = uint32(i + 1)
		t.Append(&ss[i], m.Row{}, true)
		if i%B == B-1 {
			t.Publish()
		}
	}
	slots, _ := t.Allocation()
	fmt.Println("Buffer Slot Series slotsAllocated", unsafe.Sizeof(m.Buffer{}), m.SlotBytes, unsafe.Sizeof(m.Series{}), slots)
	for _, k := range []int{1000, 10000, 100000, 1000000, 1500000} {
		for _, mode := range []string{"fixed", "change", "spread", "shuffle", "burst"} {
			if k != 1000000 && mode != "fixed" && mode != "change" {
				continue
			}
			run(k, mode)
		}
	}
}
func run(k int, mode string) {
	// One arena. Directory grows down, records grow up. Reserve 64 KiB for metadata.
	a := make([]uint32, (32<<20-65536)/4)
	live := make([]uint32, k)
	for i := range live {
		live[i] = uint32(i + 1)
	}
	key := func(i int) uint32 {
		s := i % k
		switch mode {
		case "change":
			if i%101 == 0 {
				live[s] = uint32(k + i/101 + 1)
			}
		case "spread":
			return uint32(s+1) * 2654435761
		case "shuffle":
			return uint32((s*[]int{1, 7919, 65537, 999983}[i/k]+i/k*317)%k + 1)
		case "burst":
			return uint32(i/4 + 1)
		}
		return live[s]
	}
	row := func(i int) (uint64, uint64) {
		return 3600000000000 + uint64(i/k)*1000000, math.Float64bits(float64(10000+(i%k)%1000+((i/k)*7+i%k)%37) / 100)
	}
	// Oracle only, outside candidate. For each ordinal verify exactly one visit, SID, TS, Word and order.
	ids := make([]uint32, N)
	for i := range ids {
		ids[i] = key(i)
	}
	for _, dense := range []bool{true, false} {
		if dense && mode == "spread" {
			continue
		}
		top := len(a) - page
		clear(a[top:])
		n, start, parts, runs, singles, first := 0, 0, 0, 0, 0, 0
		pos := func(id uint32) int {
			if dense {
				return int(id>>16) + len(a) - page
			}
			return int((id*2654435761)>>16) + len(a) - page
		}
		flush := func() {
			if n == 0 {
				return
			}
			if first == 0 {
				first = n
			}
			parts++
			count := 0
			for j, h := range a[len(a)-page:] {
				if h == 0 {
					continue
				}
				for l := 0; l < page; l++ {
					p := h
					id := uint32(j*page + l)
					if dense {
						p = a[int(h)+l]
					} else {
						if l > 0 {
							break
						}
						id = 0
					}
					size := 0
					finish := func() {
						if size > 0 {
							runs += (size + 511) / 512
							if size%512 == 1 {
								singles++
							}
						}
					}
					for p != 0 {
						x := int(p) - 1
						off := 5 * x
						if !dense {
							off = 6 * x
							if a[off+5] != id {
								finish()
								size = 0
								id = a[off+5]
							}
						}
						ts, w := row(start + x)
						if ids[start+x] != id || uint64(a[off])|uint64(a[off+1])<<32 != ts || uint64(a[off+2])|uint64(a[off+3])<<32 != w {
							panic("roundtrip")
						}
						ids[start+x] = 0
						size++
						count++
						next := a[off+4]
						if next != 0 && (dense || a[6*(next-1)+5] == id) && next >= p {
							panic("order")
						}
						p = next
					}
					finish()
				}
			}
			if count != n {
				panic("count")
			}
			start += n
			n = 0
			top = len(a) - page
			clear(a[top:])
		}
		for i, id := range ids {
			if i%B == 0 {
				if dense {
					var pages [B]int
					added := 0
					for _, v := range ids[i : i+B] {
						j := pos(v)
						if a[j] == 0 {
							pages[added] = j
							added++
							a[j] = 1
						}
					}
					for _, j := range pages[:added] {
						a[j] = 0
					}
					if 5*(n+B) > top-added*page {
						flush()
					}
				} else if 6*(n+B) > top {
					flush()
				}
			}
			j := pos(id)
			off := 5 * n
			if dense {
				if a[j] == 0 {
					top -= page
					clear(a[top : top+page])
					a[j] = uint32(top)
				}
				j = int(a[j]) + int(id%page)
			} else {
				off = 6 * n
				a[off+5] = id
				for a[j] != 0 {
					p := 6 * (a[j] - 1)
					if a[p+5] >= id {
						break
					}
					j = int(p) + 4
				}
			}
			if off+5 > top {
				panic("capacity")
			}
			ts, w := row(i)
			a[off], a[off+1], a[off+2], a[off+3], a[off+4] = uint32(ts), uint32(ts>>32), uint32(w), uint32(w>>32), a[j]
			n++
			a[j] = uint32(n)
		}
		flush()
		fmt.Println(k, mode, dense, first, parts, runs, singles)
		for i := range live {
			live[i] = uint32(i + 1)
		}
		for i := range ids {
			ids[i] = key(i)
		}
	}
}
