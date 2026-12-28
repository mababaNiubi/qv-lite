//go:build ignore

package main

import (
	"fmt"
	"math/rand"
	"slices"
)

func main() {
	var arr [limit]int
	var raw [32768]byte
	var positions, work, output [limit]int
	rng := rand.New(rand.NewSource(80213))
	count := 0
	test := func(n, k int) {
		var freq [limit]int
		for _, j := range arr[:n] {
			freq[j]++
		}
		var start [limit]int
		for i := 1; i < k; i++ {
			start[i] = start[i-1] + freq[i-1]
		}
		for i, j := range arr[:n] {
			positions[start[j]] = i
			start[j]++
		}
		for _, win := range []bool{false, true} {
			a := support{ids: make([]uint64, k), order: arr[:n], freq: freq[:k]}
			var enc, dec [4]slots16
			w := writer{buf: raw[:]}
			g := windows(a, &w, nil, win, &enc)
			off := 0
			for j := range g {
				lo, hi := (j*k+g-1)/g, ((j+1)*k+g-1)/g
				end := start[hi-1]
				emit(&w, &enc[j], freq[lo:hi], positions[off:end], work[:])
				off = end
			}
			s := stream{b: raw[:(w.pos+7)/8], reading: true}
			for i := 0; i < n; i++ {
				output[i] = -1
			}
			a.order = output[:n]
			must(windows(a, nil, &s, win, &dec) == g)
			for j := range g {
				lo, hi := (j*k+g-1)/g, ((j+1)*k+g-1)/g
				recoverGroup(&s, &dec[j], freq[lo:hi], output[:n], lo)
			}
			must(s.pos == w.pos && slices.Equal(arr[:n], output[:n]))
		}
		count++
	}
	for n := 3; n <= 8; n++ {
		for u := 0; u < 1<<(2*n); u++ {
			mask := 0
			for i := range n {
				arr[i] = (u >> (2 * i)) & 3
				mask |= 1 << arr[i]
			}
			if mask == 15 {
				test(n, 4)
			}
		}
	}
	first := count
	for n := 3; n <= 1024; n++ {
		for _, k := range []int{3, min(n, 4), min(n, 7), min(n, 17), min(n, 63), min(n, 129), n} {
			for i := range n {
				arr[i] = i % k
			}
			rng.Shuffle(n, func(i, j int) { arr[i], arr[j] = arr[j], arr[i] })
			test(n, k)
		}
	}
	fmt.Println("exhaustive,stress")
	fmt.Println(first, ",", count-first)
}
