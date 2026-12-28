//go:build ignore

package main

import (
	"encoding/csv"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
)

func main() {
	fmt.Println("panel,part,id,points,blocks,tried,chosen,selected,old,new,low0,low1,width0,width1,meta")
	files, err := filepath.Glob("bin/audit/v2spike/codec-layout-v5/_build/fields/*.csv")
	must(err == nil && len(files) == 7)
	for j, p := range files {
		f, e := os.Open(p)
		must(e == nil)
		lines, e := csv.NewReader(f).ReadAll()
		must(e == nil)
		f.Close()
		x := make([]uint64, 0, len(lines)-1)
		for _, r := range lines[1:] {
			v, e := strconv.ParseFloat(r[1], 64)
			must(e == nil)
			x = append(x, math.Float64bits(v))
		}
		measure(filepath.Base(p), j, x, "extra")
	}
}
