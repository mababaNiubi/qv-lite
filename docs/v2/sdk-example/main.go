// Example writes a demo series to a test instance and scans it back.
package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"os"
	"strings"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	secret, err := os.ReadFile(os.Getenv("QV_KEY_FILE"))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := client.Open(ctx, client.Options{Token: strings.TrimSpace(string(secret))})
	if err != nil {
		return err
	}
	defer c.Close()
	table := client.Table{DB: "plant", Name: "temperature", Kind: "float"}
	w, err := c.NewWriter(table, client.WriterOptions{})
	if err != nil {
		return err
	}
	start := time.Now().UnixNano() - 10000
	points := make([]client.Point, 100)
	for i := 0; i < 10000; i += len(points) {
		for j := range points {
			points[j] = client.Float("sdk-demo", start+int64(i+j), 20+float64((i+j)%50)/10)
		}
		if err = w.Append(ctx, points); err != nil {
			// Close still drains previously accepted points, unless the writer failed.
			closeErr := w.Close(ctx)
			return fmt.Errorf("append: %w (close=%v, confirmed=%d)", err, closeErr, w.Confirmed())
		}
	}
	if err = w.Close(ctx); err != nil {
		return fmt.Errorf("confirmed=%d: %w", w.Confirmed(), err)
	}
	fmt.Println("confirmed", w.Confirmed())
	n := 0
	err = c.Scan(ctx, table, "sdk-demo", start, start+10000, func(block []client.Point) error {
		n += len(block)
		fmt.Println("block", len(block), "first value", math.Float64frombits(block[0].Bits))
		return nil
	})
	if err != nil {
		return err
	}
	fmt.Println("read", n)
	return nil
}
