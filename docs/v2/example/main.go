package main

import (
	"errors"
	"fmt"
	"log"
	"os"

	"github.com/mababaNiubi/qv-lite/tsdbv2"
	"github.com/mababaNiubi/variant"
)

const (
	tag = "pump-01"
	t1  = int64(1_000_000_000)
	t2  = int64(2_000_000_000)
)

func withStore(dir string, work func(*tsdbv2.Store) error) (err error) {
	store, err := tsdbv2.OpenStore(dir, tsdbv2.Options{Sync: tsdbv2.Synced})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	return work(store)
}

func writePlant(store *tsdbv2.Store, name string, base int64) error {
	db, err := store.CreateDatabase(name)
	if err != nil {
		return err
	}
	table, err := db.CreateTable("counter", tsdbv2.IntKind)
	if err != nil {
		return err
	}
	err = table.WriteBatch([]tsdbv2.ValuePoint{
		{Tag: tag, Timestamp: t2, Value: variant.NewInt64(base + 1)},
		{Tag: tag, Timestamp: t1, Value: variant.NewInt64(base)},
	})
	if err != nil {
		return err
	}
	rows, err := table.Query(tag, t1, t2)
	if err != nil {
		return err
	}
	for _, row := range rows {
		value, err := row.Value.AsInt64()
		if err != nil {
			return err
		}
		fmt.Printf("%s 范围 %d %d\n", name, row.Tms, value)
	}
	if err := table.Sync(); err != nil {
		return err
	}
	return table.Flush()
}

func readLatest(store *tsdbv2.Store, name string) error {
	db, err := store.Database(name)
	if err != nil {
		return err
	}
	table, err := db.Table("counter")
	if err != nil {
		return err
	}
	row, found, err := table.QueryLatest(tag)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%s 找不到可见末值", name)
	}
	value, err := row.Value.AsInt64()
	if err != nil {
		return err
	}
	fmt.Printf("%s 重开末值 %d %d\n", name, row.Tms, value)
	return nil
}

func run() error {
	dir, err := os.MkdirTemp("", "qv-store-example-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	err = withStore(dir, func(store *tsdbv2.Store) error {
		if err := writePlant(store, "东厂区", 9_007_199_254_740_993); err != nil {
			return err
		}
		return writePlant(store, "西厂区", 7)
	})
	if err != nil {
		return err
	}
	return withStore(dir, func(store *tsdbv2.Store) error {
		if err := readLatest(store, "东厂区"); err != nil {
			return err
		}
		return readLatest(store, "西厂区")
	})
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
