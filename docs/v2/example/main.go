package main

import (
	"errors"
	"fmt"
	"log"
	"os"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

const (
	tag = "pump-01"
	t1  = int64(1_000_000_000)
	t2  = int64(2_000_000_000)
)

func withStore(dir string, work func(*tsdb.tsdbv2) error) (err error) {
	store, err := tsdb.tsdbv2.OpenStore(dir, tsdb.tsdbv2{Sync: tsdb.tsdbv2.Synced})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	return work(store)
}

func writePlant(store *tsdb.tsdbv2, name string, base int64) error {
	db, err := store.CreateDatabase(name)
	if err != nil {
		return err
	}
	err = db.CreateIntTable("counter")
	if err != nil {
		return err
	}
	err = db.WriteIntBatch("counter", []tsdb.tsdbv2{
		{Tag: tag, Timestamp: t2, Value: base + 1},
		{Tag: tag, Timestamp: t1, Value: base},
	})
	if err != nil {
		return err
	}
	rows, err := db.QueryInt("counter", tag, t1, t2)
	if err != nil {
		return err
	}
	for _, row := range rows {
		value := row.V
		fmt.Printf("%s 范围 %d %d\n", name, row.Tms, value)
	}
	if err := db.Sync(); err != nil {
		return err
	}
	return db.Flush("counter")
}

func readLatest(store *tsdb.tsdbv2, name string) error {
	db, err := store.Database(name)
	if err != nil {
		return err
	}
	row, found, err := db.QueryLatestInt("counter", tag)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%s 找不到可见末值", name)
	}
	value := row.V
	fmt.Printf("%s 重开末值 %d %d\n", name, row.Tms, value)
	return nil
}

func run() error {
	dir, err := os.MkdirTemp("", "qv-store-example-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	err = withStore(dir, func(store *tsdb.tsdbv2) error {
		if err := writePlant(store, "东厂区", 9_007_199_254_740_993); err != nil {
			return err
		}
		return writePlant(store, "西厂区", 7)
	})
	if err != nil {
		return err
	}
	return withStore(dir, func(store *tsdb.tsdbv2) error {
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
