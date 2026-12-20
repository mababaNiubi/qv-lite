package wal

import (
	"fmt"
	"os"
	"testing"
	"time"
)

// 同步期间追加和轮转可以继续，回收必须等正在使用旧段的同步完成。
func TestWALSyncAllowsLaterBatchesToPublish(t *testing.T) {
	for _, rotate := range []bool{false, true} {
		t.Run(fmt.Sprint(rotate), func(t *testing.T) {
			size := int64(DefaultSegmentBytes)
			if rotate {
				size = 1
			}
			j, err := OpenShared(t.TempDir(), size, map[uint32]uint64{1: 0}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			appendRow := func() error { return j.Append([]Record{{TableID: 1, Schema: 1, Payload: []byte{1}}}) }
			if err := appendRow(); err != nil {
				t.Fatal(err)
			}
			entered, resume := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			go func() {
				done <- j.log.syncFiles(func(closed []walSegment, f *os.File) error {
					close(entered)
					<-resume
					return j.log.syncSegments(closed, f)
				})
			}()
			<-entered
			added := make(chan error, 1)
			go func() { added <- appendRow() }()
			select {
			case err = <-added:
			case <-time.After(3 * time.Second):
				t.Error("append blocked on sync")
			}
			close(resume)
			if e := <-done; e != nil || err != nil {
				t.Fatalf("sync %v, append %v", e, err)
			}
			if j.log.syncedThrough != 1 || !j.log.dirty.Load() {
				t.Fatal("sync covered later write")
			}
			if err := j.Sync(); err != nil || j.DurableThrough() != 2 {
				t.Fatal("second sync", err)
			}
			if err := j.Checkpoint(1, 2); err != nil {
				t.Fatal(err)
			}
		})
	}
}
