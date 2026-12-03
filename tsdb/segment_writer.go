package tsdb

import (
	"fmt"
	"io"
)

// FileWriter appends blocks to one segment file and owns the commit/rollback of
// a flush transaction. Block bytes are written directly; each block's header
// and length prefix are part of the stream.
type FileWriter interface {
	OpenWriter() error
	Write(p []byte) (n int, err error)
	FlushBlock() error
	Commit() error
	Cleanup() error
	Size() int64
	PhysicalSize() int64
	RollbackLastCommit() error
}

// fileWriter is a FileWriter over a BlockFile. A commit is soft: it writes the
// index and header but keeps the handle open, because the next flush usually
// appends to the same segment. lastOpenWrtOffset records where the current
// transaction started, which is what a rollback truncates back to.
type fileWriter struct {
	filePath          string
	bf                *BlockFile
	closed            bool
	writeOffset       int64
	lastOpenWrtOffset int64
	compressor        BlockCompressor
}

// NewFileWriter returns a writer for the segment file. Nothing is opened until
// OpenWriter, so a writer can be created for a file that does not exist yet.
func NewFileWriter(filePath string, compressor BlockCompressor) FileWriter {
	return &fileWriter{
		filePath:   filePath,
		closed:     true,
		compressor: compressor,
	}
}

// OpenWriter opens the file for appending and records the rollback point. An
// already open file (kept open by a soft commit) is reused.
func (w *fileWriter) OpenWriter() error {
	if !w.closed {
		// Already open (soft-commit kept it open). Snapshot the current size
		// as the rollback point for this transaction.
		if w.bf != nil {
			w.lastOpenWrtOffset = w.bf.Size()
		}
		return nil
	}
	bf, err := OpenBlockFile(w.filePath, w.compressor, BlockSizeDef)
	if err != nil {
		return fmt.Errorf("unable to open file: %v", err)
	}
	w.bf = bf
	w.bf.Seek(0, io.SeekEnd)
	w.writeOffset = bf.Size()
	w.lastOpenWrtOffset = bf.Size()
	w.closed = false
	return nil
}

// Write appends raw bytes to the current block, flushing the block when it
// fills.
func (w *fileWriter) Write(p []byte) (n int, err error) {
	if w.bf == nil || w.closed {
		return 0, ErrorWriterNotOpen
	}
	n, err = w.bf.Write(p)
	if err != nil {
		return n, err
	}
	w.writeOffset += int64(n)
	return n, nil
}

// writeParts writes several slices under one BlockFile lock; see
// BlockFile.writeParts.
func (w *fileWriter) writeParts(parts ...[]byte) (int, error) {
	if w.bf == nil || w.closed {
		return 0, ErrorWriterNotOpen
	}
	n, err := w.bf.writeParts(parts...)
	w.writeOffset += int64(n)
	return n, err
}

// FlushBlock syncs the file so the blocks written so far are durable before the
// index that will reference them.
func (w *fileWriter) FlushBlock() error {
	if w.bf == nil {
		return nil
	}
	return w.bf.Sync()
}

// Commit publishes the data written so far: the block index and header are
// written and the file is synced. The handle stays open for the next flush.
func (w *fileWriter) Commit() error {
	if w.bf == nil || w.closed {
		return nil
	}
	// Soft commit: write index + header but keep the file open for next flush.
	if err := w.bf.Commit(); err != nil {
		return fmt.Errorf("failed to commit file: %v", err)
	}
	return nil
}

// Cleanup truly closes the underlying BlockFile. Called when a new segment
// is added or when the table is shutting down.
func (w *fileWriter) Cleanup() error {
	if w.bf == nil || w.closed {
		return nil
	}
	w.closed = true
	if err := w.bf.Close(); err != nil {
		return fmt.Errorf("failed to close file: %v", err)
	}
	w.bf = nil
	return nil
}

// Size is the logical write position, and PhysicalSize the space the file takes
// on disk including headers and index. Rotation is driven by PhysicalSize.
func (w *fileWriter) Size() int64 { return w.writeOffset }

// PhysicalSize reports the bytes on disk, including buffered data.
func (w *fileWriter) PhysicalSize() int64 {
	if w.bf == nil {
		return 0
	}
	return w.bf.PhysicalSize()
}

// RollbackLastCommit truncates the file back to the position it had when the
// current transaction opened, discarding every block written since.
func (w *fileWriter) RollbackLastCommit() error {
	// Close the current writer's handle if open (from a soft-commit).
	if w.bf != nil && !w.closed {
		_ = w.bf.Drop()
		w.bf = nil
		w.closed = true
	}
	bf, err := OpenBlockFile(w.filePath, w.compressor, BlockSizeDef)
	if err != nil {
		return err
	}
	defer bf.Close()
	return bf.Truncate(w.lastOpenWrtOffset)
}
