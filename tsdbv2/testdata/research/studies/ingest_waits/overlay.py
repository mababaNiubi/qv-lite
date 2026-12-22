"""Instrument executed wait paths in a Go overlay, preserving V2 queue and I/O operations."""
import json

from panel import HERE
from run import STORE, write_overlay


def instrument(base):
    path = write_overlay(base)
    mapping = json.loads(path.read_bytes())["Replace"]

    def edit(name, changes):
        src = STORE / name
        code = src.read_text(encoding="utf-8")
        for old, new in changes:
            if code.count(old) != 1:
                raise ValueError(f"expected one matching probe site in {name}: {old}")
            code = code.replace(old, new)
        dest = base / name
        dest.write_text(code, encoding="utf-8")
        mapping[str(src)] = str(dest)

    mapping[str(STORE / "study_waits.go")] = str(HERE / "observer.go.in")
    mapping[str(STORE / "study_waits_test.go")] = str(HERE / "probe_test.go")
    condition = "for len(in.queue) >= in.maxQueued && in.err == nil {"
    edit("ingest.go", [
        (condition, "var queueWait int64\n\t" + condition +
         "\n\t\tif queueWait == 0 { queueWait = monotonicNanos() }"),
        ("if err := in.err; err != nil {",
         'if queueWait != 0 { observed.Admission.finish("queue full", queueWait) }\n\tif err := in.err; err != nil {'),
        ("in.queue = nil\n\t\t// The queue has room",
         "in.queue = nil\n\t\tif len(blocks) != 0 { observed.QueueReleased = append(observed.QueueReleased, monotonicNanos()) }\n\t\t// The queue has room"),
    ])
    edit("write.go", [
        ("db.sealMu.Lock()", 'lockStart := monotonicNanos()\n\tdb.sealMu.Lock()\n\tobserved.Worker.finish("seal lock", lockStart)'),
        ("start := 0", "buildStart := monotonicNanos()\n\tstart := 0"),
        ("m.pubTouched = blockTouched", 'observed.Worker.finish("rows and frame", buildStart)\n\tm.pubTouched = blockTouched'),
        ("if err := db.cat.flushPending(); err != nil {",
         'seriesStart := monotonicNanos()\n\tseriesErr := db.cat.flushPending()\n\tobserved.Worker.finish("series", seriesStart)\n\tif err := seriesErr; err != nil {'),
        ("err := db.wal.append(db.walBuf, db.frameSeq)",
         'appendStart := monotonicNanos()\n\t\terr := db.wal.append(db.walBuf, db.frameSeq)\n\t\tobserved.Worker.finish("wal append", appendStart)'),
        ("touched[0].m.publishAll(touched)",
         'pubStart := monotonicNanos()\n\t\ttouched[0].m.publishAll(touched)\n\t\tobserved.Worker.finish("publish", pubStart)'),
        ("db.sealLocked()",
         'sealStart := monotonicNanos()\n\t\tdb.sealLocked()\n\t\tobserved.Worker.finish("auto seal", sealStart)\n\t\tobserved.AutoSeals = append(observed.AutoSeals, autoSealSample{m.rows, m.bytes})'),
    ])
    wal_lock = "func (w *wal) append(frames []byte, lastSeq uint64) error {\n\tw.mu.Lock()"
    edit("wal.go", [
        (wal_lock, wal_lock.replace("w.mu.Lock()", 'lockStart := monotonicNanos()\n\tw.mu.Lock()\n\tobserved.WAL.finish("wal lock", lockStart)')),
        ("if w.f == nil || w.size >= w.maxSize {\n\t\tif err := w.rotateLocked(); err != nil {",
         'if w.f == nil || w.size >= w.maxSize {\n\t\trotateStart := monotonicNanos()\n\t\trotateErr := w.rotateLocked()\n\t\tobserved.WAL.finish("rotate", rotateStart)\n\t\tif err := rotateErr; err != nil {'),
        ("n, err := w.f.Write(frames)",
         'writeStart := monotonicNanos()\n\tn, err := w.f.Write(frames)\n\tobserved.WAL.finish("file write", writeStart)\n\tobserved.WALBytes += int64(n)'),
    ])
    edit("flush.go", [
        ("db.sealMu.Lock()\n\terr := db.sealActive()",
         "observed.Published = monotonicNanos()\n\tdb.sealMu.Lock()\n\terr := db.sealActive()"),
        ("db.sealMu.Unlock()\n\tif err != nil {",
         "db.sealMu.Unlock()\n\tobserved.FinalSealed = monotonicNanos()\n\tif err != nil {"),
    ])
    path.write_text(json.dumps({"Replace": mapping}), encoding="utf-8")
    return path
