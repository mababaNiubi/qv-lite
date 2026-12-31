package server

import (
	"errors"
	"os"
	"slices"
	"syscall"
)

// A failed journal can retain an I/O error for the lifetime of the
// database. A new free-space sample does not prove that it recovered.
// Publish an immutable list only on the failure path. Other databases
// continue operating, subject to the instance-wide free-space check.
func (s *Server) recordWriteError(db string, err error) {
	var path *os.PathError
	var call *os.SyscallError
	if !errors.As(err, &path) && !errors.As(err, &call) && !errors.Is(err, syscall.ENOSPC) && !errors.Is(err, syscall.EIO) {
		return
	}
	for {
		prev := s.recovery.Load()
		var next []string
		if prev != nil {
			if slices.Contains(*prev, db) {
				return
			}
			next = slices.Clone(*prev)
		}
		next = append(next, db)
		if s.recovery.CompareAndSwap(prev, &next) {
			return
		}
	}
}

func (s *Server) unhealthyDatabases() []string {
	if list := s.recovery.Load(); list != nil {
		return *list
	}
	return []string{}
}

func (s *Server) rejectFailedDatabase(o reply, db string) bool {
	if list := s.recovery.Load(); list != nil && slices.Contains(*list, db) {
		o.fail(503, "RECOVERY_REQUIRED")
		return true
	}
	return false
}
