package main

import (
	"net"
	"sync"
)

// Per-request gates do not cover TLS handshakes or idle keep-alives.
// Reject excess sockets before starting a TLS goroutine. Management and data
// each have a listener, so a saturated data listener cannot block recovery.
type boundedListener struct {
	net.Listener
	slots chan struct{}
}

func (l *boundedListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.slots <- struct{}{}:
			return &countedConn{Conn: c, slots: l.slots}, nil
		default:
			_ = c.Close()
		}
	}
}

type countedConn struct {
	net.Conn
	once  sync.Once
	slots chan struct{}
}

func (c *countedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() { <-c.slots })
	return err
}
