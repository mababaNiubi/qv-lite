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
	slots   chan struct{}
	change  func(int64)
	refused func()
}

func (l *boundedListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.slots <- struct{}{}:
			if l.change != nil {
				l.change(1)
			}
			return &countedConn{Conn: c, slots: l.slots, change: l.change}, nil
		default:
			if l.refused != nil {
				l.refused()
			}
			_ = c.Close()
		}
	}
}

type countedConn struct {
	net.Conn
	once   sync.Once
	change func(int64)
	slots  chan struct{}
}

func (c *countedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() {
		<-c.slots
		if c.change != nil {
			c.change(-1)
		}
	})
	return err
}
