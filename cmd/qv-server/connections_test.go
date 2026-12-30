package main

import (
	"net"
	"testing"
	"time"
)

// Exercise admission before TLS. Idle sockets have no request slot yet.
func TestSocketBudget(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &boundedListener{Listener: ln, slots: make(chan struct{}, 1)}
	defer l.Close()
	dial := func() net.Conn {
		c, e := net.DialTimeout("tcp4", ln.Addr().String(), time.Second)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	dial()
	first, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	next := make(chan net.Conn, 1)
	go func() { c, _ := l.Accept(); next <- c }()
	blocked := dial()
	blocked.SetReadDeadline(time.Now().Add(2 * time.Second))
	var buf [1]byte
	if _, err = blocked.Read(buf[:]); err == nil {
		t.Fatal("idle peer admitted")
	} else if e, ok := err.(net.Error); ok && e.Timeout() {
		t.Fatal("idle peer retained")
	}
	first.Close()
	dial()
	select {
	case c := <-next:
		if c == nil {
			t.Fatal("accept failed")
		}
		c.Close()
		if len(l.slots) != 0 {
			t.Fatal("connection slot leaked")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("connection not reclaimed")
	}
}
