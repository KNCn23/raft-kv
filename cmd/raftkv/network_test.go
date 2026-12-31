package main

import (
	"context"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KNCn23/raft-kv/internal/client"
)

// link carries the connections that one node opens to another.
type link struct {
	target  string
	rate    int // bytes per second towards the target, 0 for no limit
	blocked atomic.Bool

	mu    sync.Mutex
	free  time.Time // when the link has sent everything so far
	conns []net.Conn
}

func (l *link) serve(listener net.Listener) {
	for {
		in, err := listener.Accept()
		if err != nil {
			return
		}
		out, err := net.Dial("tcp", l.target)
		if err != nil || l.blocked.Load() {
			in.Close()
			if err == nil {
				out.Close()
			}
			continue
		}
		l.mu.Lock()
		l.conns = append(l.conns, in, out)
		l.mu.Unlock()
		go func() {
			defer in.Close()
			io.Copy(in, out)
		}()
		go func() {
			defer out.Close()
			b := make([]byte, 4<<10)
			for {
				n, err := in.Read(b)
				l.delay(n)
				if _, werr := out.Write(b[:n]); err != nil || werr != nil {
					return
				}
			}
		}()
	}
}

func (l *link) delay(n int) {
	if l.rate == 0 {
		return
	}
	l.mu.Lock()
	if now := time.Now(); l.free.Before(now) {
		l.free = now
	}
	l.free = l.free.Add(time.Duration(n) * time.Second / time.Duration(l.rate))
	until := l.free
	l.mu.Unlock()
	time.Sleep(time.Until(until))
}

func (l *link) block() {
	l.blocked.Store(true)
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		c.Close()
	}
}

// addLinks puts a link between every two nodes; links[a][b] is from a to b.
func (c *testCluster) addLinks(rate int) [][]*link {
	links := make([][]*link, len(c.nodes))
	for a := range c.nodes {
		links[a] = make([]*link, len(c.nodes))
		c.views[a] = slices.Clone(c.nodes)
		for b := range c.nodes {
			if a == b {
				continue
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				c.t.Fatal(err)
			}
			c.t.Cleanup(func() { listener.Close() })
			links[a][b] = &link{target: c.nodes[b], rate: rate}
			c.views[a][b] = listener.Addr().String()
			go links[a][b].serve(listener)
		}
	}
	return links
}

// A leader whose heartbeats arrive but who hears no answers must make room for
// one that can commit.
func TestDeafLeaderIsReplaced(t *testing.T) {
	c := newCluster(t, 3)
	links := c.addLinks(0)
	for i := range c.nodes {
		c.start(i)
	}
	leader := c.leader()
	for from := range c.nodes {
		if from != leader {
			links[from][leader].block()
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := client.New(c.nodes).Put(ctx, "k", "v"); err != nil {
		t.Fatal(err)
	}
}

// Large values over 8 Mbit/s: a transfer takes longer than an election
// timeout, but that is no reason to replace the leader.
func TestLargeValuesOnSlowLinks(t *testing.T) {
	c := newCluster(t, 3)
	c.addLinks(1 << 20)
	for i := range c.nodes {
		c.start(i)
	}
	leader := c.leader()
	status := func() uint64 {
		s, err := client.New(c.nodes).Status(t.Context(), c.nodes[leader])
		if err != nil {
			t.Fatal(err)
		}
		return s.Term
	}
	term := status()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Go(func() {
			kv := client.New(c.nodes)
			for range 2 {
				if _, err := kv.Put(ctx, string(rune('a'+worker)), strings.Repeat("x", 1<<20)); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if now := status(); now != term {
		t.Errorf("term went from %d to %d", term, now)
	}
}
