package main

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KNCn23/raft-kv/internal/client"
	"github.com/KNCn23/raft-kv/internal/linear"
)

// The tests below start real processes on real ports and kill them.

type testCluster struct {
	t      *testing.T
	binary string
	dir    string
	nodes  []string
	views  [][]string // what each node believes the addresses to be
	cmds   []*exec.Cmd
	stdins []io.Closer
}

func build(t *testing.T) string {
	binary := filepath.Join(t.TempDir(), "raftkv.exe")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	return binary
}

func newCluster(t *testing.T, size int) *testCluster {
	c := &testCluster{t: t, binary: build(t), dir: t.TempDir(), cmds: make([]*exec.Cmd, size), stdins: make([]io.Closer, size)}
	for range size {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		c.nodes = append(c.nodes, l.Addr().String())
	}
	for range size {
		c.views = append(c.views, c.nodes)
	}
	t.Cleanup(func() {
		for i := range c.cmds {
			c.kill(i)
		}
	})
	return c
}

func (c *testCluster) start(i int) {
	c.t.Helper()
	cmd := exec.Command(c.binary, "node", "-child", "-id", fmt.Sprint(i+1), "-nodes", strings.Join(c.views[i], ","), "-dir", c.dir)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		c.t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.cmds[i], c.stdins[i] = cmd, stdin
}

func (c *testCluster) kill(i int) {
	if c.cmds[i] != nil {
		c.cmds[i].Process.Kill()
		c.cmds[i].Wait()
		c.cmds[i] = nil
	}
}

func (c *testCluster) leader() int {
	c.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if i := findLeader(c.t.Context(), client.New(c.nodes), c.nodes); i > 0 {
			return i - 1
		}
	}
	c.t.Fatal("no leader")
	return 0
}

func TestLeaderCrash(t *testing.T) {
	c := newCluster(t, 3)
	for i := range c.nodes {
		c.start(i)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	kv := client.New(c.nodes)
	check := func(key, want string) {
		t.Helper()
		if got, ok, err := kv.Get(ctx, key); err != nil || got != want || ok != (want != "") {
			t.Fatalf("%s: %q %v %v, want %q", key, got, ok, err, want)
		}
	}
	put := func(key, value string) {
		t.Helper()
		if _, err := kv.Put(ctx, key, value); err != nil {
			t.Fatal(err)
		}
	}
	put("a", "1")
	put("b/../ü?&", "2")

	first := c.leader()
	c.kill(first)
	check("a", "1")
	check("b/../ü?&", "2")
	put("a", "3")
	if existed, err := kv.Delete(ctx, "b/../ü?&"); err != nil || !existed {
		t.Fatal(existed, err)
	}

	// Without a majority nothing can be confirmed, not even a read.
	second := c.leader()
	c.kill(second)
	short, cancelShort := context.WithTimeout(ctx, 3*time.Second)
	if _, _, err := client.New(c.nodes).Get(short, "a"); err == nil {
		t.Fatal("one of three nodes answered alone")
	}
	cancelShort()

	c.start(first)
	c.start(second)
	check("a", "3")
	check("b/../ü?&", "")

	// All nodes crash; everything has to come back from disk.
	for i := range c.nodes {
		c.kill(i)
	}
	for i := range c.nodes {
		c.start(i)
	}
	check("a", "3")
}

func TestLinearizableWhileLeadersCrash(t *testing.T) {
	c := newCluster(t, 3)
	for i := range c.nodes {
		c.start(i)
	}
	c.leader()
	begin := time.Now()
	stop := begin.Add(6 * time.Second)
	var (
		mu  sync.Mutex
		ops []linear.Op
		wg  sync.WaitGroup
	)
	for worker := range 4 {
		wg.Go(func() {
			kv := client.New(c.nodes)
			for i := 0; time.Now().Before(stop); i++ {
				op := linear.Op{Kind: linear.Kind(rand.IntN(3)), Call: int64(time.Since(begin)), Return: linear.Pending}
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				var err error
				switch op.Kind {
				case linear.Get:
					op.Value, op.Existed, err = kv.Get(ctx, "k")
				case linear.Put:
					op.Value = fmt.Sprintf("%d.%d", worker, i)
					op.Existed, err = kv.Put(ctx, "k", op.Value)
				case linear.Delete:
					op.Existed, err = kv.Delete(ctx, "k")
				}
				cancel()
				if err == nil {
					op.Return = int64(time.Since(begin))
				} else {
					t.Error(err)
				}
				mu.Lock()
				ops = append(ops, op)
				mu.Unlock()
				time.Sleep(time.Duration(rand.IntN(10)) * time.Millisecond)
			}
		})
	}
	for range 2 {
		time.Sleep(time.Second)
		i := c.leader()
		c.kill(i)
		time.Sleep(time.Second)
		c.start(i)
	}
	wg.Wait()
	t.Logf("%d operations", len(ops))
	if len(ops) < 50 {
		t.Error("too few operations to mean anything")
	}
	if !linear.Check(ops) {
		t.Error("the history is not linearizable")
	}
}

func TestHTTP(t *testing.T) {
	c := newCluster(t, 3)
	for i := range c.nodes {
		c.start(i)
	}
	leader := c.leader()
	follower := c.nodes[(leader+1)%3]
	request := func(method, url, body string, header ...string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < len(header); i += 2 {
			req.Header.Set(header[i], header[i+1])
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		return resp
	}
	// Any HTTP client that follows redirects can talk to any node.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		resp := request("PUT", "http://"+follower+"/kv?key=x", "hello")
		if resp.StatusCode == http.StatusNoContent {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(resp.Status)
		}
	}
	resp := request("GET", "http://"+follower+"/kv?key=x", "")
	if b, _ := io.ReadAll(resp.Body); resp.StatusCode != 200 || string(b) != "hello" {
		t.Fatal(resp.Status, string(b))
	}
	base := "http://" + c.nodes[c.leader()]
	for _, bad := range []struct {
		method, path, body string
		header             []string
		status             int
	}{
		{"GET", "/kv", "", nil, 400},
		{"GET", "/kv?key=nothing", "", nil, 404},
		{"POST", "/kv?key=x", "", nil, 405},
		{"GET", "/other", "", nil, 404},
		{"PUT", "/kv?key=x", strings.Repeat("x", 1<<20+1), nil, 413},
		{"PUT", "/kv?key=x", "v", []string{"X-Raft-Client", "5"}, 400},
		{"PUT", "/kv?key=x", "v", []string{"X-Raft-Client", "5", "X-Raft-Seq", "0"}, 400},
		{"POST", "/raft", "junk", nil, 400},
		{"POST", "/raft", "junk", []string{"Content-Type", "application/x-raft-messages"}, 400},
	} {
		if resp := request(bad.method, base+bad.path, bad.body, bad.header...); resp.StatusCode != bad.status {
			t.Errorf("%s %s: %s, want %d", bad.method, bad.path, resp.Status, bad.status)
		}
	}
	if resp := request("PUT", base+"/kv?key=x", strings.Repeat("y", 1<<20)); resp.StatusCode != 204 {
		t.Errorf("largest value: %s", resp.Status)
	}
}

// The interactive cluster command, used the way the README shows it.
func TestClusterCommand(t *testing.T) {
	c := newCluster(t, 3)
	list := strings.Join(c.nodes, ",")
	cmd := exec.Command(c.binary, "cluster", "-nodes", list, "-dir", c.dir)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	cmd.Stdout, cmd.Stderr = &out, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c.leader()
	raftkv := func(want string, args ...string) {
		t.Helper()
		args = append([]string{args[0], "-nodes", list}, args[1:]...)
		if got, err := exec.Command(c.binary, args...).Output(); err != nil || strings.TrimSpace(string(got)) != want {
			t.Fatalf("%v: %q %v", args, got, err)
		}
	}
	raftkv("", "put", "color", "blue")
	fmt.Fprintln(stdin, "kill leader")
	raftkv("blue", "get", "color")
	raftkv("", "delete", "color")
	if exec.Command(c.binary, "get", "-nodes", list, "color").Run() == nil {
		t.Error("deleted key was found")
	}
	fmt.Fprintln(stdin, "quit")
	if err := cmd.Wait(); err != nil {
		t.Error(err)
	}
	if !strings.Contains(out.String(), "has stopped") {
		t.Errorf("the leader was not killed: %s", out.String())
	}
	for _, node := range c.nodes {
		if conn, err := net.DialTimeout("tcp", node, 500*time.Millisecond); err == nil {
			conn.Close()
			t.Errorf("%s is still running", node)
		}
	}
}
