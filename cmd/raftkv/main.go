// Command raftkv runs nodes of the key-value store and talks to them.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/KNCn23/raft-kv/internal/client"
	"github.com/KNCn23/raft-kv/internal/server"
)

const usage = `usage: raftkv COMMAND [flags] [arguments]

  cluster               start all nodes on this machine
  node -id N            start one node
  put KEY VALUE         store a value
  get KEY               print a value
  delete KEY            remove a key
  status                show every node

flags:
  -nodes A,B,C          host:port of every node, in the same order everywhere
                        (default 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003)
  -dir DIR              cluster, node: where to keep the logs (default data)
  -timeout D            put, get, delete: when to give up (default 10s)
`

var errNotFound = errors.New("no such key")

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1], os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "raftkv:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, command string, args []string) error {
	flags := flag.NewFlagSet(command, flag.ExitOnError)
	flags.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	list := flags.String("nodes", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003", "")
	dir := flags.String("dir", "data", "")
	timeout := flags.Duration("timeout", 10*time.Second, "")
	id := flags.Uint64("id", 0, "")
	child := flags.Bool("child", false, "") // set by cluster: exit when stdin closes
	flags.Parse(args)
	nodes := strings.Split(*list, ",")

	want := map[string]int{"cluster": 0, "node": 0, "put": 2, "get": 1, "delete": 1, "status": 0}
	n, known := want[command]
	if !known || flags.NArg() != n {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}

	c := client.New(nodes)
	switch command {
	case "cluster":
		return cluster(ctx, nodes, *list, *dir)
	case "node":
		if *child {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			go func() {
				io.Copy(io.Discard, os.Stdin)
				cancel()
			}()
		}
		return server.Run(ctx, server.Config{
			Nodes: nodes, ID: *id, Dir: nodeDir(*dir, *id),
			Logger: log.New(os.Stderr, fmt.Sprintf("node %d: ", *id), log.Ltime|log.Lmicroseconds|log.Lmsgprefix),
		})
	case "status":
		printStatus(ctx, c, nodes)
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	key := flags.Arg(0)
	switch command {
	case "put":
		if _, err := c.Put(ctx, key, flags.Arg(1)); err != nil {
			return err
		}
	case "get":
		value, ok, err := c.Get(ctx, key)
		if err != nil {
			return err
		}
		if !ok {
			return errNotFound
		}
		fmt.Println(value)
	case "delete":
		existed, err := c.Delete(ctx, key)
		if err != nil {
			return err
		}
		if !existed {
			return errNotFound
		}
	}
	return nil
}

func nodeDir(dir string, id uint64) string { return filepath.Join(dir, fmt.Sprintf("node%d", id)) }

func printStatus(ctx context.Context, c *client.Client, nodes []string) {
	fmt.Println("node  address                role       term  entries  committed  keys")
	for i, node := range nodes {
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		s, err := c.Status(ctx, node)
		cancel()
		if err != nil {
			fmt.Printf("%4d  %-21s  down\n", i+1, node)
			continue
		}
		fmt.Printf("%4d  %-21s  %-9s  %4d  %7d  %9d  %4d\n", i+1, node, s.Role, s.Term, s.Entries, s.Commit, s.Keys)
	}
}
