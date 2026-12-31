package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/KNCn23/raft-kv/internal/client"
)

const clusterHelp = `commands: status | kill N | kill leader | start N | quit
Use put, get and delete from another terminal.
`

type process struct {
	cmd    *exec.Cmd
	stdin  io.Closer // closing it tells the node to exit
	exited chan struct{}
}

func (p *process) running() bool {
	if p == nil {
		return false
	}
	select {
	case <-p.exited:
		return false
	default:
		return true
	}
}

// cluster runs every node as a process of its own, so that kill is a real
// crash.
func cluster(ctx context.Context, nodes []string, list, dir string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	processes := make([]*process, len(nodes))
	start := func(i int) error {
		cmd := exec.Command(self, "node", "-child", "-id", strconv.Itoa(i+1), "-nodes", list, "-dir", dir)
		cmd.Stderr = os.Stderr
		stdin, err := cmd.StdinPipe()
		if err != nil {
			return err
		}
		if err := cmd.Start(); err != nil {
			return err
		}
		p := &process{cmd, stdin, make(chan struct{})}
		processes[i] = p
		go func() {
			err := cmd.Wait()
			fmt.Printf("node %d has stopped (%v)\n", i+1, err)
			close(p.exited)
		}()
		return nil
	}
	defer func() {
		for _, p := range processes {
			if p.running() {
				p.stdin.Close()
			}
		}
		for _, p := range processes {
			if p == nil {
				continue
			}
			select {
			case <-p.exited:
			case <-time.After(5 * time.Second):
				p.cmd.Process.Kill()
			}
		}
	}()
	for i := range nodes {
		if err := start(i); err != nil {
			return err
		}
	}
	fmt.Print(clusterHelp)

	lines := make(chan string)
	go func() {
		input := bufio.NewScanner(os.Stdin)
		for input.Scan() {
			lines <- input.Text()
		}
	}()
	c := client.New(nodes)
	for {
		var words []string
		select {
		case <-ctx.Done():
			return nil
		case line := <-lines:
			words = strings.Fields(line)
		}
		if len(words) == 0 {
			continue
		}
		node := 0
		if len(words) == 2 {
			if words[1] == "leader" {
				node = findLeader(ctx, c, nodes)
			} else {
				node, _ = strconv.Atoi(words[1])
			}
			if node < 1 || node > len(nodes) {
				fmt.Println("no such node")
				continue
			}
		}
		switch {
		case words[0] == "quit" && node == 0:
			return nil
		case words[0] == "status" && node == 0:
			printStatus(ctx, c, nodes)
		case words[0] == "kill" && node > 0:
			if p := processes[node-1]; p.running() {
				p.cmd.Process.Kill()
				<-p.exited
			} else {
				fmt.Println("it is not running")
			}
		case words[0] == "start" && node > 0:
			if processes[node-1].running() {
				fmt.Println("it is already running")
			} else if err := start(node - 1); err != nil {
				fmt.Println(err)
			}
		default:
			fmt.Print(clusterHelp)
		}
	}
}

// findLeader returns the leader of the highest term, or 0.
func findLeader(ctx context.Context, c *client.Client, nodes []string) int {
	var leader int
	var term uint64
	for i, node := range nodes {
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		if s, err := c.Status(ctx, node); err == nil && s.Role == "leader" && s.Term > term {
			leader, term = i+1, s.Term
		}
		cancel()
	}
	return leader
}
