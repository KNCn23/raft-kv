// Command raftsim runs the cluster simulation outside of go test: many seeds
// to look for failures, or one seed with a full trace to study it.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/KNCn23/raft-kv/internal/sim"
)

func main() {
	seed := flag.Uint64("seed", 1, "first seed")
	count := flag.Uint64("count", 1, "number of seeds")
	verbose := flag.Bool("v", false, "print every message and fault (with -count 1)")
	first := flag.Bool("first", false, "stop at the first seed that fails")
	flag.Parse()

	var (
		done  atomic.Uint64
		mu    sync.Mutex
		total sim.Stats
		bad   = map[uint64]error{}
		stop  atomic.Bool
		wg    sync.WaitGroup
	)
	out := bufio.NewWriter(os.Stdout)
	var trace io.Writer
	if *verbose && *count == 1 {
		trace = out
	}
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for i := done.Add(1) - 1; i < *count && !stop.Load(); i = done.Add(1) - 1 {
				stats, err := sim.Run(*seed+i, trace)
				mu.Lock()
				total.Add(stats)
				if err != nil {
					bad[*seed+i] = err
					stop.Store(*first)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	// Seeds are started in order, so the lowest one that fails is always found.
	for i, s := range slices.Sorted(maps.Keys(bad)) {
		if i == 0 || !*first {
			fmt.Fprintf(out, "seed %d: %v\n", s, bad[s])
		}
	}
	if !*first {
		fmt.Fprintf(out, "%d of %d runs failed\n%+v\n", len(bad), *count, total)
	}
	out.Flush()
	if len(bad) > 0 {
		os.Exit(1)
	}
}
