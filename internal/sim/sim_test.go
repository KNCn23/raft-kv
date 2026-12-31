package sim

import (
	"bytes"
	"flag"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

var seeds = flag.Uint64("seeds", 2000, "number of simulated clusters")

func TestCluster(t *testing.T) {
	var (
		next  atomic.Uint64
		mu    sync.Mutex
		total Stats
		wg    sync.WaitGroup
	)
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for seed := next.Add(1); seed <= *seeds && !t.Failed(); seed = next.Add(1) {
				stats, err := Run(seed, nil)
				if err != nil {
					t.Errorf("seed %d: %v\nreplay it with: go run ./cmd/raftsim -seed %d -v", seed, err, seed)
				}
				mu.Lock()
				total.Add(stats)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	t.Logf("%d clusters: %+v", *seeds, total)
	if t.Failed() || *seeds < 100 {
		return
	}
	// A test that never meets a fault proves nothing.
	for name, n := range map[string]int{
		"crashes": total.Crashes, "torn writes": total.TornWrites, "partitions": total.Partitions,
		"lost messages": total.Dropped, "duplicates": total.Duplicated,
		"unknown outcomes": total.Unknown, "interrupted requests": total.Interrupted,
	} {
		if n < 50 {
			t.Errorf("only %d %s", n, name)
		}
	}
	if total.Elections < 2*int(*seeds) {
		t.Errorf("only %d elections", total.Elections)
	}
}

func TestSameSeedSameRun(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		var a, b bytes.Buffer
		if _, err := Run(seed, &a); err != nil {
			t.Fatal(err)
		}
		if _, err := Run(seed, &b); err != nil {
			t.Fatal(err)
		}
		if a.Len() == 0 || !bytes.Equal(a.Bytes(), b.Bytes()) {
			t.Errorf("seed %d gave two different runs", seed)
		}
	}
}
