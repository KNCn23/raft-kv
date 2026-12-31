// Command mutants tests the tests. It plants one classic Raft mistake at a
// time and expects the simulation to notice each of them.
//
// The source files stay untouched: go build -overlay compiles the changed
// text in their place. Run it from the root of the repository.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
)

type mutant struct{ name, file, old, new string }

var mutants = []mutant{
	{"do not save the vote", "internal/wal/wal.go",
		"b = enc.U64(b, state.Vote)", "b = enc.U64(b, 0)"},
	{"vote twice in one term", "internal/raft/raft.go",
		"granted := free && upToDate", "granted := upToDate || free && upToDate"},
	{"vote for a candidate with an older log", "internal/raft/raft.go",
		"granted := free && upToDate", "granted := free || free && upToDate"},
	{"one vote too few for a majority", "internal/raft/raft.go",
		"return len(n.cfg.Peers)/2 + 1", "return len(n.cfg.Peers) / 2"},
	{"commit entries of earlier terms by counting", "internal/raft/raft.go",
		"index > n.commit && n.log[index].Term == n.state.Term", "index > n.commit"},
	{"skip the check of the previous entry", "internal/raft/raft.go",
		"term != m.LogTerm {", "term != m.LogTerm && false {"},
	{"let a delayed request shorten the log", "internal/raft/raft.go",
		"if n.log[e.Index].Term == e.Term {", "if n.log[e.Index].Term == e.Term && i < len(m.Entries)-1 {"},
	{"commit entries that are not known to match", "internal/raft/raft.go",
		"min(m.Commit, reply.Index)", "min(m.Commit, n.lastIndex())"},
	{"read without asking a majority", "internal/raft/raft.go",
		"seq := n.agreed(n.readSeq, func(p *progress) uint64 { return p.seq })", "seq := n.readSeq"},
	{"read before the leader knows what is committed", "internal/raft/raft.go",
		"if n.log[n.commit].Term != n.state.Term {", "if false {"},
	{"send before the log is synced", "internal/wal/wal.go",
		"if l.err = l.f.Sync(); l.err != nil {", "if l.err != nil {"},
	{"rely on records that were never synced", "internal/wal/wal.go",
		"if err := f.Sync(); err != nil {", "if err := error(nil); err != nil {"},
	{"never send an entry above the size limit", "internal/raft/raft.go",
		"size > n.cfg.MaxBytes && end > p.next", "size > n.cfg.MaxBytes"},
	{"accept a damaged record", "internal/wal/wal.go",
		"return body, end, true, crc32.Checksum(body, table) == binary.BigEndian.Uint32(b[4:])", "return body, end, true, true"},
	{"apply a repeated command again", "internal/kv/kv.go",
		"if c.Seq == last.seq {", "if false {"},
	{"confirm a write before it is committed", "internal/replica/replica.go",
		"r.writes = append(r.writes, w)\n\tr.byID[id] = w\n\tr.waiting++\n\tr.bytes += w.size", "r.replies = append(r.replies, Reply{Tag: w.tags[0]})"},
}

var firstFailure = regexp.MustCompile(`seed (\d+): (.*)`)

func main() {
	count := flag.Int("count", 20000, "seeds to try before a mistake counts as missed")
	flag.Parse()
	missed, err := run(*count)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mutants:", err)
		os.Exit(2)
	}
	if missed > 0 {
		fmt.Printf("%d mistakes were NOT noticed\n", missed)
		os.Exit(1)
	}
	fmt.Printf("all %d mistakes were noticed, and the correct code passes\n", len(mutants))
}

func run(count int) (missed int, err error) {
	dir, err := os.MkdirTemp("", "raft-mutants")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(dir)
	if out, failed, err := simulate(dir, nil, count); err != nil || failed {
		return 0, fmt.Errorf("the unchanged code has to pass first: %v\n%s", err, out)
	}
	for _, m := range mutants {
		source, err := os.ReadFile(m.file)
		if err != nil {
			return 0, err
		}
		if n := strings.Count(string(source), m.old); n != 1 {
			return 0, fmt.Errorf("%q: the text to replace occurs %d times in %s", m.name, n, m.file)
		}
		changed := filepath.Join(dir, "mutant.go")
		if err := os.WriteFile(changed, []byte(strings.Replace(string(source), m.old, m.new, 1)), 0o644); err != nil {
			return 0, err
		}
		original, err := filepath.Abs(m.file)
		if err != nil {
			return 0, err
		}
		out, failed, err := simulate(dir, map[string]string{original: changed}, count)
		if err != nil {
			return 0, fmt.Errorf("%q: %w\n%s", m.name, err, out)
		}
		if !failed {
			missed++
			fmt.Printf("MISSED  %s\n", m.name)
			continue
		}
		fmt.Printf("caught  %-48s %s\n", m.name, firstFailure.FindString(out))
	}
	return missed, nil
}

// simulate builds raftsim with some files replaced and runs it.
func simulate(dir string, replace map[string]string, count int) (out string, failed bool, err error) {
	overlay, err := json.Marshal(map[string]any{"Replace": replace})
	if err != nil {
		return "", false, err
	}
	config := filepath.Join(dir, "overlay.json")
	if err := os.WriteFile(config, overlay, 0o644); err != nil {
		return "", false, err
	}
	binary := filepath.Join(dir, "raftsim")
	if runtime.GOOS == "windows" {
		binary += ".exe"
	}
	if b, err := exec.Command("go", "build", "-overlay", config, "-o", binary, "./cmd/raftsim").CombinedOutput(); err != nil {
		return string(b), false, fmt.Errorf("build: %w", err)
	}
	b, err := exec.Command(binary, "-first", "-count", fmt.Sprint(count)).Output()
	if exit, ok := err.(*exec.ExitError); ok && exit.ExitCode() == 1 {
		return string(b), true, nil
	}
	return string(b), false, err
}
