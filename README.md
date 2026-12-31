# raft-kv

**[Try it in your browser](https://kncn23.github.io/raft-kv/)**: crash the leader, split the network, and watch the nodes agree
again.

A replicated key-value store that keeps working when nodes crash. The
[Raft](https://raft.github.io/raft.pdf) consensus algorithm is written from scratch in Go, with
the standard library as the only dependency, and tested in a simulation that loses messages, cuts
the network and pulls the plug.

```
$ go build ./cmd/raftkv
$ ./raftkv cluster
node 2: leading term 1
node 1: following node 2 in term 1
node 3: following node 2 in term 1
kill leader
node 2 has stopped (exit status 1)
node 3: leading term 2
node 1: following node 3 in term 2
```

`cluster` starts three processes on this machine. In another terminal, before and after the crash:

```
$ ./raftkv put color blue
$ ./raftkv get color
blue
$ ./raftkv status
node  address                role       term  entries  committed  keys
   1  127.0.0.1:7001         follower      2        4          4     1
   2  127.0.0.1:7002         down
   3  127.0.0.1:7003         leader        2        4          4     1
```

`start 2` in the first terminal brings the node back, and it catches up. Any HTTP client works too:

```
curl -L -X PUT --data-binary blue 'http://127.0.0.1:7001/kv?key=color'
curl -L 'http://127.0.0.1:7001/kv?key=color'
```

To use several machines, run `raftkv node -id N -nodes host1:7001,host2:7001,host3:7001` on each.

## How it works

```
client ──HTTP──▶ server ──▶ replica ──▶ raft      elections, log, commit index
                 clock,       │  └────▶ wal       term, vote and log on disk
                 network      └───────▶ kv        the map, one result per command
```

- **raft** is a plain state machine: events go in, and out comes what to save, send and apply. It
  has no clock, network, disk or goroutines, so the same events always give the same result.
- **replica** saves first, then applies, then sends. The server and the simulation drive this
  same code.
- **wal** is an append-only file with one checksummed, synced record per save. A damaged last
  record is taken for a write that a power failure cut short, and dropped. Damage with intact
  records after it stops the node, because forgetting entries it has acknowledged could lose
  confirmed writes.
- **Heartbeats** have a connection of their own, so a large value on a slow link does not make the
  leader look dead. A leader that does not hear from a majority steps down.
- **Reads** are linearizable without writing to the log: the leader first confirms with a majority
  that it still leads (the paper's section 8).
- **Retries** are safe. Clients number their writes, and a repeated write gets its first answer
  instead of being applied again.

## How it is tested

`internal/sim` runs a cluster of 3 or 5 nodes with its network, disks and clients in one goroutine
on a virtual clock. All chance comes from one seed. Messages are lost, repeated, delayed and
reordered; links are cut, also in one direction only; nodes crash alone or together, also in the
middle of a disk write. A crash either kills just the process or cuts the power, which can leave
any part of the unsynced data behind.

After every step of every node it checks the properties from the paper: one leader per term, one
vote per node and term, matching logs, every leader has all entries committed before its term, and
no committed entry ever changes. At the end, the faults stop, the cluster has to recover, and a
checker decides whether everything the clients saw is
[linearizable](https://en.wikipedia.org/wiki/Linearizability).

```
go test ./...                              # 2,000 simulated clusters, unit tests, real processes
go run ./cmd/raftsim -seed 1 -count 100000 # more clusters
go run ./cmd/raftsim -seed 7 -v            # replay one, with every message
```

**Do these tests notice bugs?** `go run ./cmd/mutants` plants 16 classic mistakes, one at a time,
and expects the simulation to fail for each:

```
caught  do not save the vote                             seed 17: one vote per term: node 3 voted for 3 and 4 in term 37
caught  commit entries of earlier terms by counting      seed 2297: leader completeness: node 3 leads term 35 without entry 16, committed in term 33
caught  read without asking a majority                   seed 882: linearizability: no order of the 53 operations on key "c" explains their results
...
all 16 mistakes were noticed, and the correct code passes
```

The simulation cannot find everything. Its nodes share one goroutine, so it says nothing about the
concurrency of the server. For that, `cmd/raftkv` has tests that kill real processes, slow down or
cut the links between them and check the answers for linearizability, and CI runs the tests with
the race detector.

## The demo page

The [demo](https://kncn23.github.io/raft-kv/) runs the `raft`, `replica`, `wal` and `kv` packages of the server, compiled to WebAssembly.
`internal/demo` gives them a slow clock and a network that can be watched. To run it locally:

```
GOOS=js GOARCH=wasm go build -trimpath -ldflags "-s -w" -o web/raft.wasm ./cmd/web
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" web/
python3 -m http.server --directory web
```

## What is missing

- **Snapshots.** The log grows forever, and a restarted node replays all of it.
- **Membership changes.** The list of nodes is fixed when the cluster starts.
- **Session expiry.** One small record per client ID stays in memory, and every `raftkv put` is a
  new client.
- **Pre-vote.** A node that returns from a partition forces an unnecessary election, and one that
  can send but not receive does so again and again. Writes pause each time.
- **Failing disks.** A node stops when a sync fails, but after a restart it trusts what it can read
  back.
- **Security.** There is no authentication or encryption. Use it on a trusted network only.
- **Benchmarks.** Performance has not been measured, and every write waits for a disk sync on a
  majority of nodes.

Data lives in memory and has to fit there. Keys are limited to 4 KiB and values to 1 MiB.

## License

MIT
