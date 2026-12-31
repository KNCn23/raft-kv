# raft-kv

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
- **wal** is an append-only file with one checksummed, synced record per save. A last record that
  was cut short by a power failure is dropped. Damage anywhere else stops the node, because
  forgetting entries it has acknowledged could lose confirmed writes.
- **Reads** are linearizable without writing to the log: the leader first confirms with a majority
  that it still leads (the paper's section 8).
- **Retries** are safe. Clients number their writes, and a repeated write gets its first answer
  instead of being applied again.

## How it is tested

`internal/sim` runs a cluster of 3 or 5 nodes with its network, disks and clients in one goroutine
on a virtual clock. All chance comes from one seed. Messages are lost, repeated, delayed and
reordered; links are cut, also in one direction only; nodes crash alone or together, also in the
middle of a disk write, which can leave any part of the unsynced data behind.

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

**Do these tests notice bugs?** `go run ./cmd/mutants` plants 14 classic mistakes, one at a time,
and expects the simulation to fail for each:

```
caught  do not save the vote                             seed 24: one vote per term: node 2 voted for 2 and 3 in term 8
caught  commit entries of earlier terms by counting      seed 636: leader completeness: node 3 leads term 14 without entry 19, committed in term 13
caught  read without asking a majority                   seed 19: linearizability: no order of the 25 operations on key "c" explains their results
...
all 14 mistakes were noticed, and the correct code passes
```

The simulation cannot find everything. Its nodes share one goroutine, so it says nothing about the
concurrency of the server. For that, `cmd/raftkv` has tests that kill real processes and check the
answers for linearizability, and CI runs all tests with the race detector.

## What is missing

- **Snapshots.** The log grows forever, and a restarted node replays all of it.
- **Membership changes.** The list of nodes is fixed when the cluster starts.
- **Session expiry.** One small record per client ID stays in memory, and every `raftkv put` is a
  new client.
- **Pre-vote.** A node that returns from a partition can force an unnecessary election.
- **Security.** There is no authentication or encryption. Use it on a trusted network only.
- **Benchmarks.** Performance has not been measured, and every write waits for a disk sync on a
  majority of nodes.

Data lives in memory and has to fit there. Keys are limited to 4 KiB and values to 1 MiB.

## License

MIT
