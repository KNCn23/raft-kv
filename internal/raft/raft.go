// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm") as a plain state
// machine: no clock, no network, no disk, no goroutines.
//
// The caller feeds it events (Tick, Step, Propose, Read) and then calls Ready
// to learn what has to happen in the outside world. The same events in the
// same order always give the same result, which is what makes the simulation
// in internal/sim repeatable.
package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

var (
	// ErrNotLeader means that another node has to handle the request.
	ErrNotLeader = errors.New("not the leader")
	// ErrNotReady means that this leader has not committed anything in its
	// own term yet, so it cannot know which entries are committed.
	ErrNotReady = errors.New("leader is not ready yet")
)

// Entry is one slot of the replicated log. A new leader appends an entry
// without data to commit everything before it.
type Entry struct {
	Index, Term uint64
	Data        []byte
}

// State is what a node has to remember across restarts besides its log.
type State struct {
	Term uint64
	Vote uint64 // the node voted for in Term, 0 for none
}

type MessageType uint8

const (
	VoteRequest MessageType = iota + 1
	VoteResponse
	AppendRequest
	AppendResponse
)

func (t MessageType) String() string {
	switch t {
	case VoteRequest:
		return "vote?"
	case VoteResponse:
		return "vote!"
	case AppendRequest:
		return "append?"
	case AppendResponse:
		return "append!"
	}
	return "invalid"
}

// Message is every RPC of the protocol, in both directions.
type Message struct {
	Type     MessageType
	From, To uint64
	Term     uint64

	// VoteRequest: the candidate's last entry.
	// AppendRequest: the entry right before Entries.
	// AppendResponse: Index is the last entry known to match or, with
	// Reject, the Index of the request that did not match.
	Index, LogTerm uint64

	Entries []Entry // AppendRequest
	Commit  uint64  // AppendRequest: the leader's commit index
	Reject  bool    // responses
	Hint    uint64  // rejected AppendResponse: where to try next
	Seq     uint64  // AppendRequest, echoed in the response: read round
}

type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string { return [...]string{"follower", "candidate", "leader"}[r] }

type Config struct {
	ID    uint64
	Peers []uint64 // every member of the cluster, including ID

	// A follower that hears nothing for ElectionTicks to 2*ElectionTicks-1
	// ticks starts an election. Heartbeats must be much more frequent.
	ElectionTicks  int
	HeartbeatTicks int

	// Limits for one AppendRequest. A single entry larger than MaxBytes is
	// still sent, on its own.
	MaxEntries int
	MaxBytes   int

	Rand *rand.Rand
}

type progress struct {
	match  uint64 // highest entry known to be stored on the peer
	next   uint64 // next entry to send
	seq    uint64 // latest read round the peer has answered
	heard  bool   // since the last check for a majority
	busy   bool   // entries are on their way; the next ones wait for an answer
	waited int    // ticks since they were sent
}

type pendingRead struct{ id, seq uint64 }

// Node is one member of the cluster. It is not safe for concurrent use.
type Node struct {
	cfg    Config
	state  State
	role   Role
	leader uint64

	log       []Entry // log[i] has index i; log[0] is a placeholder
	commit    uint64
	delivered uint64 // committed entries already returned by Ready

	savedState State
	savedIndex uint64 // log entries up to here were returned by Ready

	elapsed, timeout int
	sinceCheck       int // leader: ticks since the last check for a majority

	votes     map[uint64]bool
	progress  map[uint64]*progress
	readSeq   uint64
	reads     []pendingRead
	heartbeat bool // the next Ready sends a heartbeat to every peer

	messages  []Message
	readsDone []uint64
}

// New restarts a node from what it had saved, or starts it for the first time
// if state and entries are empty.
func New(cfg Config, state State, entries []Entry) *Node {
	if !slices.Contains(cfg.Peers, cfg.ID) || cfg.ID == 0 {
		panic("raft: the node must be one of its peers")
	}
	n := &Node{cfg: cfg, state: state, savedState: state, log: make([]Entry, 1, len(entries)+1)}
	for i, e := range entries {
		if e.Index != uint64(i+1) {
			panic("raft: gap in the saved log")
		}
	}
	n.log = append(n.log, entries...)
	n.savedIndex = n.lastIndex()
	n.resetTimer()
	return n
}

func (n *Node) ID() uint64     { return n.cfg.ID }
func (n *Node) Term() uint64   { return n.state.Term }
func (n *Node) Role() Role     { return n.role }
func (n *Node) Commit() uint64 { return n.commit }

// Leader returns the leader of the current term, or 0 if it is not known.
func (n *Node) Leader() uint64 { return n.leader }

// Timer returns for how many ticks the node has heard from no leader, and at
// how many it starts an election. It means nothing for a leader.
func (n *Node) Timer() (elapsed, timeout int) { return n.elapsed, n.timeout }

// Log returns the entries from index 1 on. The caller must not change them.
func (n *Node) Log() []Entry { return n.log[1:] }

func (n *Node) lastIndex() uint64 { return uint64(len(n.log) - 1) }
func (n *Node) lastTerm() uint64  { return n.log[len(n.log)-1].Term }
func (n *Node) quorum() int       { return len(n.cfg.Peers)/2 + 1 }

func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
}

func (n *Node) send(m Message) {
	m.From, m.Term = n.cfg.ID, n.state.Term
	n.messages = append(n.messages, m)
}

// Tick tells the node that one unit of time has passed.
func (n *Node) Tick() {
	n.elapsed++
	if n.role != Leader {
		if n.elapsed >= n.timeout {
			n.campaign()
		}
		return
	}
	if n.elapsed >= n.cfg.HeartbeatTicks {
		n.elapsed = 0
		n.heartbeat = true
	}
	for _, p := range n.progress {
		p.waited++
		if p.waited >= 2*n.cfg.HeartbeatTicks {
			p.busy = false // no answer: send the entries again
		}
	}
	if n.sinceCheck++; n.sinceCheck >= n.cfg.ElectionTicks {
		n.sinceCheck = 0
		n.checkMajority()
	}
}

// checkMajority makes a leader step down that a majority has not answered for
// a while. It could not commit anything, but its heartbeats might still arrive
// and keep the others from electing a leader that can.
func (n *Node) checkMajority() {
	heard := 1
	for _, p := range n.progress {
		if p.heard {
			heard++
		}
		p.heard = false
	}
	if heard < n.quorum() {
		n.becomeFollower(n.state.Term)
		n.leader = 0
	}
}

func (n *Node) campaign() {
	n.role = Candidate
	n.leader = 0
	n.state = State{Term: n.state.Term + 1, Vote: n.cfg.ID}
	n.votes = map[uint64]bool{n.cfg.ID: true}
	n.resetTimer()
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.send(Message{Type: VoteRequest, To: p, Index: n.lastIndex(), LogTerm: n.lastTerm()})
		}
	}
	n.countVotes()
}

func (n *Node) countVotes() {
	if len(n.votes) >= n.quorum() {
		n.becomeLeader()
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.cfg.ID
	n.elapsed, n.sinceCheck = 0, 0
	n.readSeq = 0
	n.progress = make(map[uint64]*progress)
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.progress[p] = &progress{next: n.lastIndex() + 1}
		}
	}
	n.append(nil)
}

func (n *Node) becomeFollower(term uint64) {
	if n.role != Follower {
		n.resetTimer()
	}
	if term > n.state.Term {
		n.state = State{Term: term}
		n.leader = 0
	}
	n.role = Follower
	n.votes, n.progress, n.reads, n.heartbeat = nil, nil, nil, false
}

// Propose appends data to the log of the leader. The entry is committed once
// Ready returns it, which may never happen if this node loses its leadership.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	n.append(data)
	return n.lastIndex(), n.state.Term, nil
}

func (n *Node) append(data []byte) {
	n.log = append(n.log, Entry{Index: n.lastIndex() + 1, Term: n.state.Term, Data: data})
	n.advanceCommit()
}

// Read asks for permission to serve a read from the local state machine. The
// read may be served when Ready returns its id, after applying the entries
// that come with it. That takes one round of heartbeats and no disk write: a
// majority confirms that no newer leader could have committed anything.
func (n *Node) Read(id uint64) error {
	if n.role != Leader {
		return ErrNotLeader
	}
	if n.log[n.commit].Term != n.state.Term {
		return ErrNotReady
	}
	n.readSeq++
	n.reads = append(n.reads, pendingRead{id, n.readSeq})
	n.heartbeat = true
	n.confirmReads()
	return nil
}

func (n *Node) confirmReads() {
	seq := n.agreed(n.readSeq, func(p *progress) uint64 { return p.seq })
	for len(n.reads) > 0 && n.reads[0].seq <= seq {
		n.readsDone = append(n.readsDone, n.reads[0].id)
		n.reads = n.reads[1:]
	}
}

// agreed returns the highest value that a majority has reached.
func (n *Node) agreed(own uint64, of func(*progress) uint64) uint64 {
	values := []uint64{own}
	for _, p := range n.progress {
		values = append(values, of(p))
	}
	slices.Sort(values)
	return values[len(values)-n.quorum()]
}

func (n *Node) advanceCommit() {
	index := n.agreed(n.lastIndex(), func(p *progress) uint64 { return p.match })
	// An entry of an earlier term is not safe even on a majority (figure 8 of
	// the paper). It is committed together with the first one of this term.
	if index > n.commit && n.log[index].Term == n.state.Term {
		n.commit = index
	}
}

// Step handles a message from another node. Messages may be lost, repeated,
// delayed or reordered.
func (n *Node) Step(m Message) {
	if m.To != n.cfg.ID || m.From == n.cfg.ID || !slices.Contains(n.cfg.Peers, m.From) {
		return
	}
	if m.Term > n.state.Term {
		n.becomeFollower(m.Term)
	}
	if m.Term < n.state.Term {
		// Our higher term makes the sender of an outdated request step down.
		switch m.Type {
		case VoteRequest:
			n.send(Message{Type: VoteResponse, To: m.From, Reject: true})
		case AppendRequest:
			n.send(Message{Type: AppendResponse, To: m.From, Index: m.Index, Reject: true})
		}
		return
	}
	switch m.Type {
	case VoteRequest:
		n.handleVoteRequest(m)
	case VoteResponse:
		if n.role == Candidate && !m.Reject {
			n.votes[m.From] = true
			n.countVotes()
		}
	case AppendRequest:
		n.handleAppendRequest(m)
	case AppendResponse:
		if n.role == Leader {
			n.handleAppendResponse(m)
		}
	}
}

func (n *Node) handleVoteRequest(m Message) {
	free := n.state.Vote == 0 || n.state.Vote == m.From
	upToDate := m.LogTerm > n.lastTerm() || m.LogTerm == n.lastTerm() && m.Index >= n.lastIndex()
	granted := free && upToDate
	if granted {
		n.state.Vote = m.From
		n.resetTimer()
	}
	n.send(Message{Type: VoteResponse, To: m.From, Reject: !granted})
}

func (n *Node) handleAppendRequest(m Message) {
	if n.role == Leader {
		return // impossible: a term has one leader
	}
	for i, e := range m.Entries {
		if e.Index != m.Index+uint64(i)+1 {
			return
		}
	}
	n.becomeFollower(m.Term)
	n.leader = m.From
	n.resetTimer()

	reply := Message{Type: AppendResponse, To: m.From, Index: m.Index, Seq: m.Seq}
	if m.Index > n.lastIndex() {
		reply.Reject, reply.Hint = true, n.lastIndex()+1
		n.send(reply)
		return
	}
	if term := n.log[m.Index].Term; term != m.LogTerm {
		// Skip the whole conflicting term instead of one entry per round trip.
		hint := m.Index
		for hint > 1 && n.log[hint-1].Term == term {
			hint--
		}
		reply.Reject, reply.Hint = true, hint
		n.send(reply)
		return
	}
	for i, e := range m.Entries {
		if e.Index <= n.lastIndex() {
			// A delayed request may repeat entries we already have. Only a
			// real conflict removes the rest of the log.
			if n.log[e.Index].Term == e.Term {
				continue
			}
			if e.Index <= n.commit {
				panic(fmt.Sprintf("raft: node %d would overwrite committed entry %d", n.cfg.ID, e.Index))
			}
			n.log = n.log[:e.Index]
			n.savedIndex = min(n.savedIndex, e.Index-1)
		}
		n.log = append(n.log, m.Entries[i:]...)
		break
	}
	// Entries after the ones in this request are not known to match.
	reply.Index = m.Index + uint64(len(m.Entries))
	n.commit = max(n.commit, min(m.Commit, reply.Index))
	n.send(reply)
}

func (n *Node) handleAppendResponse(m Message) {
	p := n.progress[m.From]
	p.heard = true
	p.seq = max(p.seq, m.Seq)
	n.confirmReads()
	switch {
	case m.Reject:
		if m.Index <= p.match || m.Index != p.next-1 {
			return // the answer to an older request, already dealt with
		}
		p.next = max(p.match+1, min(m.Hint, m.Index))
		p.busy = false
	case m.Index > p.match && m.Index <= n.lastIndex():
		p.match = m.Index
		p.next = p.match + 1
		p.busy = false
		n.advanceCommit()
	}
}

// sendHeartbeat sends a request without entries that the peer cannot reject.
func (n *Node) sendHeartbeat(to uint64) {
	match := n.progress[to].match
	n.send(Message{
		Type: AppendRequest, To: to,
		Index: match, LogTerm: n.log[match].Term,
		Commit: n.commit, Seq: n.readSeq,
	})
}

// sendEntries sends the entries from next on. There is only one such request
// per peer on its way at a time, so a slow peer is not buried in data.
func (n *Node) sendEntries(to uint64) {
	p := n.progress[to]
	prev := p.next - 1
	end, size := p.next, 0
	for end <= n.lastIndex() && int(end-p.next) < n.cfg.MaxEntries {
		size += len(n.log[end].Data)
		if size > n.cfg.MaxBytes && end > p.next {
			break
		}
		end++
	}
	n.send(Message{
		Type: AppendRequest, To: to,
		Index: prev, LogTerm: n.log[prev].Term,
		Entries: slices.Clone(n.log[p.next:end]),
		Commit:  n.commit, Seq: n.readSeq,
	})
	p.busy, p.waited = true, 0
}

// Ready is the work that the caller has to do, in the order of the fields.
type Ready struct {
	// Save says that State and Entries must be on disk before anything else
	// here is used. Entries replace whatever was saved from their first
	// index on. After a failed save the node must not be used again.
	Save    bool
	State   State
	Entries []Entry

	Committed []Entry  // to apply to the state machine
	Reads     []uint64 // reads that can be served now
	Messages  []Message
}

// Ready returns the outcome of all events since the last call.
func (n *Node) Ready() Ready {
	if n.role == Leader {
		for _, id := range n.cfg.Peers {
			if id == n.cfg.ID {
				continue
			}
			if n.heartbeat {
				n.sendHeartbeat(id)
			}
			if p := n.progress[id]; !p.busy && p.next <= n.lastIndex() {
				n.sendEntries(id)
			}
		}
		n.heartbeat = false
	}
	r := Ready{
		State:     n.state,
		Entries:   slices.Clone(n.log[n.savedIndex+1:]),
		Committed: slices.Clone(n.log[n.delivered+1 : n.commit+1]),
		Reads:     n.readsDone,
		Messages:  n.messages,
	}
	r.Save = n.state != n.savedState || len(r.Entries) > 0
	n.savedState, n.savedIndex, n.delivered = n.state, n.lastIndex(), n.commit
	n.readsDone, n.messages = nil, nil
	return r
}
