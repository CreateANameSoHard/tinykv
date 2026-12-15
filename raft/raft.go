// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import (
	"errors"
	"math/rand"
	"sort"

	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// None is a placeholder node ID used when there is no leader.
const None uint64 = 0

// StateType represents the role of a node in a cluster.
type StateType uint64

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
)

var stmap = [...]string{
	"StateFollower",
	"StateCandidate",
	"StateLeader",
}

func (st StateType) String() string {
	return stmap[uint64(st)]
}

// ErrProposalDropped is returned when the proposal is ignored by some cases,
// so that the proposer can be notified and fail fast.
var ErrProposalDropped = errors.New("raft proposal dropped")

// Config contains the parameters to start a raft.
type Config struct {
	// ID is the identity of the local raft. ID cannot be 0.
	ID uint64

	// peers contains the IDs of all nodes (including self) in the raft cluster. It
	// should only be set when starting a new raft cluster. Restarting raft from
	// previous configuration will panic if peers is set. peer is private and only
	// used for testing right now.
	peers []uint64

	// ElectionTick is the number of Node.Tick invocations that must pass between
	// elections. That is, if a follower does not receive any message from the
	// leader of current term before ElectionTick has elapsed, it will become
	// candidate and start an election. ElectionTick must be greater than
	// HeartbeatTick. We suggest ElectionTick = 10 * HeartbeatTick to avoid
	// unnecessary leader switching.
	ElectionTick int
	// HeartbeatTick is the number of Node.Tick invocations that must pass between
	// heartbeats. That is, a leader sends heartbeat messages to maintain its
	// leadership every HeartbeatTick ticks.
	HeartbeatTick int

	// Storage is the storage for raft. raft generates entries and states to be
	// stored in storage. raft reads the persisted entries and states out of
	// Storage when it needs. raft reads out the previous state and configuration
	// out of storage when restarting.
	Storage Storage
	// Applied is the last applied index. It should only be set when restarting
	// raft. raft will not return entries to the application smaller or equal to
	// Applied. If Applied is unset when restarting, raft might return previous
	// applied entries. This is a very application dependent configuration.
	Applied uint64
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("cannot use none as id")
	}

	if c.HeartbeatTick <= 0 {
		return errors.New("heartbeat tick must be greater than 0")
	}

	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("election tick must be greater than heartbeat tick")
	}

	if c.Storage == nil {
		return errors.New("storage cannot be nil")
	}

	return nil
}

// Progress represents a follower’s progress in the view of the leader. Leader maintains
// progresses of all followers, and sends entries to the follower based on its progress.
type Progress struct {
	Match, Next uint64
}

// NOTE: Raft decouple the communication and storage.in other word, Raft only manage the
// logic of Raft self
type Raft struct {
	id uint64

	Term uint64
	Vote uint64

	// the log
	RaftLog *RaftLog

	// log replication progress of each peers
	Prs map[uint64]*Progress

	// this peer's role
	State StateType

	// votes records
	votes map[uint64]bool

	// msgs need to send
	msgs []pb.Message

	// the leader id
	Lead uint64

	// heartbeat interval, should send
	heartbeatTimeout int
	// baseline of election interval
	electionTimeout int
	// number of ticks since it reached last heartbeatTimeout.
	// only leader keeps heartbeatElapsed.
	heartbeatElapsed int
	// Ticks since it reached last electionTimeout when it is leader or candidate.
	// Number of ticks since it reached last electionTimeout or received a
	// valid message from current leader when it is a follower.
	electionElapsed int

	// randomizedElectionTimeout is a random number between
	// [electionTimeout, 2*electionTimeout).
	// reset this when turn to leader
	randomizedElectionTimeout int

	// leadTransferee is id of the leader transfer target when its value is not zero.
	// Follow the procedure defined in section 3.10 of Raft phd thesis.
	// (https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)
	// (Used in 3A leader transfer)
	leadTransferee uint64

	// Only one conf change may be pending (in the log, but not yet
	// applied) at a time. This is enforced via PendingConfIndex, which
	// is set to a value >= the log index of the latest pending
	// configuration change (if any). Config changes are only allowed to
	// be proposed if the leader's applied index is greater than this
	// value.
	// (Used in 3A conf change)
	PendingConfIndex uint64
}

// newRaft return a raft peer with the given config
func newRaft(c *Config) *Raft {
	if err := c.validate(); err != nil {
		panic(err.Error())
	}
	// NOTE: must init the storage!
	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		panic(err.Error())
	}

	r := &Raft{
		id:               c.ID,
		Term:             hs.Term,
		Vote:             hs.Vote,
		RaftLog:          newLog(c.Storage),
		Prs:              make(map[uint64]*Progress),
		votes:            make(map[uint64]bool),
		heartbeatTimeout: c.HeartbeatTick,
		electionTimeout:  c.ElectionTick,
	}
	if len(c.peers) > 0 {
		for _, id := range c.peers {
			r.Prs[id] = &Progress{}
		}
	} else {
		// NOTE: bootstrap from config. in other word, peers
		// had been stored in config
		for _, id := range cs.Nodes {
			r.Prs[id] = &Progress{}
		}
	}
	// NOTE: the storage may saved the old raft status
	if hs.Commit > r.RaftLog.committed {
		r.RaftLog.committed = hs.Commit
	}
	if c.Applied > 0 {
		r.RaftLog.applied = c.Applied
	}
	// default StateType is follower
	r.becomeFollower(r.Term, None)
	return r
}

// reset the raft status. call this when Raft StateType changed
func (r *Raft) reset(term uint64) {
	if r.Term != term {
		r.Term = term
		r.Vote = None
	}
	r.Lead = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.resetRandomizedElectionTimeout()
	// for leader
	for id := range r.Prs {
		r.Prs[id] = &Progress{Next: r.RaftLog.LastIndex() + 1}
	}
}

func (r *Raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + rand.Intn(r.electionTimeout)
}

func (r *Raft) quorum() int {
	return len(r.Prs)/2 + 1
}

func (r *Raft) send(m pb.Message) {
	m.From = r.id
	r.msgs = append(r.msgs, m)
}

// sendAppend sends a AppendEntries RPC to the given peer.
func (r *Raft) sendAppend(to uint64) bool {
	pr := r.Prs[to]
	if pr == nil {
		return false
	}
	// construct preLogIndex and preLogTerm
	prevIndex := pr.Next - 1
	prevTerm, err := r.RaftLog.Term(prevIndex)
	if err != nil {
		return false
	}

	m := pb.Message{
		MsgType: pb.MessageType_MsgAppend,
		To:      to,
		Term:    r.Term,
		Index:   prevIndex,
		LogTerm: prevTerm,
		Commit:  r.RaftLog.committed,
	}
	if pr.Next <= r.RaftLog.LastIndex() {
		offset := r.RaftLog.entries[0].Index
		// all valid log entries should send
		ents := r.RaftLog.entries[pr.Next-offset:]
		m.Entries = make([]*pb.Entry, len(ents))
		for i := range ents {
			// copy the entry
			// ents is the view of entries, so copy the entry safer than ref
			ent := ents[i]
			m.Entries[i] = &ent
		}
	}
	r.send(m)
	return true
}

// sendHeartbeat sends a heartbeat RPC to the given peer.
func (r *Raft) sendHeartbeat(to uint64) {
	pr := r.Prs[to]
	if pr == nil {
		return
	}
	r.send(pb.Message{
		MsgType: pb.MessageType_MsgHeartbeat,
		To:      to,
		Term:    r.Term,
		Commit:  min(pr.Match, r.RaftLog.committed),
	})
}

func (r *Raft) bcastAppend() {
	for id := range r.Prs {
		if id != r.id {
			r.sendAppend(id)
		}
	}
}

func (r *Raft) bcastHeartbeat() {
	for id := range r.Prs {
		if id != r.id {
			r.sendHeartbeat(id)
		}
	}
}

// tick advances the internal logical clock by a single tick.
func (r *Raft) tick() {
	switch r.State {
	case StateFollower, StateCandidate:
		r.tickElection()
	case StateLeader:
		r.tickHeartbeat()
	}
}

func (r *Raft) tickElection() {
	r.electionElapsed++
	// check whether exist in this cluster
	if r.promotable() && r.electionElapsed >= r.randomizedElectionTimeout {
		r.electionElapsed = 0
		r.Step(pb.Message{MsgType: pb.MessageType_MsgHup})
	}
}

func (r *Raft) tickHeartbeat() {
	r.heartbeatElapsed++
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		r.Step(pb.Message{MsgType: pb.MessageType_MsgBeat})
	}
}

// check whether exist in cluster: Config change maybe exclude the node
func (r *Raft) promotable() bool {
	_, ok := r.Prs[r.id]
	return ok
}

// start election
func (r *Raft) elect() {
	r.becomeCandidate()
	if r.quorum() == 1 {
		r.becomeLeader()
		return
	}

	lastIndex := r.RaftLog.LastIndex()
	lastTerm, _ := r.RaftLog.Term(lastIndex)
	for id := range r.Prs {
		if id == r.id {
			continue
		}
		r.send(pb.Message{
			MsgType: pb.MessageType_MsgRequestVote,
			To:      id,
			Term:    r.Term,
			Index:   lastIndex,
			LogTerm: lastTerm,
		})
	}
}

// becomeFollower transform this peer's state to Follower
func (r *Raft) becomeFollower(term uint64, lead uint64) {
	r.reset(term)
	r.State = StateFollower
	r.Lead = lead
}

// becomeCandidate transform this peer's state to candidate
// standard election:
// 1. change StateType to Candidate
// 2. increate currentTerm(should persist)
// 3. vote for self(should persist)
func (r *Raft) becomeCandidate() {
	if r.State == StateLeader {
		panic("raft: cannot become candidate from leader")
	}
	r.State = StateCandidate
	r.reset(r.Term + 1)
	r.Vote = r.id                   // voteFor.which should persist
	r.votes = make(map[uint64]bool) // count the number that voted
	r.votes[r.id] = true
}

// becomeLeader transform this peer's state to leader
func (r *Raft) becomeLeader() {
	if r.State == StateFollower {
		panic("raft: cannot become leader from follower")
	}
	r.reset(r.Term)
	r.State = StateLeader
	r.Lead = r.id
	r.appendEntry(&pb.Entry{}) // append a command no-op to commit then entries before
	r.maybeCommit()
	r.bcastAppend()
}

// append entries to log
func (r *Raft) appendEntry(ents ...*pb.Entry) {
	last := r.RaftLog.LastIndex()
	for _, e := range ents {
		last++
		r.RaftLog.append(pb.Entry{
			EntryType: e.EntryType,
			Term:      r.Term,
			Index:     last,
			Data:      e.Data,
		})
	}
	if pr := r.Prs[r.id]; pr != nil {
		pr.Match = r.RaftLog.LastIndex()
		pr.Next = pr.Match + 1
	}
}

// check and update commit index
func (r *Raft) maybeCommit() bool {
	matches := make([]uint64, 0, len(r.Prs))
	for _, pr := range r.Prs {
		matches = append(matches, pr.Match)
	}
	if len(matches) == 0 {
		return false
	}
	sort.Sort(sort.Reverse(uint64Slice(matches)))
	n := matches[r.quorum()-1]
	if n > r.RaftLog.committed && mustTerm(r.RaftLog.Term(n)) == r.Term {
		r.RaftLog.committed = n
		return true
	}
	return false
}

// Step the entrance of handle message, see `MessageType`
// on `eraftpb.proto` for what msgs should be handled
func (r *Raft) Step(m pb.Message) error {
	switch {
	// messages not contain Term, such as local events
	case m.Term == 0:
	// a greater Term, be follower
	case m.Term > r.Term:
		switch m.MsgType {
		case pb.MessageType_MsgAppend, pb.MessageType_MsgHeartbeat, pb.MessageType_MsgSnapshot:
			r.becomeFollower(m.Term, m.From)
		// other msg, such as RequestVote
		default:
			r.becomeFollower(m.Term, None)
		}
	// a lesser Term, reject all message
	case m.Term < r.Term:
		switch m.MsgType {
		case pb.MessageType_MsgAppend, pb.MessageType_MsgHeartbeat:
			r.send(pb.Message{
				MsgType: pb.MessageType_MsgAppendResponse,
				To:      m.From,
				Term:    r.Term,
				Reject:  true,
			})
		case pb.MessageType_MsgRequestVote:
			r.send(pb.Message{
				MsgType: pb.MessageType_MsgRequestVoteResponse,
				To:      m.From,
				Term:    r.Term,
				Reject:  true,
			})
		}
		return nil
	}
	// state change
	switch r.State {
	case StateFollower:
		r.stepFollower(m)
	case StateCandidate:
		r.stepCandidate(m)
	case StateLeader:
		r.stepLeader(m)
	}
	return nil
}

func (r *Raft) stepFollower(m pb.Message) {
	switch m.MsgType {
	// election ticker timeout
	case pb.MessageType_MsgHup:
		r.elect()
	// upper Application's Propose, redirect to leader
	case pb.MessageType_MsgPropose:
		if r.Lead == None {
			return
		}
		m.To = r.Lead
		r.send(m)
	case pb.MessageType_MsgAppend:
		r.electionElapsed = 0
		r.Lead = m.From
		r.handleAppendEntries(m)
	case pb.MessageType_MsgHeartbeat:
		r.electionElapsed = 0
		r.Lead = m.From
		r.handleHeartbeat(m)
	case pb.MessageType_MsgRequestVote:
		r.handleRequestVote(m)
	}
}

func (r *Raft) stepCandidate(m pb.Message) {
	switch m.MsgType {
	// election ticker timeout
	case pb.MessageType_MsgHup:
		r.elect()
	case pb.MessageType_MsgAppend:
		r.becomeFollower(m.Term, m.From)
		r.handleAppendEntries(m)
	case pb.MessageType_MsgHeartbeat:
		r.becomeFollower(m.Term, m.From)
		r.handleHeartbeat(m)
	// another Candidate's RequestVote
	case pb.MessageType_MsgRequestVote:
		r.handleRequestVote(m)
	case pb.MessageType_MsgRequestVoteResponse:
		r.votes[m.From] = !m.Reject
		granted := 0
		for _, v := range r.votes {
			if v {
				granted++
			}
		}
		// NOTE: if not granted to be leader, switch to
		// be follower, and wait for next timeout
		if granted >= r.quorum() {
			r.becomeLeader()
		} else if len(r.votes)-granted >= r.quorum() {
			r.becomeFollower(r.Term, None)
		}
	}
}

func (r *Raft) stepLeader(m pb.Message) {
	switch m.MsgType {
	case pb.MessageType_MsgBeat:
		r.bcastHeartbeat()
	case pb.MessageType_MsgRequestVote:
		r.handleRequestVote(m)
	// upper Application's Propose, handle as normal appendEntries
	case pb.MessageType_MsgPropose:
		if len(m.Entries) == 0 {
			return
		}
		r.appendEntry(m.Entries...)
		r.maybeCommit()
		r.bcastAppend()
	case pb.MessageType_MsgAppendResponse:
		pr := r.Prs[m.From]
		if pr == nil {
			return
		}
		// NOTE: follower rejected, update matchIndex and nextIndex
		// new nextIndex is: matchIndex+1 <= new nextIndex <= old nextIndex - 1
		// if follower respond lesser index, use message's lesser index
		// after update the nextIndex, send AppendEntries to follower again
		if m.Reject {
			pr.Next = max(pr.Match+1, min(pr.Next-1, m.Index))
			r.sendAppend(m.From)
			return
		}
		// NOTE: update matchIndex.The if check ensures that
		// matchIndex updates are idempotent and monotonic.
		if m.Index > pr.Match {
			pr.Match = m.Index
		}
		pr.Next = pr.Match + 1
		// NOTE: attempt to commit the log that adapted by majority
		if r.maybeCommit() {
			// commit success.boardcast to cluster
			r.bcastAppend()
		} else if pr.Next <= r.RaftLog.LastIndex() {
			// commit failed because the follower is still behind the leader.
			// Continue sending AppendEntries messages.
			r.sendAppend(m.From)
		}
	case pb.MessageType_MsgHeartbeatResponse:
		if pr := r.Prs[m.From]; pr != nil && pr.Match < r.RaftLog.LastIndex() {
			r.sendAppend(m.From)
		}
	}
}

func (r *Raft) handleRequestVote(m pb.Message) {
	// NOTE: there are two cases should vote to Candidate
	// 1. logs more advance than self, and never vote before
	// 2. logs more advance than self, and voted to the node before
	if (r.Vote == None || r.Vote == m.From) && r.RaftLog.isUpToDate(m.Index, m.LogTerm) {
		r.electionElapsed = 0
		r.Vote = m.From
		r.send(pb.Message{
			MsgType: pb.MessageType_MsgRequestVoteResponse,
			To:      m.From,
			Term:    r.Term,
			Reject:  false,
		})
		return
	}
	r.send(pb.Message{
		MsgType: pb.MessageType_MsgRequestVoteResponse,
		To:      m.From,
		Term:    r.Term,
		Reject:  true,
	})
}

// handleAppendEntries handle AppendEntries RPC request
func (r *Raft) handleAppendEntries(m pb.Message) {
	// reject the AppendEntries attempt to overwrite committed logs
	// NOTE: don't set Reject: true! only reject the
	// leader when log prefix match fail!
	if m.Index < r.RaftLog.committed {
		r.send(pb.Message{
			MsgType: pb.MessageType_MsgAppendResponse,
			To:      m.From,
			Term:    r.Term,
			Index:   r.RaftLog.committed,
		})
		return
	}
	if lastNewIndex, ok := r.maybeAppend(m.Index, m.LogTerm, m.Commit, m.Entries); ok {
		r.send(pb.Message{
			MsgType: pb.MessageType_MsgAppendResponse,
			To:      m.From,
			Term:    r.Term,
			Index:   lastNewIndex,
		})
		return
	}
	r.send(pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      m.From,
		Term:    r.Term,
		Index:   m.Index,
		Reject:  true,
	})
}

// attempt to append entries to local log
func (r *Raft) maybeAppend(index, logTerm, committed uint64, ents []*pb.Entry) (uint64, bool) {
	// NOTE: check the match of entry's preLogTerm
	// preLogIndex had checked
	term, err := r.RaftLog.Term(index)
	if err != nil || term != logTerm {
		return 0, false
	}
	// NOTE: find the first entry that conflict with current log
	// conflict means term not equal or not exist this log
	lastNewIndex := index + uint64(len(ents))
	conflict := -1
	for i, e := range ents {
		idx := index + uint64(i) + 1
		if t, err := r.RaftLog.Term(idx); err == nil && t == e.Term {
			continue
		}
		conflict = i
		break
	}
	// construct the entries that will append to local logs
	if conflict >= 0 {
		toAppend := make([]pb.Entry, 0, len(ents)-conflict)
		for i := conflict; i < len(ents); i++ {
			toAppend = append(toAppend, pb.Entry{
				EntryType: ents[i].EntryType,
				Term:      ents[i].Term,
				// NOTE: index is PreLogIndex, should plus 1!!
				Index: index + uint64(i) + 1,
				Data:  ents[i].Data,
			})
		}
		r.RaftLog.append(toAppend...)
	}
	if committed > r.RaftLog.committed {
		r.RaftLog.committed = min(committed, lastNewIndex)
	}
	return lastNewIndex, true
}

// handleHeartbeat handle Heartbeat RPC request
func (r *Raft) handleHeartbeat(m pb.Message) {
	if m.Commit > r.RaftLog.committed {
		r.RaftLog.committed = min(m.Commit, r.RaftLog.LastIndex())
	}
	r.send(pb.Message{
		MsgType: pb.MessageType_MsgHeartbeatResponse,
		To:      m.From,
		Term:    r.Term,
	})
}

// handleSnapshot handle Snapshot RPC request
func (r *Raft) handleSnapshot(m pb.Message) {
	// Your Code Here (2C).
}

// addNode add a new node to raft group
func (r *Raft) addNode(id uint64) {
	// Your Code Here (3A).
}

// removeNode remove a node from raft group
func (r *Raft) removeNode(id uint64) {
	// Your Code Here (3A).
}
