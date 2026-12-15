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
	"github.com/pingcap-incubator/tinykv/log"
	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// RaftLog manage the log entries, its struct look like:
//
//	snapshot/first.....applied....committed....stabled.....last
//	--------|------------------------------------------------|
//	                          log entries
//
// for simplify the RaftLog implement should manage all log entries
// that not truncated
type RaftLog struct {
	// storage contains all stable entries since the last snapshot.
	storage Storage

	// committed is the highest log position that is known to be in
	// stable storage on a quorum of nodes.
	committed uint64

	// applied is the highest log position that the application has
	// been instructed to apply to its state machine.
	// Invariant: applied <= committed
	applied uint64

	// log entries with index <= stabled are persisted to storage.
	// It is used to record the logs that are not persisted by storage yet.
	// Everytime handling `Ready`, the unstabled logs will be included.
	stabled uint64

	// all entries that have not yet compact.
	// entries[0] is a dummy entry at firstIndex-1.
	entries []pb.Entry

	// the incoming unstable snapshot, if any.
	// (Used in 2C)
	pendingSnapshot *pb.Snapshot
}

// newLog returns log using the given storage. It recovers the log
// to the state that it just commits and applies the latest snapshot.
func newLog(storage Storage) *RaftLog {
	firstIndex, err := storage.FirstIndex()
	if err != nil {
		log.Panicf("raft: get first index from storage failed: %v", err)
	}
	lastIndex, err := storage.LastIndex()
	if err != nil {
		log.Panicf("raft: get last index from storage failed: %v", err)
	}

	var ents []pb.Entry
	if firstIndex <= lastIndex {
		if ents, err = storage.Entries(firstIndex, lastIndex+1); err != nil {
			log.Panicf("raft: get entries [%d, %d) from storage failed: %v", firstIndex, lastIndex+1, err)
		}
	}

	firstTerm, err := storage.Term(firstIndex - 1)
	if err != nil {
		log.Panicf("raft: get term of index %d from storage failed: %v", firstIndex-1, err)
	}

	l := &RaftLog{
		storage:   storage,
		committed: firstIndex - 1,
		applied:   firstIndex - 1,
		stabled:   lastIndex,
		entries:   make([]pb.Entry, 0, len(ents)+1),
	}
	l.entries = append(l.entries, pb.Entry{Index: firstIndex - 1, Term: firstTerm})
	l.entries = append(l.entries, ents...)
	return l
}

// We need to compact the log entries in some point of time like
// storage compact stabled log entries prevent the log entries
// grow unlimitedly in memory
//
// NOTE: use for update the entries in memory.RaftLog don't
// know the progress of compact
func (l *RaftLog) maybeCompact() {
	firstIndex, err := l.storage.FirstIndex()
	if err != nil {
		log.Panicf("raft: get first index from storage failed: %v", err)
	}
	offset := l.entries[0].Index
	if firstIndex <= offset+1 || firstIndex-1 > l.LastIndex() {
		return
	}
	l.entries = append([]pb.Entry(nil), l.entries[firstIndex-1-offset:]...)
}

// appends the given entries, truncating any conflicting suffix.
func (l *RaftLog) append(ents ...pb.Entry) uint64 {
	if len(ents) == 0 {
		return l.LastIndex()
	}
	first := ents[0].Index
	offset := l.entries[0].Index
	// committed logs not changeable
	if first <= l.committed {
		log.Panicf("raft: append entry %d conflicts with committed entry %d", first, l.committed)
	}
	if first > l.LastIndex()+1 {
		log.Panicf("raft: missing entries, last index is %d but append at %d", l.LastIndex(), first)
	}
	// NOTE: truncate conflicting suffix entries
	// scenario: follower's entries conflict with leader's
	if first <= l.LastIndex() {
		l.entries = l.entries[:first-offset]
		if l.stabled >= first {
			l.stabled = first - 1
		}
	}
	l.entries = append(l.entries, ents...)
	return l.LastIndex()
}

// check whether the log up to date
// use for election to check the newest log
func (l *RaftLog) isUpToDate(index, term uint64) bool {
	lastIndex := l.LastIndex()
	lastTerm, err := l.Term(lastIndex)
	if err != nil {
		lastTerm = 0
	}
	if term != lastTerm {
		return term > lastTerm
	}
	return index >= lastIndex
}

// allEntries return all the entries not compacted.
// note, exclude any dummy entries from the return value.
// note, this is one of the test stub functions you need to implement.
func (l *RaftLog) allEntries() []pb.Entry {
	// entries[0] is sentinel
	return l.entries[1:]
}

// unstableEntries return all the unstable entries
func (l *RaftLog) unstableEntries() []pb.Entry {
	offset := l.entries[0].Index
	first := l.stabled + 1
	if first < offset+1 {
		first = offset + 1
	}
	last := l.LastIndex() + 1
	if first >= last {
		return make([]pb.Entry, 0)
	}
	return l.entries[first-offset : last-offset]
}

// nextEnts returns all the committed but not applied entries
func (l *RaftLog) nextEnts() (ents []pb.Entry) {
	offset := l.entries[0].Index
	first := l.applied + 1
	if first < offset+1 {
		first = offset + 1
	}
	last := l.committed + 1
	if first >= last {
		return make([]pb.Entry, 0)
	}
	return l.entries[first-offset : last-offset]
}

// LastIndex return the last index of the log entries
func (l *RaftLog) LastIndex() uint64 {
	return l.entries[0].Index + uint64(len(l.entries)) - 1
}

// Term return the term of the entry in the given index
func (l *RaftLog) Term(i uint64) (uint64, error) {
	offset := l.entries[0].Index
	if i < offset {
		return 0, ErrCompacted
	}
	if i > l.LastIndex() {
		return 0, ErrUnavailable
	}
	return l.entries[i-offset].Term, nil
}
