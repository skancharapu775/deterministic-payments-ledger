// Package raftstore persists etcd raft entries and hard state through
// groupcommit, so --fsync on/off/sim applies to every Raft acknowledgement.
package raftstore

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/groupcommit"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/confchange"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

const (
	kindEntry     = 1
	kindHardState = 2
)

// Store is a raft.Storage whose durable image is a groupcommit log.
type Store struct {
	mu  sync.Mutex
	mem *raft.MemoryStorage
	log *groupcommit.Log
}

// Open loads path if it exists and opens it for further durable appends.
func Open(path string, sync bool, maxDelay, simLatency time.Duration) (*Store, error) {
	mem := raft.NewMemoryStorage()
	if err := replay(path, mem); err != nil {
		return nil, err
	}
	log, err := groupcommit.Open(path, groupcommit.Options{Sync: sync, MaxDelay: maxDelay, SimLatency: simLatency})
	if err != nil {
		return nil, err
	}
	return &Store{mem: mem, log: log}, nil
}

// confStateFromCommitted rebuilds membership from committed conf-change
// entries. MemoryStorage keeps ConfState only in a snapshot, and this
// store never snapshots, so restart would otherwise restore empty voters.
func confStateFromCommitted(mem *raft.MemoryStorage) (*pb.ConfState, error) {
	hs, _, err := mem.InitialState()
	if err != nil {
		return nil, err
	}
	commit := hs.GetCommit()
	if commit == 0 {
		return &pb.ConfState{}, nil
	}
	first, err := mem.FirstIndex()
	if err != nil {
		return nil, err
	}
	ents, err := mem.Entries(first, commit+1, 1<<20)
	if err != nil {
		return nil, err
	}
	trk := tracker.MakeProgressTracker(256, math.MaxUint64)
	chg := confchange.Changer{Tracker: trk, LastIndex: commit}
	for _, ent := range ents {
		cc, ok, err := entryConfChange(ent)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		v2 := cc.AsV2()
		var cfg tracker.Config
		var pr tracker.ProgressMap
		switch {
		case v2.LeaveJoint():
			cfg, pr, err = chg.LeaveJoint()
		default:
			if auto, joint := v2.EnterJoint(); joint {
				cfg, pr, err = chg.EnterJoint(auto, v2.Changes...)
			} else {
				cfg, pr, err = chg.Simple(v2.Changes...)
			}
		}
		if err != nil {
			return nil, err
		}
		chg.Tracker.Config = cfg
		chg.Tracker.Progress = pr
	}
	return chg.Tracker.ConfState(), nil
}

func entryConfChange(ent *pb.Entry) (pb.ConfChangeI, bool, error) {
	switch ent.GetType() {
	case pb.EntryConfChange:
		cc := &pb.ConfChange{}
		if err := proto.Unmarshal(ent.GetData(), cc); err != nil {
			return nil, false, err
		}
		return cc, true, nil
	case pb.EntryConfChangeV2:
		cc := &pb.ConfChangeV2{}
		if err := proto.Unmarshal(ent.GetData(), cc); err != nil {
			return nil, false, err
		}
		return cc, true, nil
	default:
		return nil, false, nil
	}
}

func replay(path string, mem *raft.MemoryStorage) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()
	var ents []*pb.Entry
	var good int64
	for {
		var hdr [5]byte
		_, err := io.ReadFull(f, hdr[:])
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF {
			if err := truncateTorn(path, good); err != nil {
				return err
			}
			break
		}
		if err != nil {
			return err
		}
		n := binary.BigEndian.Uint32(hdr[1:])
		if n > 64<<20 {
			return fmt.Errorf("raftstore: bad record length %d", n)
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(f, buf); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				if err := truncateTorn(path, good); err != nil {
					return err
				}
				break
			}
			return err
		}
		switch hdr[0] {
		case kindEntry:
			e := &pb.Entry{}
			if err := proto.Unmarshal(buf, e); err != nil {
				return err
			}
			ents = append(ents, e)
		case kindHardState:
			hs := &pb.HardState{}
			if err := proto.Unmarshal(buf, hs); err != nil {
				return err
			}
			if err := mem.SetHardState(hs); err != nil {
				return err
			}
		default:
			return fmt.Errorf("raftstore: unknown record kind %d", hdr[0])
		}
		good += 5 + int64(n)
	}
	if len(ents) > 0 {
		return mem.Append(ents)
	}
	return nil
}

func truncateTorn(path string, good int64) error {
	return os.Truncate(path, good)
}

// Persist writes entries and hard state and waits until the batch is durable.
// Raft must not acknowledge a peer until Persist returns.
func (s *Store) Persist(entries []*pb.Entry, hs *pb.HardState) error {
	return s.PersistReady(entries, hs, true)
}

// PersistReady writes entries and hard state in one record batch.
// mustSync is Ready.MustSync: new entries and vote or term changes are
// fsynced before Raft messages are sent. A commit-index-only HardState is
// written without a second fsync; a later forced Persist, or Close, syncs it.
func (s *Store) PersistReady(entries []*pb.Entry, hs *pb.HardState, mustSync bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var payload []byte
	for _, e := range entries {
		b, err := proto.Marshal(e)
		if err != nil {
			return err
		}
		payload = appendRecord(payload, kindEntry, b)
	}
	if hs != nil && !raft.IsEmptyHardState(hs) {
		b, err := proto.Marshal(hs)
		if err != nil {
			return err
		}
		payload = appendRecord(payload, kindHardState, b)
	}
	if len(payload) == 0 {
		return nil
	}
	var err error
	if mustSync {
		err = s.log.Append(payload)
	} else {
		err = s.log.AppendWritten(payload)
	}
	if err != nil {
		return err
	}
	if len(entries) > 0 {
		if err := s.mem.Append(entries); err != nil {
			return err
		}
	}
	if hs != nil && !raft.IsEmptyHardState(hs) {
		return s.mem.SetHardState(hs)
	}
	return nil
}

// Stats returns durability counters for the Raft log.
func (s *Store) Stats() groupcommit.Stats {
	if s == nil || s.log == nil {
		return groupcommit.Stats{}
	}
	return s.log.Snapshot()
}

func appendRecord(dst []byte, kind byte, payload []byte) []byte {
	var hdr [5]byte
	hdr[0] = kind
	binary.BigEndian.PutUint32(hdr[1:], uint32(len(payload)))
	dst = append(dst, hdr[:]...)
	return append(dst, payload...)
}

func (s *Store) InitialState() (*pb.HardState, *pb.ConfState, error) {
	hs, _, err := s.mem.InitialState()
	if err != nil {
		return nil, nil, err
	}
	cs, err := confStateFromCommitted(s.mem)
	if err != nil {
		return nil, nil, err
	}
	return hs, cs, nil
}
func (s *Store) Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	return s.mem.Entries(lo, hi, maxSize)
}
func (s *Store) Term(i uint64) (uint64, error) { return s.mem.Term(i) }
func (s *Store) LastIndex() (uint64, error)    { return s.mem.LastIndex() }
func (s *Store) FirstIndex() (uint64, error)   { return s.mem.FirstIndex() }
func (s *Store) Snapshot() (*pb.Snapshot, error) {
	return s.mem.Snapshot()
}

// Close flushes and closes the durable log.
func (s *Store) Close() error {
	if s == nil || s.log == nil {
		return nil
	}
	err := s.log.Close()
	s.log = nil
	return err
}

// Empty reports whether nothing has been persisted yet.
func (s *Store) Empty() bool {
	last, err := s.LastIndex()
	return err != nil || last == 0
}
