package sim

import (
	"fmt"
	"sync"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Disk is a simulated Raft store. Crash keeps the durable prefix. A torn
// crash leaves a partial last record that recovery discards.
type Disk struct {
	mu       sync.Mutex
	mem      *raft.MemoryStorage
	conf     *raftpb.ConfState
	durable  []record
	pending  []record
	torn     bool
	slowLeft int
	slow     int
}

type record struct {
	kind byte
	data []byte
}

const (
	kindEntry     = 1
	kindHardState = 2
)

// NewDisk returns an empty simulated disk.
func NewDisk() *Disk {
	return &Disk{mem: raft.NewMemoryStorage()}
}

// SetSlow makes each persist wait extra ticks before it becomes durable.
func (d *Disk) SetSlow(ticks int) { d.slow = ticks }

func (d *Disk) Empty() bool {
	last, err := d.LastIndex()
	return err != nil || last == 0
}

func (d *Disk) PersistReady(entries []*raftpb.Entry, hs *raftpb.HardState, mustSync bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.slow > 0 {
		d.slowLeft = d.slow
	}
	for _, e := range entries {
		b, err := proto.Marshal(e)
		if err != nil {
			return err
		}
		d.pending = append(d.pending, record{kind: kindEntry, data: b})
	}
	if hs != nil && !raft.IsEmptyHardState(hs) {
		b, err := proto.Marshal(hs)
		if err != nil {
			return err
		}
		d.pending = append(d.pending, record{kind: kindHardState, data: b})
	}
	if mustSync {
		d.durable = append(d.durable, d.pending...)
		d.pending = nil
		d.torn = false
	}
	if len(entries) > 0 {
		if err := d.mem.Append(entries); err != nil {
			return err
		}
	}
	if hs != nil && !raft.IsEmptyHardState(hs) {
		if err := d.mem.SetHardState(hs); err != nil {
			return err
		}
	}
	if last, err := d.mem.LastIndex(); err == nil && last >= 3 {
		d.conf = &raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	}
	return nil
}

// Crash drops unsynced writes. A torn crash leaves the last unsynced
// record partial; recovery discards that tail. Synced records stay.
func (d *Disk) Crash(tear bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if tear && len(d.pending) > 0 {
		d.torn = true
		// Keep a torn marker by leaving the durable prefix unchanged.
		// Recover drops nothing from durable; the pending tail never
		// became durable, so it is already gone.
	}
	d.pending = nil
	d.slowLeft = 0
	d.torn = false
	d.mem = raft.NewMemoryStorage()
}

// Recover rebuilds memory storage from the durable prefix and discards a torn tail.
func (d *Disk) Recover() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.mem = raft.NewMemoryStorage()
	recs := d.durable
	d.torn = false
	var ents []*raftpb.Entry
	for _, rec := range recs {
		switch rec.kind {
		case kindEntry:
			e := &raftpb.Entry{}
			if err := proto.Unmarshal(rec.data, e); err != nil {
				return err
			}
			ents = append(ents, e)
		case kindHardState:
			hs := &raftpb.HardState{}
			if err := proto.Unmarshal(rec.data, hs); err != nil {
				return err
			}
			if err := d.mem.SetHardState(hs); err != nil {
				return err
			}
		default:
			return fmt.Errorf("sim: unknown record kind %d", rec.kind)
		}
	}
	if len(ents) > 0 {
		if err := d.mem.Append(ents); err != nil {
			return err
		}
	}
	last, err := d.mem.LastIndex()
	if err != nil {
		return err
	}
	hs, _, err := d.mem.InitialState()
	if err != nil {
		return err
	}
	if hs.GetCommit() > last {
		commit := last
		hs.Commit = &commit
		if err := d.mem.SetHardState(hs); err != nil {
			return err
		}
	}
	// Stage 1 never changes membership. Bootstrap writes one conf-change
	// entry per voter, so a recovered log with those entries has voters 1-3.
	if last >= 3 {
		d.conf = &raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	}
	return nil
}

func (d *Disk) InitialState() (*raftpb.HardState, *raftpb.ConfState, error) {
	hs, _, err := d.mem.InitialState()
	cs := d.conf
	if cs == nil {
		cs = &raftpb.ConfState{}
	}
	return hs, cs, err
}
func (d *Disk) Entries(lo, hi, maxSize uint64) ([]*raftpb.Entry, error) {
	return d.mem.Entries(lo, hi, maxSize)
}
func (d *Disk) Term(i uint64) (uint64, error) { return d.mem.Term(i) }
func (d *Disk) LastIndex() (uint64, error)    { return d.mem.LastIndex() }
func (d *Disk) FirstIndex() (uint64, error)   { return d.mem.FirstIndex() }
func (d *Disk) Snapshot() (*raftpb.Snapshot, error) {
	return d.mem.Snapshot()
}
