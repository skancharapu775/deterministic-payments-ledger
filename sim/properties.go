package sim

import (
	"bytes"
	"fmt"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type committedRec struct {
	term uint64
	data []byte
}

func (c *Cluster) observe() error {
	for _, n := range c.nodes {
		if !n.up || n.core == nil || n.paused > 0 {
			continue
		}
		st := n.core.Status()
		term := st.GetTerm()
		if st.RaftState == raft.StateLeader {
			if prev, ok := c.leadersByTerm[term]; ok && prev != n.id {
				return fmt.Errorf("election safety: term %d leaders %d and %d", term, prev, n.id)
			}
			c.leadersByTerm[term] = n.id
			if err := c.noteLeaderLog(n, term); err != nil {
				return err
			}
		}
		for _, ent := range n.committed {
			if err := c.noteCommitted(n.id, ent); err != nil {
				return err
			}
		}
	}
	return c.checkLogMatching()
}

func (c *Cluster) noteCommitted(nodeID uint64, ent *raftpb.Entry) error {
	idx := ent.GetIndex()
	rec := committedRec{term: ent.GetTerm(), data: append([]byte(nil), ent.GetData()...)}
	if prev, ok := c.committedAt[idx]; ok {
		if prev.term != rec.term || !bytes.Equal(prev.data, rec.data) {
			return fmt.Errorf("log matching: committed index %d differs on node %d", idx, nodeID)
		}
		return nil
	}
	c.committedAt[idx] = rec
	return nil
}

func (c *Cluster) noteLeaderLog(n *node, term uint64) error {
	first, err := n.disk.FirstIndex()
	if err != nil {
		return err
	}
	last, err := n.disk.LastIndex()
	if err != nil {
		return err
	}
	have := map[uint64]committedRec{}
	if last >= first && last > 0 {
		ents, err := n.disk.Entries(first, last+1, 1<<20)
		if err != nil {
			return err
		}
		for _, ent := range ents {
			have[ent.GetIndex()] = committedRec{term: ent.GetTerm(), data: append([]byte(nil), ent.GetData()...)}
		}
	}
	c.leaderHas[term] = have
	for idx, rec := range c.committedAt {
		// A later leader must hold every entry committed in its term or earlier.
		// An older partitioned leader is not a later leader.
		if rec.term > term {
			continue
		}
		got, ok := have[idx]
		if !ok {
			return fmt.Errorf("leader completeness: leader %d term %d missing committed index %d", n.id, term, idx)
		}
		if got.term != rec.term || !bytes.Equal(got.data, rec.data) {
			return fmt.Errorf("leader completeness: leader %d term %d index %d differs disk term=%d data=%q committed term=%d data=%q", n.id, term, idx, got.term, got.data, rec.term, rec.data)
		}
	}
	return nil
}

func (c *Cluster) checkLogMatching() error {
	var logs [][]*raftpb.Entry
	var ids []uint64
	for _, n := range c.nodes {
		if !n.up {
			continue
		}
		logs = append(logs, n.committed)
		ids = append(ids, n.id)
	}
	if len(logs) == 0 {
		return fmt.Errorf("no live nodes")
	}
	best := 0
	for i, lg := range logs {
		if len(lg) > len(logs[best]) {
			best = i
		}
	}
	for j, lg := range logs {
		for i := 0; i < len(lg); i++ {
			if i >= len(logs[best]) || !bytes.Equal(lg[i].GetData(), logs[best][i].GetData()) {
				return fmt.Errorf("state machine safety: node %d disagrees at applied %d with node %d", ids[j], i, ids[best])
			}
			if lg[i].GetIndex() != 0 && logs[best][i].GetIndex() != 0 && lg[i].GetIndex() != logs[best][i].GetIndex() {
				return fmt.Errorf("log matching: node %d index %d vs node %d index %d", ids[j], lg[i].GetIndex(), ids[best], logs[best][i].GetIndex())
			}
		}
	}
	return nil
}

func (c *Cluster) checkProperties() error {
	if err := c.checkLogMatching(); err != nil {
		return err
	}
	if c.longestCommitted() == 0 {
		return fmt.Errorf("no committed epochs")
	}
	if err := c.checkDurability(); err != nil {
		return err
	}
	if err := c.checkFencing(); err != nil {
		return err
	}
	return c.checkLiveness()
}

func (c *Cluster) checkDurability() error {
	for payload, idx := range c.durable {
		found := false
		for _, n := range c.nodes {
			if !n.up {
				continue
			}
			for _, ent := range n.committed {
				if string(ent.GetData()) == payload {
					found = true
					break
				}
			}
			if found {
				break
			}
			// A restarted node reloads committed payloads from disk.
			if n.disk != nil {
				hs, _, err := n.disk.InitialState()
				if err != nil {
					return err
				}
				if hs.GetCommit() >= idx && idx > 0 {
					first, err := n.disk.FirstIndex()
					if err != nil {
						return err
					}
					ents, err := n.disk.Entries(first, hs.GetCommit()+1, 1<<20)
					if err != nil {
						return err
					}
					for _, ent := range ents {
						if string(ent.GetData()) == payload {
							found = true
							break
						}
					}
				}
			}
			if found {
				break
			}
		}
		if !found {
			return fmt.Errorf("durability: acknowledged payload %q index %d lost", payload, idx)
		}
	}
	return nil
}

func (c *Cluster) checkFencing() error {
	var maxTerm uint64
	for term := range c.leadersByTerm {
		if term > maxTerm {
			maxTerm = term
		}
	}
	for _, n := range c.nodes {
		if !n.up {
			continue
		}
		for _, ent := range n.committed {
			if ent.GetTerm() > maxTerm && maxTerm > 0 {
				return fmt.Errorf("fencing: node %d applied index %d term %d after max leader term %d", n.id, ent.GetIndex(), ent.GetTerm(), maxTerm)
			}
			rec, ok := c.committedAt[ent.GetIndex()]
			if ok && rec.term != ent.GetTerm() {
				return fmt.Errorf("fencing: node %d applied overwritten index %d term %d", n.id, ent.GetIndex(), ent.GetTerm())
			}
		}
	}
	return nil
}

func (c *Cluster) checkLiveness() error {
	if c.longestCommitted() <= c.healCommitted {
		return fmt.Errorf("liveness: no new epoch committed within %d ticks after heal (committed %d -> %d)", c.tick-c.healTick, c.healCommitted, c.longestCommitted())
	}
	if c.tick-c.healTick > 500 {
		return fmt.Errorf("liveness: heal ran %d ticks, bound is 500", c.tick-c.healTick)
	}
	return nil
}

func (c *Cluster) longestCommitted() int {
	best := 0
	for _, n := range c.nodes {
		if n.up && len(n.committed) > best {
			best = len(n.committed)
		}
	}
	return best
}
