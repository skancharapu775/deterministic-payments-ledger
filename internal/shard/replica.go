package shard

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

func (s *Server) recordDecision(d Decision) {
	s.decMu.Lock()
	s.decisions = append(s.decisions, d)
	s.decMu.Unlock()
}

// FetchDecisions returns decisions recorded from from_epoch onward.
func (s *Server) FetchDecisions(ctx context.Context, req *pb.FetchDecisionsRequest) (*pb.DecisionBatch, error) {
	s.decMu.Lock()
	defer s.decMu.Unlock()
	out := &pb.DecisionBatch{}
	for _, d := range s.decisions {
		if d.Epoch >= req.GetFromEpoch() {
			out.Decisions = append(out.Decisions, &pb.Decision{
				Epoch:       d.Epoch,
				Index:       d.Index,
				Ok:          d.OK,
				Duplicate:   d.Duplicate,
				Reason:      d.Reason,
				From:        d.From,
				To:          d.To,
				AmountCents: d.Amount,
			})
		}
	}
	return out, nil
}

func (s *Server) publishDigest(epoch int64, eng *Engine) {
	sum := stateDigest(eng)
	s.termMu.Lock()
	s.digest = sum
	s.digestEp = epoch
	s.termMu.Unlock()
}

func stateDigest(eng *Engine) string {
	h := sha256.New()
	st := eng.State
	keys := make([]string, 0, len(st.Balances))
	for k := range st.Balances {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(h, "b %s %d\n", k, st.Balances[k])
	}
	keys = keys[:0]
	for k := range st.Slices {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(h, "s %s %d\n", k, st.Slices[k])
	}
	if st.Applied != nil {
		snap := st.Applied.Snapshot()
		keys = keys[:0]
		for k := range snap {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			rec := snap[k]
			fmt.Fprintf(h, "a %s %v %s %d\n", k, rec.OK, rec.Reason, rec.Epoch)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// catchUp replays the committed log from epoch 1 and pulls recorded decisions
// from a live peer replica of this shard.
func (s *Server) catchUp(eng *Engine) {
	var epochs []Epoch
	for {
		var ok bool
		epochs, ok = s.fetchAllEpochs()
		if ok {
			break
		}
		select {
		case <-s.stop:
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
	if len(epochs) > 0 {
		// A peer may still be applying the last fetched epoch. Decisions
		// sent while this replica was down are not resent, so catch-up
		// waits until a live peer has applied through that epoch.
		s.waitPeerApplied(epochs[len(epochs)-1].Number)
	}
	decisions := s.fetchPeerDecisions()
	for _, d := range decisions {
		s.recordDecision(d)
		eng.DeliverDecision(d)
	}
	for _, ep := range epochs {
		s.noteTerm(ep)
		eng.ApplyEpoch(ep)
		s.publishDigest(ep.Number, eng)
	}
	for _, d := range s.fetchPeerDecisions() {
		s.recordDecision(d)
		eng.DeliverDecision(d)
	}
}

func (s *Server) waitPeerApplied(epoch int64) {
	if s.replicas <= 1 || len(s.peerAddrs) == 0 {
		return
	}
	start := s.shardID * s.replicas
	for {
		for r := 0; r < s.replicas; r++ {
			idx := start + r
			if idx >= len(s.peerAddrs) || r == s.replicaID {
				continue
			}
			conn, err := grpc.NewClient(s.peerAddrs[idx], grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			st, err := pb.NewLedgerClient(conn).DumpState(ctx, &pb.Empty{})
			cancel()
			_ = conn.Close()
			if err == nil && st.GetDigestEpoch() >= epoch {
				return
			}
		}
		select {
		case <-s.stop:
			return
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (s *Server) fetchAllEpochs() ([]Epoch, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := s.fetchEpochs(ctx, 1)
	if err != nil || resp == nil {
		return nil, false
	}
	var out []Epoch
	for _, ep := range resp.GetEpochs() {
		out = append(out, EpochFromProto(ep))
		s.noteQueued(ep.GetNumber())
	}
	return out, true
}

func (s *Server) fetchPeerDecisions() []Decision {
	if s.replicas <= 1 || len(s.peerAddrs) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := s.shardID * s.replicas
	for r := 0; r < s.replicas; r++ {
		idx := start + r
		if idx >= len(s.peerAddrs) {
			break
		}
		conn, err := grpc.NewClient(s.peerAddrs[idx], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		resp, err := pb.NewLedgerClient(conn).FetchDecisions(ctx, &pb.FetchDecisionsRequest{FromEpoch: 1})
		_ = conn.Close()
		if err != nil || resp == nil {
			continue
		}
		var out []Decision
		for _, d := range resp.GetDecisions() {
			out = append(out, Decision{
				Epoch:     d.GetEpoch(),
				Index:     d.GetIndex(),
				OK:        d.GetOk(),
				Duplicate: d.GetDuplicate(),
				Reason:    d.GetReason(),
				From:      d.GetFrom(),
				To:        d.GetTo(),
				Amount:    d.GetAmountCents(),
			})
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}
