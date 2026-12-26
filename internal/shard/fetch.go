package shard

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/rpcdelay"
	"google.golang.org/grpc/status"
)

func parseRedirect(err error) (string, bool) {
	st, ok := status.FromError(err)
	if !ok {
		return "", false
	}
	const prefix = "redirect:"
	msg := st.Message()
	if len(msg) > len(prefix) && msg[:len(prefix)] == prefix {
		return msg[len(prefix):], true
	}
	return "", false
}

func (s *Server) acceptTerm(term uint64) bool {
	s.termMu.Lock()
	defer s.termMu.Unlock()
	if term < s.highestTerm {
		return false
	}
	if term > s.highestTerm {
		s.highestTerm = term
	}
	return true
}

func (s *Server) noteTerm(ep Epoch) {
	s.termMu.Lock()
	defer s.termMu.Unlock()
	if ep.Term < s.highestTerm {
		return
	}
	if ep.Term > s.highestTerm {
		s.highestTerm = ep.Term
	}
	s.lastApplied = ep.Number
	s.termLog = append(s.termLog, &pb.TermApply{Epoch: ep.Number, Term: ep.Term})
}

func (s *Server) nextExpected() int64 {
	s.termMu.Lock()
	defer s.termMu.Unlock()
	return s.lastApplied + 1
}

// fetchFrom pulls committed epochs from the current leader until the gap
// before `until` is filled. The shard never applies past a gap: fetched
// epochs enter the same ordered channel as streamed ones.
func (s *Server) fetchFrom(until int64) {
	if len(s.sequencerAddrs) == 0 {
		return
	}
	from := s.nextExpected()
	if from >= until {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, addr := range s.sequencerAddrs {
		opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		opts = append(opts, rpcdelay.DialOptions(s.injectDelay)...)
		conn, err := grpc.NewClient(addr, opts...)
		if err != nil {
			continue
		}
		client := pb.NewSequencerClient(conn)
		resp, err := client.FetchEpochs(ctx, &pb.FetchEpochsRequest{FromSeq: from})
		if err != nil {
			if redir, ok := parseRedirect(err); ok {
				_ = conn.Close()
				conn, err = grpc.NewClient(redir, opts...)
				if err != nil {
					continue
				}
				client = pb.NewSequencerClient(conn)
				resp, err = client.FetchEpochs(ctx, &pb.FetchEpochsRequest{FromSeq: from})
			}
		}
		_ = conn.Close()
		if err != nil || resp == nil {
			continue
		}
		if !s.acceptTerm(resp.GetTerm()) {
			return
		}
		for _, ep := range resp.GetEpochs() {
			if ep.GetNumber() >= until {
				break
			}
			if !s.acceptTerm(ep.GetTerm()) {
				return
			}
			converted := EpochFromProto(ep)
			select {
			case s.epochs <- converted:
			case <-s.stop:
				return
			}
		}
		return
	}
}
