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

// maxEpochMsgBytes is large enough for FetchEpochs to return a long committed
// log. The gRPC default of 4 MiB is smaller than a 40s bench epoch log.
const maxEpochMsgBytes = 256 << 20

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

func (s *Server) nextQueuedSeq() int64 {
	s.termMu.Lock()
	defer s.termMu.Unlock()
	if s.nextQueued > 0 {
		return s.nextQueued
	}
	return s.lastApplied + 1
}

func (s *Server) noteQueued(num int64) {
	s.termMu.Lock()
	defer s.termMu.Unlock()
	if num+1 > s.nextQueued {
		s.nextQueued = num + 1
	}
}

func (s *Server) closeSeqConns() {
	s.seqMu.Lock()
	defer s.seqMu.Unlock()
	for _, c := range s.seqConns {
		_ = c.Close()
	}
	s.seqConns = nil
	s.seqClients = nil
}

func (s *Server) sequencerClient(addr string) (pb.SequencerClient, error) {
	s.seqMu.Lock()
	defer s.seqMu.Unlock()
	if s.seqClients == nil {
		s.seqClients = make(map[string]pb.SequencerClient)
		s.seqConns = make(map[string]*grpc.ClientConn)
	}
	if c, ok := s.seqClients[addr]; ok {
		return c, nil
	}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxEpochMsgBytes),
			grpc.MaxCallSendMsgSize(maxEpochMsgBytes),
		),
	}
	opts = append(opts, rpcdelay.DialOptions(s.injectDelay)...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, err
	}
	s.seqConns[addr] = conn
	client := pb.NewSequencerClient(conn)
	s.seqClients[addr] = client
	return client, nil
}

// fetchAttemptTimeout is how long one sequencer may take to answer FetchEpochs.
// A SIGSTOP leader keeps its TCP connections open, so a shared deadline spent
// on that frozen process never reaches the new leader.
const fetchAttemptTimeout = 400 * time.Millisecond

func fetchCallContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := fetchAttemptTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if remain := time.Until(deadline); remain < timeout {
			timeout = remain
		}
	}
	if timeout <= 0 {
		timeout = time.Millisecond
	}
	return context.WithTimeout(ctx, timeout)
}

func (s *Server) fetchEpochs(ctx context.Context, from int64) (*pb.FetchEpochsResponse, error) {
	var last error
	for _, addr := range s.sequencerAddrs {
		if ctx.Err() != nil {
			if last == nil {
				last = ctx.Err()
			}
			return nil, last
		}
		client, err := s.sequencerClient(addr)
		if err != nil {
			last = err
			continue
		}
		callCtx, cancel := fetchCallContext(ctx)
		resp, err := client.FetchEpochs(callCtx, &pb.FetchEpochsRequest{FromSeq: from})
		cancel()
		if err != nil {
			if redir, ok := parseRedirect(err); ok {
				client, err = s.sequencerClient(redir)
				if err != nil {
					last = err
					continue
				}
				callCtx, cancel = fetchCallContext(ctx)
				resp, err = client.FetchEpochs(callCtx, &pb.FetchEpochsRequest{FromSeq: from})
				cancel()
			}
		}
		if err != nil || resp == nil {
			last = err
			continue
		}
		return resp, nil
	}
	return nil, last
}

// fetchFrom pulls committed epochs from the current leader until the gap
// before `until` is filled. The shard never applies past a gap: fetched
// epochs enter the same ordered channel as streamed ones.
func (s *Server) fetchFrom(until int64) {
	if len(s.sequencerAddrs) == 0 {
		return
	}
	for s.nextQueuedSeq() < until {
		select {
		case <-s.stop:
			return
		default:
		}
		from := s.nextQueuedSeq()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := s.fetchEpochs(ctx, from)
		cancel()
		if err != nil || resp == nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if !s.acceptTerm(resp.GetTerm()) {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		queued := false
		for _, ep := range resp.GetEpochs() {
			if ep.GetNumber() >= until {
				break
			}
			if ep.GetNumber() < s.nextQueuedSeq() {
				continue
			}
			if !s.acceptTerm(ep.GetTerm()) {
				break
			}
			converted := EpochFromProto(ep)
			select {
			case s.epochs <- converted:
				s.noteQueued(converted.Number)
				queued = true
			case <-s.stop:
				return
			}
		}
		if !queued && s.nextQueuedSeq() < until {
			time.Sleep(20 * time.Millisecond)
		}
	}
}
