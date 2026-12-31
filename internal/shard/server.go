// Package shard serves the ledger API for one shard.
// Handlers do not touch balances. They submit a command and wait for the
// executor's reply. A later sequencer replaces the producer of that command
// stream; Apply stays the state transition.
package shard

import (
	"context"
	"encoding/json"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// Server implements the ledger gRPC service for one shard.
type Server struct {
	pb.UnimplementedLedgerServer
	// ingress is the executor's command stream. Handlers are the only
	// producer today. A sequencer would submit here instead.
	ingress chan exec.Command

	// Sequencer mode. Direct mode leaves these nil.
	mode    string
	engine  *Engine
	epochs  chan Epoch
	results chan *pb.EpochResult
	stop    chan struct{}
	ops     chan twopcOp

	sequencerAddrs []string
	injectDelay    time.Duration
	nextQueued     int64
	seqMu          sync.Mutex
	seqConns       map[string]*grpc.ClientConn
	seqClients     map[string]pb.SequencerClient

	termMu       sync.Mutex
	highestTerm  uint64
	lastApplied  int64
	termLog      []*pb.TermApply
	streamGen    uint64
	streamCancel context.CancelFunc

	peerAddrs []string
	replicas  int
	replicaID int
	shardID   int
	decMu     sync.Mutex
	decisions []Decision
	digest    string
	digestEp  int64

	coordMu       sync.Mutex
	coordAddrs    []string
	coordIDs      []string
	coordConns    []*grpc.ClientConn
	coordClients  []pb.CoordinatorClient
	maxHold       int64
	totalHold     int64
	maxTrace      holdTrace
	longHolds     []holdTrace
	holdStatsPath string

	watchMu  sync.Mutex
	watching map[string]chan struct{}
}

// SetHoldStatsPath writes prepared-lock hold times on each DumpState.
func (s *Server) SetHoldStatsPath(path string) { s.holdStatsPath = path }

// New wraps an executor command stream. The caller starts exec.Run.
func New(ingress chan exec.Command) *Server {
	return &Server{ingress: ingress}
}

// Launch seeds this shard and starts its single executor.
// Close the returned channel after the gRPC server has stopped to exit Run.
func Launch(shardID, numShards, accountsPerShard int, startingBalance int64, queue int) (*Server, chan exec.Command, error) {
	if queue <= 0 {
		queue = 8192
	}
	st, err := exec.Seed(shardID, numShards, accountsPerShard, startingBalance)
	if err != nil {
		return nil, nil, err
	}
	cmds := make(chan exec.Command, queue)
	go exec.Run(st, cmds)
	return New(cmds), cmds, nil
}

func (s *Server) submit(ctx context.Context, cmd exec.Command) (exec.Result, error) {
	reply := make(chan exec.Result, 1)
	cmd.Reply = reply
	select {
	case s.ingress <- cmd:
	case <-ctx.Done():
		return exec.Result{}, status.FromContextError(ctx.Err()).Err()
	}
	select {
	case res := <-reply:
		return res, nil
	case <-ctx.Done():
		// The reply buffer absorbs the executor's send if we leave first.
		return exec.Result{}, status.FromContextError(ctx.Err()).Err()
	}
}

// Transfer applies one same-shard payment. Cross-shard pairs are rejected
// with reason wrong_shard. The idempotency key is forwarded and not checked.
func (s *Server) Transfer(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
	if s.mode == "sequencer" {
		return nil, status.Error(codes.FailedPrecondition, "sequencer mode applies epochs, not direct transfers")
	}
	if s.mode == "2pc" {
		return s.transfer2PC(ctx, req)
	}
	if req == nil {
		return &pb.TransferResult{Ok: false, Reason: exec.ReasonInvalidAmount}, nil
	}
	res, err := s.submit(ctx, exec.Command{
		Kind:           exec.KindTransfer,
		IdempotencyKey: req.IdempotencyKey,
		From:           req.From,
		To:             req.To,
		AmountCents:    req.AmountCents,
	})
	if err != nil {
		return nil, err
	}
	return &pb.TransferResult{Ok: res.OK, Reason: res.Reason}, nil
}

// Balance reports one account on this shard. Accounts owned elsewhere are NotFound.
func (s *Server) Balance(ctx context.Context, req *pb.BalanceRequest) (*pb.BalanceResult, error) {
	account := ""
	if req != nil {
		account = req.Account
	}
	res, err := s.submit(ctx, exec.Command{Kind: exec.KindBalance, Account: account})
	if err != nil {
		return nil, err
	}
	if !res.OK {
		return nil, status.Error(codes.NotFound, res.Reason)
	}
	return &pb.BalanceResult{BalanceCents: res.BalanceCents}, nil
}

// DumpState returns a copy of this shard's balances for the checker.
func (s *Server) DumpState(ctx context.Context, _ *pb.Empty) (*pb.State, error) {
	res, err := s.submit(ctx, exec.Command{Kind: exec.KindDumpState})
	if err != nil {
		return nil, err
	}
	st := &pb.State{Balances: res.Balances, Slices: res.Slices}
	if len(res.Applied) > 0 {
		st.Applied = make(map[string]*pb.AppliedRecord, len(res.Applied))
		for k, v := range res.Applied {
			st.Applied[k] = &pb.AppliedRecord{Ok: v.OK, Reason: v.Reason, Epoch: v.Epoch, AppliedUnixNano: v.AppliedAt}
		}
	}
	s.termMu.Lock()
	st.LastTerm = s.highestTerm
	st.TermLog = append([]*pb.TermApply(nil), s.termLog...)
	st.Digest = s.digest
	st.DigestEpoch = s.digestEp
	s.termMu.Unlock()
	if s.mode == "2pc" && s.holdStatsPath != "" {
		maxHold, total := s.HoldStats()
		body, err := json.Marshal(map[string]any{
			"max_hold_us":   maxHold,
			"total_hold_us": total,
			"max_hold":      s.maxTrace,
			"long_holds":    s.longHolds,
		})
		if err == nil {
			_ = os.WriteFile(s.holdStatsPath, append(body, '\n'), 0o644)
		}
	}
	return st, nil
}
