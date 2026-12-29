package shard

import (
	"context"
	"fmt"
	"io"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/rpcdelay"
)

// Runtime is a running shard executor. Close stops the loop after callers
// have stopped sending.
type Runtime struct {
	Server *Server
	stop   chan struct{}
	done   chan struct{}
	cmds   chan exec.Command
	conns  []*grpc.ClientConn
}

// Close ends the executor loop and closes shard-to-shard connections.
// It waits until the loop has closed its log, so durability stats are on disk
// before the process exits.
func (r *Runtime) Close() {
	select {
	case <-r.stop:
	default:
		close(r.stop)
	}
	if r.done != nil {
		<-r.done
		r.done = nil
	}
	for _, c := range r.conns {
		_ = c.Close()
	}
	if r.Server != nil {
		r.Server.closeSeqConns()
	}
}

// StartSequencer seeds the shard and runs the epoch executor.
// shardAddrs is indexed by shard id and is used only to send ExchangeChecks.
func StartSequencer(shardID, numShards, accountsPerShard int, startingBalance int64, shardAddrs []string, injectDelay time.Duration) (*Runtime, error) {
	return StartSequencerWith(shardID, numShards, accountsPerShard, startingBalance, shardAddrs, injectDelay, Options{})
}

// StartSequencerWith is StartSequencer with engine options.
func StartSequencerWith(shardID, numShards, accountsPerShard int, startingBalance int64, shardAddrs []string, injectDelay time.Duration, opts Options) (*Runtime, error) {
	replicas := opts.Replicas
	if replicas <= 0 {
		replicas = 1
	}
	if len(shardAddrs) != numShards && len(shardAddrs) != numShards*replicas {
		return nil, fmt.Errorf("shard: need %d or %d shard addresses, got %d", numShards, numShards*replicas, len(shardAddrs))
	}
	if len(shardAddrs) == numShards {
		replicas = 1
	}
	eng, err := NewEngineWith(shardID, numShards, accountsPerShard, startingBalance, opts)
	if err != nil {
		return nil, err
	}
	rt := &Runtime{
		stop: make(chan struct{}),
		done: make(chan struct{}),
		cmds: make(chan exec.Command, 1024),
	}
	clients := make([][]pb.LedgerClient, numShards)
	for i, addr := range shardAddrs {
		dest := i
		if replicas > 1 {
			dest = i / replicas
		}
		if dest == shardID {
			continue
		}
		dial := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		dial = append(dial, rpcdelay.DialOptions(injectDelay)...)
		conn, err := grpc.NewClient(addr, dial...)
		if err != nil {
			rt.Close()
			return nil, fmt.Errorf("shard: dial %s: %w", addr, err)
		}
		rt.conns = append(rt.conns, conn)
		clients[dest] = append(clients[dest], pb.NewLedgerClient(conn))
	}
	outbound := make([]chan []Decision, numShards)
	for i := 0; i < numShards; i++ {
		if i == shardID {
			continue
		}
		ch := make(chan []Decision, 4096)
		outbound[i] = ch
		destClients := clients[i]
		go func(ch <-chan []Decision, destClients []pb.LedgerClient) {
			for {
				select {
				case <-rt.stop:
					return
				case decisions := <-ch:
					msg := &pb.DecisionBatch{Decisions: make([]*pb.Decision, 0, len(decisions))}
					for _, d := range decisions {
						msg.Decisions = append(msg.Decisions, &pb.Decision{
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
					for _, client := range destClients {
						_, _ = client.ExchangeChecks(context.Background(), msg)
					}
				}
			}
		}(ch, destClients)
	}
	eng.SendBatch = func(dest int, decisions []Decision) {
		if dest < 0 || dest >= len(outbound) || outbound[dest] == nil {
			return
		}
		cp := append([]Decision(nil), decisions...)
		outbound[dest] <- cp
	}
	srv := &Server{
		mode:           "sequencer",
		ingress:        rt.cmds,
		engine:         eng,
		epochs:         make(chan Epoch, 320),
		results:        make(chan *pb.EpochResult, 4096),
		stop:           rt.stop,
		sequencerAddrs: append([]string(nil), opts.SequencerAddrs...),
		injectDelay:    injectDelay,
		peerAddrs:      append([]string(nil), shardAddrs...),
		replicas:       replicas,
		replicaID:      opts.ReplicaID,
		shardID:        shardID,
	}
	rt.Server = srv

	if replicas > 1 {
		eng.FetchMissing = func() {
			for _, d := range srv.fetchPeerDecisions() {
				srv.recordDecision(d)
				eng.DeliverDecision(d)
			}
		}
	}
	go func() {
		defer close(rt.done)
		if opts.CatchUp {
			srv.catchUp(eng)
		}
		srv.runEpochs(eng)
	}()
	return rt, nil
}

func (s *Server) runEpochs(eng *Engine) {
	gate := newEpochGate()
	// Catch-up already applied the committed prefix. The stream may have
	// queued those same epochs while catch-up ran.
	if eng.lastEpoch+1 > gate.next {
		gate.next = eng.lastEpoch + 1
	}
	for {
		select {
		case <-s.stop:
			return
		case ep := <-s.epochs:
			for _, ready := range gate.push(ep) {
				s.noteTerm(ready)
				results := eng.ApplyEpoch(ready)
				s.publishDigest(ready.Number, eng)
				if eng.WaitStats {
					st := eng.LastWaitStats()
					log.Printf("shard %d epoch %d wait-stats waits=%d blocked_ns=%d pending_accounts=%d direction_flips=%d",
						eng.ShardID, ready.Number, st.BlockingWaits, st.BlockedNanos, st.PendingAccounts, st.DirectionFlips)
				}
				batch := &pb.EpochResult{Epoch: ready.Number}
				for _, rq := range eng.RebalanceRequests() {
					batch.RebalanceRequests = append(batch.RebalanceRequests, &pb.RebalanceRequest{
						Account: rq.Account,
						Shard:   int32(rq.Shard),
					})
				}
				for _, r := range results {
					batch.Results = append(batch.Results, &pb.PaymentResult{
						Index:     r.Index,
						Ok:        r.OK,
						Reason:    r.Reason,
						Duplicate: r.Duplicate,

						BalanceCents: r.Balance,
					})
				}
				select {
				case s.results <- batch:
				case <-s.stop:
					return
				default:
					// A restarted replica may apply epochs before the
					// sequencer reconnects. Do not stall the executor, or
					// DumpState and later epochs wait behind a full buffer.
				}
			}
		case cmd := <-s.ingress:
			// Balance and DumpState share the executor with epoch apply so
			// they never read the map concurrently. They do not change it.
			res := exec.Apply(eng.State, cmd)
			if cmd.Reply != nil {
				cmd.Reply <- res
			}
		}
	}
}

// EpochStream receives epochs and returns one result batch per epoch.
func (s *Server) EpochStream(stream pb.Ledger_EpochStreamServer) error {
	if s.mode != "sequencer" {
		return status.Error(codes.FailedPrecondition, "EpochStream requires sequencer mode")
	}
	s.termMu.Lock()
	if s.streamCancel != nil {
		// A frozen leader can leave Send blocked. Cancel that stream so the
		// new leader is not stuck behind a full result buffer.
		s.streamCancel()
	}
	ctx, cancel := context.WithCancel(stream.Context())
	s.streamCancel = cancel
	s.streamGen++
	gen := s.streamGen
	s.termMu.Unlock()
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		for {
			ep, err := stream.Recv()
			if err == io.EOF {
				errCh <- nil
				return
			}
			if err != nil {
				errCh <- err
				return
			}
			if !s.acceptTerm(ep.GetTerm()) {
				errCh <- status.Errorf(codes.FailedPrecondition, "shard: stale term %d", ep.GetTerm())
				return
			}
			// Fetch only when this stream skipped a number. Apply lag is
			// not a gap: epochs already queued still have to run in order.
			if ep.GetNumber() > s.nextQueuedSeq() {
				s.fetchFrom(ep.GetNumber())
			}
			if ep.GetNumber() < s.nextQueuedSeq() {
				continue
			}
			if ep.GetNumber() > s.nextQueuedSeq() {
				// The gap is still open. Do not apply past it.
				continue
			}
			converted := EpochFromProto(ep)
			select {
			case s.epochs <- converted:
				s.noteQueued(converted.Number)
			case <-s.stop:
				errCh <- nil
				return
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}
	}()
	for {
		select {
		case <-s.stop:
			return nil
		case err := <-errCh:
			return err
		case batch := <-s.results:
			s.termMu.Lock()
			active := s.streamGen == gen
			s.termMu.Unlock()
			if !active {
				// A newer leader owns the stream. Put the result back for it.
				select {
				case s.results <- batch:
				default:
				}
				return nil
			}
			sent := make(chan error, 1)
			go func() { sent <- stream.Send(batch) }()
			select {
			case err := <-sent:
				if err != nil {
					return err
				}
			case <-ctx.Done():
				select {
				case s.results <- batch:
				default:
				}
				return ctx.Err()
			case <-s.stop:
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// ExchangeChecks delivers a batch of payer decisions to this shard's executor.
// The handler does not touch balances.
func (s *Server) ExchangeChecks(ctx context.Context, batch *pb.DecisionBatch) (*pb.Empty, error) {
	if s.mode != "sequencer" || s.engine == nil {
		return nil, status.Error(codes.FailedPrecondition, "ExchangeChecks requires sequencer mode")
	}
	if batch == nil {
		return &pb.Empty{}, nil
	}
	for _, d := range batch.GetDecisions() {
		if d == nil {
			continue
		}
		dec := Decision{
			Epoch:     d.GetEpoch(),
			Index:     d.GetIndex(),
			OK:        d.GetOk(),
			Duplicate: d.GetDuplicate(),
			Reason:    d.GetReason(),
			From:      d.GetFrom(),
			To:        d.GetTo(),
			Amount:    d.GetAmountCents(),
		}
		s.recordDecision(dec)
		s.engine.DeliverDecision(dec)
	}
	return &pb.Empty{}, nil
}

// EpochFromProto converts a logged epoch into the engine's form. The shards
// and any replay of the epoch log use this one conversion.
func EpochFromProto(ep *pb.Epoch) Epoch {
	converted := Epoch{Number: ep.GetNumber(), Term: ep.GetTerm(), ClosedUnixNano: ep.GetClosedUnixNano()}
	for _, p := range ep.GetPayments() {
		converted.Payments = append(converted.Payments, Payment{
			Key:       p.GetIdempotencyKey(),
			From:      p.GetFrom(),
			To:        p.GetTo(),
			Amount:    p.GetAmountCents(),
			Kind:      p.GetKind(),
			Account:   p.GetAccount(),
			Slices:    int(p.GetSlices()),
			Donor:     int(p.GetDonor()),
			Recipient: int(p.GetRecipient()),
			Divisor:   int(p.GetDivisor()),
		})
	}
	return converted
}
