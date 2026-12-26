package shard

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

const prepareInquiryAfter = 200 * time.Millisecond

// SetCoordinators tells a 2PC shard where to ask about a prepared lock.
func (s *Server) SetCoordinators(addrs []string) {
	s.coordAddrs = append([]string(nil), addrs...)
}

// watchPrepared asks the coordinator after a timeout if this prepare still
// has no outcome. The lock stays held until Commit or Abort arrives.
func (s *Server) watchPrepared(txn, account string) {
	if len(s.coordAddrs) == 0 {
		return
	}
	go func() {
		timer := time.NewTimer(prepareInquiryAfter)
		defer timer.Stop()
		select {
		case <-s.stop:
			return
		case <-timer.C:
		}
		for {
			select {
			case <-s.stop:
				return
			default:
			}
			decision, ok := s.askCoordinator(txn, account)
			if !ok {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			if decision == "commit" {
				_, _ = s.Commit(ctx, &pb.TxnAccount{TxnId: txn, Account: account})
			} else if decision == "abort" {
				_, _ = s.Abort(ctx, &pb.TxnAccount{TxnId: txn, Account: account})
			} else {
				cancel()
				time.Sleep(50 * time.Millisecond)
				continue
			}
			cancel()
			return
		}
	}()
}

func (s *Server) askCoordinator(txn, account string) (string, bool) {
	for _, addr := range s.coordAddrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		ack, err := pb.NewCoordinatorClient(conn).QueryTxn(ctx, &pb.TxnAccount{TxnId: txn, Account: account})
		cancel()
		_ = conn.Close()
		if err != nil || ack == nil {
			continue
		}
		if ack.GetReason() == "unknown" {
			return "unknown", true
		}
		if ack.GetOk() {
			return "commit", true
		}
		return "abort", true
	}
	return "", false
}
