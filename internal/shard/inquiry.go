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
// Connections are opened once and reused. A new connection per inquiry
// exhausts local ports under load.
func (s *Server) SetCoordinators(addrs []string) {
	s.coordMu.Lock()
	defer s.coordMu.Unlock()
	s.closeCoordinatorsLocked()
	s.coordAddrs = append([]string(nil), addrs...)
	s.coordClients = make([]pb.CoordinatorClient, 0, len(addrs))
	s.coordConns = make([]*grpc.ClientConn, 0, len(addrs))
	for _, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		s.coordConns = append(s.coordConns, conn)
		s.coordClients = append(s.coordClients, pb.NewCoordinatorClient(conn))
	}
}

func (s *Server) closeCoordinatorsLocked() {
	for _, conn := range s.coordConns {
		_ = conn.Close()
	}
	s.coordConns = nil
	s.coordClients = nil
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
	s.coordMu.Lock()
	clients := append([]pb.CoordinatorClient(nil), s.coordClients...)
	s.coordMu.Unlock()
	for _, client := range clients {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		ack, err := client.QueryTxn(ctx, &pb.TxnAccount{TxnId: txn, Account: account})
		cancel()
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
