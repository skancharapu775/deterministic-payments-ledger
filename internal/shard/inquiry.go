package shard

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// prepareInquiryAfter is well above a normal prepared-lock hold. Inquiry is
// only for a coordinator that disappeared; the live path commits or aborts
// long before this timeout.
const prepareInquiryAfter = time.Second

const (
	prepareInquiryBackoffMin = 200 * time.Millisecond
	prepareInquiryBackoffMax = 2 * time.Second
)

// SetCoordinators tells a 2PC shard where to ask about a prepared lock.
// Connections are opened once and reused. A new connection per inquiry
// exhausts local ports under load.
func (s *Server) SetCoordinators(addrs []string) {
	s.coordMu.Lock()
	defer s.coordMu.Unlock()
	s.closeCoordinatorsLocked()
	s.coordAddrs = append([]string(nil), addrs...)
	s.coordIDs = make([]string, 0, len(addrs))
	s.coordClients = make([]pb.CoordinatorClient, 0, len(addrs))
	s.coordConns = make([]*grpc.ClientConn, 0, len(addrs))
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		s.coordIDs = append(s.coordIDs, fmt.Sprintf("c%d", i))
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
	s.coordIDs = nil
}

// watchPrepared asks the coordinator after a timeout if this prepare still
// has no outcome. The lock stays held until Commit or Abort arrives.
// At most one watcher runs per transaction.
func (s *Server) watchPrepared(txn, account string) {
	if len(s.coordAddrs) == 0 {
		return
	}
	s.watchMu.Lock()
	if s.watching == nil {
		s.watching = map[string]chan struct{}{}
	}
	if _, ok := s.watching[txn]; ok {
		s.watchMu.Unlock()
		return
	}
	done := make(chan struct{})
	s.watching[txn] = done
	s.watchMu.Unlock()
	go func() {
		defer s.unwatch(txn, done)
		timer := time.NewTimer(prepareInquiryAfter)
		defer timer.Stop()
		select {
		case <-s.stop:
			return
		case <-done:
			return
		case <-timer.C:
		}
		backoff := prepareInquiryBackoffMin
		for {
			select {
			case <-s.stop:
				return
			case <-done:
				return
			default:
			}
			decision, ok := s.askCoordinator(txn, account)
			if !ok || decision == "unknown" {
				timer := time.NewTimer(backoff)
				select {
				case <-s.stop:
					timer.Stop()
					return
				case <-done:
					timer.Stop()
					return
				case <-timer.C:
				}
				backoff *= 2
				if backoff > prepareInquiryBackoffMax {
					backoff = prepareInquiryBackoffMax
				}
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			if decision == "commit" {
				_, _ = s.Commit(ctx, &pb.TxnAccount{TxnId: txn, Account: account})
			} else if decision == "abort" {
				_, _ = s.Abort(ctx, &pb.TxnAccount{TxnId: txn, Account: account})
			}
			cancel()
			return
		}
	}()
}

func (s *Server) unwatch(txn string, done chan struct{}) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	if s.watching[txn] == done {
		delete(s.watching, txn)
	}
}

// stopWatch ends the inquiry for txn after Commit or Abort arrives.
func (s *Server) stopWatch(txn string) {
	s.watchMu.Lock()
	done, ok := s.watching[txn]
	if ok {
		delete(s.watching, txn)
	}
	s.watchMu.Unlock()
	if ok {
		close(done)
	}
}

func txnOwner(txn string) string {
	for i := len(txn) - 1; i >= 0; i-- {
		if txn[i] == '-' {
			if i == 0 {
				return ""
			}
			return txn[:i]
		}
	}
	return ""
}

func (s *Server) askCoordinator(txn, account string) (string, bool) {
	s.coordMu.Lock()
	clients := append([]pb.CoordinatorClient(nil), s.coordClients...)
	ids := append([]string(nil), s.coordIDs...)
	s.coordMu.Unlock()
	owner := txnOwner(txn)
	askedOwner := false
	sawUnknown := false
	for i, client := range clients {
		id := ""
		if i < len(ids) {
			id = ids[i]
		}
		if owner != "" && id != "" && id != owner {
			continue
		}
		if owner != "" && id == owner {
			askedOwner = true
		}
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		ack, err := client.QueryTxn(ctx, &pb.TxnAccount{TxnId: txn, Account: account})
		cancel()
		if err != nil || ack == nil {
			continue
		}
		if ack.GetReason() == "unknown" {
			// A non-owner does not know this transaction. Keep looking.
			sawUnknown = true
			continue
		}
		if ack.GetOk() {
			return "commit", true
		}
		return "abort", true
	}
	if owner != "" && !askedOwner {
		return "", false
	}
	if sawUnknown {
		return "unknown", true
	}
	return "", false
}
