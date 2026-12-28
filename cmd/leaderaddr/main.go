// Command leaderaddr prints the current Raft sequencer leader address.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

func main() {
	addrsFlag := flag.String("addrs", "127.0.0.1:50081,127.0.0.1:50082,127.0.0.1:50083", "sequencer addresses")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, addr := range strings.Split(*addrsFlag, ",") {
		addr = strings.TrimSpace(addr)
		if addr == "" {
			continue
		}
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		info, err := pb.NewSequencerClient(conn).Leader(ctx, &pb.Empty{})
		_ = conn.Close()
		if err != nil || info.GetAddr() == "" {
			continue
		}
		fmt.Println(info.GetAddr())
		return
	}
	fmt.Fprintln(os.Stderr, "leaderaddr: no leader")
	os.Exit(1)
}
