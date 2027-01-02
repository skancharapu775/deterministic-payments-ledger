module github.com/skancharapu775/deterministic-payments-ledger

go 1.26.0

require (
	github.com/HdrHistogram/hdrhistogram-go v1.4.0
	go.etcd.io/raft/v3 v3.7.0
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

replace go.etcd.io/raft/v3 => ./third_party/raft

require (
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
)
