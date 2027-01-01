// Package env is the clock, randomness, transport and disk a component
// receives at construction. Production fills it with the real implementations
// in this package. Simulation fills it from sim/, which production binaries
// never import.
package env

import "time"

// Clock is the time source for one component.
type Clock interface {
	Now() time.Time
	Since(t time.Time) time.Duration
	NewTimer(d time.Duration) Timer
	NewTicker(d time.Duration) Ticker
	Sleep(d time.Duration)
}

// Timer is one shot from Clock.NewTimer.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// Ticker is the repeating timer from Clock.NewTicker.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

// Rand is a private random source. Callers that share one Rand across
// goroutines must use a locked implementation.
type Rand interface {
	Float64() float64
	IntN(n int) int
}

// Transport sends one opaque message to a peer. Production Raft transport
// starts the RPC and returns; the 200ms timeout lives inside the send.
type Transport interface {
	Send(to uint64, payload []byte)
}

// Disk is the durable log surface used when a driver must persist and, in
// simulation, crash. Production Raft storage still goes through raftstore.
type Disk interface {
	Close() error
}

// Env is the single environment a component receives at construction.
type Env struct {
	Clock     Clock
	Rand      Rand
	Transport Transport
	Disk      Disk
}

// Production returns the real clock and a locked RNG seeded from seed.
// Transport and Disk stay nil until the caller attaches them.
func Production(seed uint64) Env {
	return Env{
		Clock: RealClock{},
		Rand:  NewLockedRand(seed),
	}
}

// Seed mixes a node identity with a start time for a production RNG.
func Seed(id uint64, start time.Time) uint64 {
	return id ^ uint64(start.UnixNano()) ^ 0x9e3779b97f4a7c15
}
