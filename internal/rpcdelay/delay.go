// Package rpcdelay injects a fixed sleep before outbound RPCs.
// macOS has no tc netem, so benchmarks use this to simulate network delay.
package rpcdelay

import (
	"context"
	"time"

	"google.golang.org/grpc"
)

// DialOptions returns client interceptors that sleep d before each unary RPC
// and before each stream RPC. A zero delay returns no options.
// Stream sends after the RPC starts are not delayed again; the configured
// value is the per-RPC injection.
func DialOptions(d time.Duration) []grpc.DialOption {
	if d <= 0 {
		return nil
	}
	return []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(unary(d)),
		grpc.WithChainStreamInterceptor(stream(d)),
	}
}

func unary(d time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := sleep(ctx, d); err != nil {
			return err
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func stream(d time.Duration) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if err := sleep(ctx, d); err != nil {
			return nil, err
		}
		return streamer(ctx, desc, cc, method, opts...)
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
