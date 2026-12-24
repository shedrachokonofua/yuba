package ledger

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var ErrLeaseLost = errors.New("lease ownership lost")

// Guard owns a lease from acquisition through finalization. Only the heartbeat
// goroutine mutates its private lease copy. Shutdown joins it before releasing.
//
// Context stops the engine on cancellation or lease loss. Lease ownership
// outlives a cancellation, so a host recovery can still record its outcome.
type Guard struct {
	Context context.Context
	owned   context.Context
	Lease   Lease
	store   Store
	stop    context.CancelCauseFunc
	done    chan struct{}
}

func Keep(ctx context.Context, s Store, l *Lease, tag string, ttl time.Duration) *Guard {
	run, stopRun := context.WithCancelCause(ctx)
	owned, release := context.WithCancelCause(context.WithoutCancel(ctx))
	stop := func(cause error) {
		stopRun(cause)
		release(cause)
	}
	g := &Guard{Context: run, owned: owned, Lease: *l, store: s, stop: stop, done: make(chan struct{})}
	go g.heartbeat(*l, tag, ttl)
	return g
}

func (g *Guard) heartbeat(l Lease, tag string, ttl time.Duration) {
	defer close(g.done)
	delay := ttl / 3
	for {
		// Bound retries by the last confirmed expiry, including a stuck RPC.
		deadline := l.ExpiresAt.Add(-ttl / 10)
		timer := time.NewTimer(min(delay, time.Until(deadline)))
		select {
		case <-g.owned.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if !time.Now().Before(deadline) {
			g.stop(ErrLeaseLost)
			return
		}
		ctx, cancel := context.WithDeadline(g.owned, deadline)
		next := l
		etag, err := g.store.RenewLease(ctx, l.Stack, &next, tag, ttl)
		cancel()
		if !time.Now().Before(deadline) || errors.Is(err, ErrCASConflict) || errors.Is(err, ErrStaleFence) {
			g.stop(ErrLeaseLost)
			return
		}
		if err != nil {
			delay = min(ttl/12, time.Second)
			continue
		}
		l, tag, delay = next, etag, ttl/3
	}
}

func (g *Guard) Check() error {
	if err := context.Cause(g.Context); err != nil {
		return err
	}
	if _, err := g.Owned(); err != nil {
		return err
	}
	return context.Cause(g.Context)
}

// Owned verifies the lease even after the run was cancelled. Use its context
// only to record what already happened, never to start another effect.
func (g *Guard) Owned() (context.Context, error) {
	if err := context.Cause(g.owned); err != nil {
		return nil, err
	}
	l, _, err := g.store.GetLease(g.owned, g.Lease.Stack)
	if err != nil {
		return nil, fmt.Errorf("verify lease: %w", err)
	}
	if l == nil || l.RunID != g.Lease.RunID || l.Fence != g.Lease.Fence || !time.Now().Before(l.ExpiresAt) {
		return nil, ErrLeaseLost
	}
	return g.owned, context.Cause(g.owned)
}

func (g *Guard) Close() error {
	g.stop(context.Canceled)
	<-g.done
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return g.store.ReleaseLease(ctx, g.Lease.Stack, g.Lease.Fence)
}
