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
type Guard struct {
	Context context.Context
	Lease   Lease
	store   Store
	stop    context.CancelCauseFunc
	done    chan struct{}
}

func Keep(ctx context.Context, s Store, l *Lease, tag string, ttl time.Duration) *Guard {
	run, stop := context.WithCancelCause(ctx)
	g := &Guard{Context: run, Lease: *l, store: s, stop: stop, done: make(chan struct{})}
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
		case <-g.Context.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if !time.Now().Before(deadline) {
			g.stop(ErrLeaseLost)
			return
		}
		ctx, cancel := context.WithDeadline(g.Context, deadline)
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
	l, _, err := g.store.GetLease(g.Context, g.Lease.Stack)
	if err != nil {
		return fmt.Errorf("verify lease: %w", err)
	}
	if l == nil || l.RunID != g.Lease.RunID || l.Fence != g.Lease.Fence || !time.Now().Before(l.ExpiresAt) {
		return ErrLeaseLost
	}
	return context.Cause(g.Context)
}

func (g *Guard) Close() error {
	g.stop(context.Canceled)
	<-g.done
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return g.store.ReleaseLease(ctx, g.Lease.Stack, g.Lease.Fence)
}
