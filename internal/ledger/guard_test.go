package ledger

import (
	"context"
	"errors"
	"testing"
	"time"
)

type renewFault struct {
	Store
	attempts int
	first    error
	stuck    bool
}

func (f *renewFault) RenewLease(ctx context.Context, key string, l *Lease, tag string, ttl time.Duration) (string, error) {
	f.attempts++
	if f.stuck {
		<-ctx.Done()
		return "", ctx.Err()
	}
	if f.attempts == 1 {
		return "", f.first
	}
	return "", ErrCASConflict
}
func TestHeartbeatLossStopsRun(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		stuck bool
		want  int
	}{
		{"fenced", ErrCASConflict, false, 1}, {"retry", errors.New("temporary"), false, 2}, {"stuck", nil, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &renewFault{Store: NewMemoryStore(), first: tc.err, stuck: tc.stuck}
			ttl := 300 * time.Millisecond
			l, tag, err := f.AcquireLease(context.Background(), "app", "a", Actor{}, ttl)
			if err != nil {
				t.Fatal(err)
			}
			g := Keep(context.Background(), f, l, tag, ttl)
			defer g.Close()
			select {
			case <-g.Context.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("engine not cancelled")
			}
			if !errors.Is(context.Cause(g.Context), ErrLeaseLost) || f.attempts != tc.want {
				t.Fatalf("cause %v attempts %d", context.Cause(g.Context), f.attempts)
			}
		})
	}
}
