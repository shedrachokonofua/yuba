package ledger

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var (
	ErrNotFound    = errors.New("ledger object not found")
	ErrCASConflict = errors.New("compare-and-swap conflict (HTTP 412)")
	ErrLeaseHeld   = errors.New("stack lease currently held")
	ErrStaleFence  = errors.New("stale fencing token")
)

// Store abstracts S3 conditional-write operations for the split ledger.
type Store interface {
	// Head operations (CAS via ETag).
	GetHead(ctx context.Context, stack string) (head *Head, etag string, err error)
	PutHeadCAS(ctx context.Context, stack string, head *Head, expectedETag string) (newETag string, err error)

	// Fenced lease operations.
	GetLease(ctx context.Context, stack string) (lease *Lease, etag string, err error)
	AcquireLease(ctx context.Context, stack string, runID string, holder Actor, ttl time.Duration) (lease *Lease, etag string, err error)
	RenewLease(ctx context.Context, stack string, lease *Lease, etag string, ttl time.Duration) (newETag string, err error)
	ReleaseLease(ctx context.Context, stack string, expectedFence uint64) error

	// Immutable run audit records (If-None-Match: *).
	PutRunRecord(ctx context.Context, stack string, rec *RunRecord) error
	ListRuns(ctx context.Context, stack string, limit int) ([]RunRecord, error)

	// State object fingerprint (HEAD VersionId or ETag without downloading state).
	HeadObjectFingerprint(ctx context.Context, bucket, key string) (string, error)

	// ProbeCAS proves the S3 backend enforces If-Match / If-None-Match (expects 412).
	ProbeCAS(ctx context.Context) error
}

// WriteHeadFenced enforces monotonic fencing before performing a CAS PutHead.
func WriteHeadFenced(ctx context.Context, s Store, stack string, fence uint64, mutate func(*Head) error) (*Head, string, error) {
	head, etag, err := s.GetHead(ctx, stack)
	if errors.Is(err, ErrNotFound) {
		head = &Head{Stack: stack, Resources: map[string]ResourceProvenance{}}
		etag = ""
	} else if err != nil {
		return nil, "", err
	}
	if fence > 0 && fence < head.LastFence {
		return nil, "", fmt.Errorf("%w: caller fence %d < ledger fence %d", ErrStaleFence, fence, head.LastFence)
	}
	if fence > head.LastFence {
		head.LastFence = fence
	}
	if head.Resources == nil {
		head.Resources = map[string]ResourceProvenance{}
	}
	if err := mutate(head); err != nil {
		return nil, "", err
	}
	newETag, err := s.PutHeadCAS(ctx, stack, head, etag)
	if err != nil {
		return nil, "", err
	}
	return head, newETag, nil
}
