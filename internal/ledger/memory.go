package ledger

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"
)

// MemoryStore is an in-memory CAS Store used for deterministic unit testing.
type MemoryStore struct {
	mu           sync.Mutex
	seq          uint64
	heads        map[string]memEntry
	leases       map[string]memEntry
	runs         map[string]map[string][]byte
	fingerprints map[string]string
}

type memEntry struct {
	data []byte
	etag string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		heads:        map[string]memEntry{},
		leases:       map[string]memEntry{},
		runs:         map[string]map[string][]byte{},
		fingerprints: map[string]string{},
	}
}

func (m *MemoryStore) nextETag() string {
	m.seq++
	return fmt.Sprintf(`"mem-%d"`, m.seq)
}

func (m *MemoryStore) SetFingerprint(bucket, key, fp string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fingerprints[bucket+"/"+key] = fp
}

func (m *MemoryStore) GetHead(_ context.Context, stack string) (*Head, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.heads[stack]
	if !ok {
		return nil, "", ErrNotFound
	}
	var h Head
	if err := json.Unmarshal(e.data, &h); err != nil {
		return nil, "", err
	}
	return &h, e.etag, nil
}

func (m *MemoryStore) PutHeadCAS(_ context.Context, stack string, head *Head, expectedETag string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, exists := m.heads[stack]
	if expectedETag == "" && exists {
		return "", ErrCASConflict
	}
	if expectedETag != "" && (!exists || cur.etag != expectedETag) {
		return "", ErrCASConflict
	}
	b, err := json.Marshal(head)
	if err != nil {
		return "", err
	}
	etag := m.nextETag()
	m.heads[stack] = memEntry{data: b, etag: etag}
	return etag, nil
}

func (m *MemoryStore) GetLease(_ context.Context, stack string) (*Lease, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.leases[stack]
	if !ok {
		return nil, "", ErrNotFound
	}
	var l Lease
	if err := json.Unmarshal(e.data, &l); err != nil {
		return nil, "", err
	}
	return &l, e.etag, nil
}

func (m *MemoryStore) AcquireLease(_ context.Context, stack, runID string, holder Actor, ttl time.Duration) (*Lease, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	var prevFence uint64
	if he, ok := m.heads[stack]; ok {
		var h Head
		_ = json.Unmarshal(he.data, &h)
		prevFence = h.LastFence
	}
	if le, ok := m.leases[stack]; ok {
		var cur Lease
		_ = json.Unmarshal(le.data, &cur)
		if cur.Fence > prevFence {
			prevFence = cur.Fence
		}
		if now.Before(cur.ExpiresAt) {
			return &cur, le.etag, ErrLeaseHeld
		}
	}
	l := &Lease{
		Stack:     stack,
		RunID:     runID,
		Fence:     prevFence + 1,
		Holder:    holder,
		Acquired:  now,
		ExpiresAt: now.Add(ttl),
	}
	b, _ := json.Marshal(l)
	etag := m.nextETag()
	m.leases[stack] = memEntry{data: b, etag: etag}
	return l, etag, nil
}

func (m *MemoryStore) RenewLease(_ context.Context, stack string, lease *Lease, etag string, ttl time.Duration) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.leases[stack]
	if !ok || cur.etag != etag {
		return "", ErrCASConflict
	}
	if !time.Now().Before(lease.ExpiresAt) {
		return "", ErrStaleFence
	}
	lease.ExpiresAt = time.Now().UTC().Add(ttl)
	b, _ := json.Marshal(lease)
	newETag := m.nextETag()
	m.leases[stack] = memEntry{data: b, etag: newETag}
	return newETag, nil
}

func (m *MemoryStore) ReleaseLease(_ context.Context, stack string, expectedFence uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.leases[stack]
	if !ok {
		return nil
	}
	var l Lease
	_ = json.Unmarshal(cur.data, &l)
	if l.Fence != expectedFence {
		return ErrStaleFence
	}
	l.ExpiresAt = time.Unix(0, 0).UTC()
	b, _ := json.Marshal(&l)
	m.leases[stack] = memEntry{data: b, etag: m.nextETag()}
	return nil
}

func (m *MemoryStore) PutRunRecord(_ context.Context, stack string, rec *RunRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.runs[stack] == nil {
		m.runs[stack] = map[string][]byte{}
	}
	if _, exists := m.runs[stack][rec.RunID]; exists {
		return ErrCASConflict
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	m.runs[stack][rec.RunID] = b
	return nil
}

func (m *MemoryStore) ListRuns(_ context.Context, stack string, limit int) ([]RunRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var recs []RunRecord
	for _, b := range m.runs[stack] {
		var r RunRecord
		if json.Unmarshal(b, &r) == nil {
			recs = append(recs, r)
		}
	}
	sort.Slice(recs, func(i, j int) bool {
		return recs[i].FinishedAt.After(recs[j].FinishedAt)
	})
	if limit > 0 && len(recs) > limit {
		recs = recs[:limit]
	}
	return recs, nil
}

func (m *MemoryStore) HeadObjectFingerprint(_ context.Context, bucket, key string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fp, ok := m.fingerprints[bucket+"/"+key]
	if !ok {
		return "", ErrNotFound
	}
	return fp, nil
}

func (m *MemoryStore) ProbeCAS(_ context.Context) error { return nil }

func (m *MemoryStore) GetRunRecord(_ context.Context, stack, id string) (*RunRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.runs[stack][id]
	if !ok {
		return nil, ErrNotFound
	}
	var rec RunRecord
	err := json.Unmarshal(b, &rec)
	return &rec, err
}
