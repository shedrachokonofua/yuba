package ledger

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/shedrachokonofua/yuba/internal/config"
)

type S3Store struct {
	client *s3.Client
	bucket string
	prefix string
	repoID string
	kmsKey string
}

func NewS3Store(ctx context.Context, cfg config.LedgerConfig, repoID string) (*S3Store, error) {
	var opts []func(*awsconfig.LoadOptions) error
	if cfg.Region != "" {
		opts = append(opts, awsconfig.WithRegion(cfg.Region))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
			o.UsePathStyle = true
		}
	})
	return &S3Store{
		client: client,
		bucket: cfg.Bucket,
		prefix: strings.Trim(cfg.Prefix, "/"),
		repoID: repoID,
		kmsKey: cfg.SSEKMSKeyID,
	}, nil
}

func (s *S3Store) key(stack, rel string) string {
	parts := []string{}
	if s.prefix != "" {
		parts = append(parts, s.prefix)
	}
	parts = append(parts, s.repoID, stack, rel)
	return path.Join(parts...)
}

func (s *S3Store) putInput(key string, body []byte) *s3.PutObjectInput {
	in := &s3.PutObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(body),
		ContentType: aws.String("application/json"),
	}
	if s.kmsKey != "" {
		in.ServerSideEncryption = types.ServerSideEncryptionAwsKms
		in.SSEKMSKeyId = aws.String(s.kmsKey)
	}
	return in
}

func isNotFound(err error) bool {
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		c := apiErr.ErrorCode()
		return c == "NoSuchKey" || c == "NotFound" || c == "404"
	}
	return false
}

func isPreconditionFailed(err error) bool {
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		code := respErr.HTTPStatusCode()
		return code == http.StatusPreconditionFailed || code == http.StatusConflict
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		c := apiErr.ErrorCode()
		return c == "PreconditionFailed" || c == "ConditionalRequestConflict"
	}
	return false
}

func (s *S3Store) GetHead(ctx context.Context, stack string) (*Head, string, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.key(stack, "head.json")),
	})
	if err != nil {
		if isNotFound(err) {
			return nil, "", ErrNotFound
		}
		return nil, "", err
	}
	defer out.Body.Close()
	raw, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, "", err
	}
	var h Head
	if err := json.Unmarshal(raw, &h); err != nil {
		return nil, "", err
	}
	return &h, aws.ToString(out.ETag), nil
}

func (s *S3Store) PutHeadCAS(ctx context.Context, stack string, head *Head, expectedETag string) (string, error) {
	head.RepoID = s.repoID
	head.Stack = stack
	raw, err := json.MarshalIndent(head, "", "  ")
	if err != nil {
		return "", err
	}
	in := s.putInput(s.key(stack, "head.json"), raw)
	if expectedETag == "" {
		in.IfNoneMatch = aws.String("*")
	} else {
		in.IfMatch = aws.String(expectedETag)
	}
	out, err := s.client.PutObject(ctx, in)
	if err != nil {
		if isPreconditionFailed(err) {
			return "", ErrCASConflict
		}
		return "", err
	}
	return aws.ToString(out.ETag), nil
}

func (s *S3Store) GetLease(ctx context.Context, stack string) (*Lease, string, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.key(stack, "lease.json")),
	})
	if err != nil {
		if isNotFound(err) {
			return nil, "", ErrNotFound
		}
		return nil, "", err
	}
	defer out.Body.Close()
	raw, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, "", err
	}
	var l Lease
	if err := json.Unmarshal(raw, &l); err != nil {
		return nil, "", err
	}
	return &l, aws.ToString(out.ETag), nil
}

func (s *S3Store) AcquireLease(ctx context.Context, stack string, runID string, holder Actor, ttl time.Duration) (*Lease, string, error) {
	now := time.Now().UTC()
	var prevFence uint64
	if head, _, err := s.GetHead(ctx, stack); err == nil {
		prevFence = head.LastFence
	} else if !errors.Is(err, ErrNotFound) {
		return nil, "", err
	}

	existing, etag, err := s.GetLease(ctx, stack)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, "", err
	}
	if existing != nil {
		if existing.Fence > prevFence {
			prevFence = existing.Fence
		}
		if now.Before(existing.ExpiresAt) {
			return existing, etag, fmt.Errorf("%w by %s/%s (run %s, expires in %s)",
				ErrLeaseHeld, existing.Holder.Host, existing.Holder.Worktree, existing.RunID,
				existing.ExpiresAt.Sub(now).Round(time.Second))
		}
	}

	next := &Lease{
		Stack:     stack,
		RunID:     runID,
		Fence:     prevFence + 1,
		Holder:    holder,
		Acquired:  now,
		ExpiresAt: now.Add(ttl),
	}
	raw, err := json.MarshalIndent(next, "", "  ")
	if err != nil {
		return nil, "", err
	}
	in := s.putInput(s.key(stack, "lease.json"), raw)
	if existing == nil {
		in.IfNoneMatch = aws.String("*")
	} else {
		in.IfMatch = aws.String(etag)
	}
	out, err := s.client.PutObject(ctx, in)
	if err != nil {
		if isPreconditionFailed(err) {
			return nil, "", ErrLeaseHeld
		}
		return nil, "", err
	}
	return next, aws.ToString(out.ETag), nil
}

func (s *S3Store) RenewLease(ctx context.Context, stack string, lease *Lease, etag string, ttl time.Duration) (string, error) {
	if !time.Now().Before(lease.ExpiresAt) {
		return "", ErrStaleFence
	}
	renewed := *lease
	renewed.ExpiresAt = time.Now().UTC().Add(ttl)
	raw, err := json.MarshalIndent(&renewed, "", "  ")
	if err != nil {
		return "", err
	}
	in := s.putInput(s.key(stack, "lease.json"), raw)
	in.IfMatch = aws.String(etag)
	out, err := s.client.PutObject(ctx, in)
	if err != nil {
		if isPreconditionFailed(err) {
			return "", ErrCASConflict
		}
		return "", err
	}
	lease.ExpiresAt = renewed.ExpiresAt
	return aws.ToString(out.ETag), nil
}

func (s *S3Store) ReleaseLease(ctx context.Context, stack string, expectedFence uint64) error {
	existing, etag, err := s.GetLease(ctx, stack)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if existing.Fence != expectedFence {
		return fmt.Errorf("%w: lease fence %d != expected %d", ErrStaleFence, existing.Fence, expectedFence)
	}
	// Release via fenced PutObject tombstone (ExpiresAt=epoch) rather than DeleteObject so
	// yuba works cleanly on delete-protected Terraform/OpenTofu S3 buckets (Deny s3:DeleteObject)
	// and strictly preserves the highest fence counter even before head.json exists.
	existing.ExpiresAt = time.Unix(0, 0).UTC()
	raw, err := json.MarshalIndent(existing, "", "  ")
	if err != nil {
		return err
	}
	in := s.putInput(s.key(stack, "lease.json"), raw)
	in.IfMatch = aws.String(etag)
	_, err = s.client.PutObject(ctx, in)
	if isPreconditionFailed(err) {
		return ErrStaleFence
	}
	return err
}

func (s *S3Store) PutRunRecord(ctx context.Context, stack string, rec *RunRecord) error {
	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	in := s.putInput(s.key(stack, path.Join("runs", rec.RunID+".json")), raw)
	in.IfNoneMatch = aws.String("*")
	_, err = s.client.PutObject(ctx, in)
	if err != nil && isPreconditionFailed(err) {
		return ErrCASConflict
	}
	return err
}

func (s *S3Store) GetRunRecord(ctx context.Context, stack, id string) (*RunRecord, error) {
	g, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.key(stack, path.Join("runs", id+".json")))})
	if err != nil {
		return nil, err
	}
	defer g.Body.Close()
	var rec RunRecord
	if err := json.NewDecoder(g.Body).Decode(&rec); err != nil {
		return nil, err
	}
	return &rec, nil
}
func (s *S3Store) ListRuns(ctx context.Context, stack string, limit int) ([]RunRecord, error) {
	pref := s.key(stack, "runs") + "/"
	pages := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String(pref),
	})
	var objs []types.Object
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		objs = append(objs, page.Contents...)
	}
	sort.Slice(objs, func(i, j int) bool {
		return aws.ToTime(objs[i].LastModified).After(aws.ToTime(objs[j].LastModified))
	})
	if limit > 0 && len(objs) > limit {
		objs = objs[:limit]
	}
	recs := make([]RunRecord, 0, len(objs))
	for _, o := range objs {
		g, err := s.client.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(s.bucket),
			Key:    o.Key,
		})
		if err != nil {
			return nil, fmt.Errorf("read run record: %w", err)
		}
		raw, readErr := io.ReadAll(g.Body)
		_ = g.Body.Close()
		var r RunRecord
		if readErr != nil {
			return nil, readErr
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			return nil, fmt.Errorf("decode run record: %w", err)
		}
		recs = append(recs, r)
	}
	return recs, nil
}

func (s *S3Store) HeadObjectFingerprint(ctx context.Context, bucket, key string) (string, error) {
	if bucket == "" {
		bucket = s.bucket
	}
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFound(err) {
			return "", ErrNotFound
		}
		return "", err
	}
	if vid := aws.ToString(out.VersionId); vid != "" && vid != "null" {
		return "vid:" + vid, nil
	}
	return "etag:" + strings.Trim(aws.ToString(out.ETag), `"`), nil
}

// ProbeCAS proves that the S3 endpoint honors If-None-Match and If-Match conditional writes
// without requiring s3:DeleteObject (compatible with delete-protected state buckets).
func (s *S3Store) ProbeCAS(ctx context.Context) error {
	probeKey := path.Join(s.prefix, s.repoID, "_doctor", "cas-probe.json")

	// 1. Ensure probe object exists (If-None-Match:* either creates it or returns 412).
	var liveETag string
	in1 := s.putInput(probeKey, []byte(`{"probe":1}`))
	in1.IfNoneMatch = aws.String("*")
	if out1, err := s.client.PutObject(ctx, in1); err == nil {
		liveETag = aws.ToString(out1.ETag)
	} else if !isPreconditionFailed(err) {
		return fmt.Errorf("initial If-None-Match probe failed: %w", err)
	}

	// 2. Duplicate If-None-Match:* MUST fail with 412.
	in2 := s.putInput(probeKey, []byte(`{"probe":2}`))
	in2.IfNoneMatch = aws.String("*")
	if _, err := s.client.PutObject(ctx, in2); err == nil {
		return errors.New("S3 backend accepted duplicate If-None-Match:* write (CAS NOT supported!)")
	} else if !isPreconditionFailed(err) {
		return fmt.Errorf("unexpected error during CAS probe: %w", err)
	}

	// 3. Wrong If-Match ETag MUST fail with 412.
	in3 := s.putInput(probeKey, []byte(`{"probe":3}`))
	in3.IfMatch = aws.String(`"00000000000000000000000000000000"`)
	if _, err := s.client.PutObject(ctx, in3); err == nil {
		return errors.New("S3 backend ignored bogus If-Match ETag (CAS NOT supported!)")
	} else if !isPreconditionFailed(err) {
		return fmt.Errorf("unexpected error during If-Match probe: %w", err)
	}

	// 4. Matching If-Match ETag MUST succeed (proves CAS overwrite works without DeleteObject).
	if liveETag == "" {
		head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket: aws.String(s.bucket),
			Key:    aws.String(probeKey),
		})
		if err != nil {
			return fmt.Errorf("head CAS probe object: %w", err)
		}
		liveETag = aws.ToString(head.ETag)
	}
	in4 := s.putInput(probeKey, []byte(fmt.Sprintf(`{"probe":%d}`, time.Now().Unix())))
	in4.IfMatch = aws.String(liveETag)
	if _, err := s.client.PutObject(ctx, in4); err != nil {
		return fmt.Errorf("matching If-Match overwrite failed: %w", err)
	}
	return nil
}
