package archive

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"testing"

	"github.com/minio/minio-go/v7"
)

type streamTestClient struct {
	S3Client
	open func(context.Context, string, string) (io.ReadCloser, error)
}

func (c streamTestClient) GetObject(ctx context.Context, bucket, key string, _ minio.GetObjectOptions) (io.ReadCloser, error) {
	return c.open(ctx, bucket, key)
}

type delayedArchiveStream struct {
	readErr error
	reads   int
	closed  bool
}

func (s *delayedArchiveStream) Read([]byte) (int, error) {
	s.reads++
	return 0, s.readErr
}

func (s *delayedArchiveStream) Close() error {
	s.closed = true
	return nil
}

func TestS3StoreOpenHandlesDelayedReadErrors(t *testing.T) {
	for _, tc := range []struct {
		code string
		want error
	}{
		{code: minio.NoSuchKey, want: fs.ErrNotExist},
		{code: minio.AccessDenied, want: minio.ErrorResponse{Code: minio.AccessDenied}},
	} {
		t.Run(tc.code, func(t *testing.T) {
			body := &delayedArchiveStream{readErr: minio.ErrorResponse{Code: tc.code}}
			ctx := context.Background()
			client := streamTestClient{open: func(callCtx context.Context, bucket, key string) (io.ReadCloser, error) {
				if callCtx != ctx || bucket != "audit" || key != "exports/a" {
					t.Fatalf("unexpected archive scope: %v, %q, %q", callCtx, bucket, key)
				}
				return body, nil
			}}
			store := NewS3StoreWithClient(client, "audit")
			stream, err := store.Open(ctx, "/exports/a")
			if err != nil || body.reads != 0 {
				t.Fatalf("Open eagerly read the lazy S3 stream: reads=%d err=%v", body.reads, err)
			}
			var buffer [1]byte
			if n, err := stream.Read(buffer[:]); n != 0 || !errors.Is(err, tc.want) {
				t.Errorf("stream Read = %d, %v, want %v", n, err, tc.want)
			}
			if err := stream.Close(); err != nil || !body.closed {
				t.Errorf("stream Close did not close S3 body: %v", err)
			}
		})
	}
}

func TestS3StoreOpenChecksPreCancelledContextAndEmptyKey(t *testing.T) {
	client := streamTestClient{open: func(context.Context, string, string) (io.ReadCloser, error) {
		t.Fatal("invalid Open reached S3")
		return nil, nil
	}}
	store := NewS3StoreWithClient(client, "audit")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if stream, err := store.Open(ctx, "exports/a"); stream != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Open stream = %v, %v", stream, err)
	}
	if stream, err := store.Open(context.Background(), "/"); stream != nil || err == nil {
		t.Fatalf("empty-key Open stream = %v, %v", stream, err)
	}
}
