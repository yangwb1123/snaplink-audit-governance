package archive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

type boundedArchiveReadback struct {
	io.ReadCloser
	readErr   error
	closeErr  error
	readBytes int
	closed    bool
}

func (r *boundedArchiveReadback) Read(p []byte) (int, error) {
	if len(p) > archiveCompareBytes {
		return 0, fmt.Errorf("read-back buffer %d exceeds %d", len(p), archiveCompareBytes)
	}
	n, err := r.ReadCloser.Read(p)
	r.readBytes += n
	if n == len(p) && r.readErr != nil {
		return n, r.readErr
	}
	return n, err
}

func (r *boundedArchiveReadback) Close() error {
	r.closed = true
	return errors.Join(r.ReadCloser.Close(), r.closeErr)
}

func TestS3StorePutStreamMatchesExactBytesAndKeepsCompliance(t *testing.T) {
	ctx := context.Background()
	client := lockedFakeS3()
	var readback *boundedArchiveReadback
	opts := streamTestClient{S3Client: client, open: func(ctx context.Context, bucket, key string) (io.ReadCloser, error) {
		object, err := client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
		if err != nil {
			return nil, err
		}
		readback = &boundedArchiveReadback{ReadCloser: object}
		return readback, nil
	}}
	retainFor := 90 * 24 * time.Hour
	archive, err := NewS3StoreWithRetention(opts, "worm-audit", retainFor)
	if err != nil {
		t.Fatal(err)
	}
	key := "exports/stream"
	payload := bytes.Repeat([]byte("sealed-evidence-"), archiveCompareBytes/4)
	size := int64(len(payload))
	before := time.Now().Add(retainFor)
	for range 2 {
		if err := archive.PutStream(ctx, key, bytes.NewReader(payload), size); err != nil {
			t.Fatal(err)
		}
		if readback == nil || !readback.closed || readback.readBytes != len(payload) {
			t.Fatalf("closed and exact read-back expected, got %+v", readback)
		}
	}
	after := time.Now().Add(retainFor)
	if client.putCalls != 1 || !bytes.Equal(client.objects[key], payload) {
		t.Fatal("byte-identical retry did not preserve a single write and the original bytes")
	}
	lease := client.putOpts[0]
	if lease.Mode != minio.Compliance || lease.RetainUntilDate.Before(before) || lease.RetainUntilDate.After(after) {
		t.Fatalf("streamed upload did not carry configured COMPLIANCE retention: %+v", lease)
	}

	for _, existing := range [][]byte{
		append(append([]byte(nil), payload...), 'x'),
		payload[:len(payload)-1],
		append(append([]byte(nil), payload[:len(payload)-1]...), 'x'),
	} {
		client.objects[key] = existing
		if err := archive.PutStream(ctx, key, bytes.NewReader(payload), size); !errors.Is(err, ErrObjectConflict) {
			t.Fatalf("mismatched object size %d returned %v, want conflict", len(existing), err)
		}
		if readback == nil || !readback.closed || readback.readBytes > len(payload)+1 || client.putCalls != 1 || !bytes.Equal(client.objects[key], existing) {
			t.Fatal("conflict read-back exceeded its bound or modified the existing object")
		}
	}
}

func TestS3StorePutStreamRefusesUncertainStatAndReadback(t *testing.T) {
	ctx := context.Background()
	key := "exports/stream"
	payload := []byte("sealed-evidence")
	for _, name := range []string{"stat_failure", "source_truncated", "full_read_with_error", "close_error", "post_write_conflict"} {
		t.Run(name, func(t *testing.T) {
			backend := lockedFakeS3()
			fault := errors.New("injected archive operation error")
			expected := fault
			size := int64(len(payload))
			var readback *boundedArchiveReadback
			var readErr, closeErr error
			wantPuts := 1
			switch name {
			case "stat_failure":
				backend.statErrs = []error{fault}
				wantPuts = 0
			case "source_truncated":
				size++
				expected, wantPuts = io.ErrUnexpectedEOF, 0
			case "full_read_with_error":
				readErr = fault
			case "close_error":
				closeErr = fault
			case "post_write_conflict":
				backend.putHook = func(_ string, data []byte) []byte { return append(data, 'x') }
				expected = ErrObjectConflict
			}
			client := streamTestClient{S3Client: backend, open: func(ctx context.Context, bucket, key string) (io.ReadCloser, error) {
				object, err := backend.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
				if err != nil {
					return nil, err
				}
				readback = &boundedArchiveReadback{ReadCloser: object, readErr: readErr, closeErr: closeErr}
				return readback, nil
			}}
			archive := NewS3StoreWithClient(client, "worm-audit")
			if err := archive.PutStream(ctx, key, bytes.NewReader(payload), size); !errors.Is(err, expected) {
				t.Fatalf("streamed upload returned %v, want %v", err, expected)
			}
			if backend.putCalls != wantPuts || (wantPuts == 0 && readback != nil) || (wantPuts == 1 && (readback == nil || !readback.closed)) {
				t.Fatalf("unexpected stream outcome: writes=%d, read-back=%+v", backend.putCalls, readback)
			}
		})
	}
}
