//go:build linux

package archive

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestFileStorePutStreamSharesAtomicPublicationWithBytePut(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	first, second := &FileStore{Dir: root}, &FileStore{Dir: root}
	key := "exports/final"
	payload := bytes.Repeat([]byte("sealed-evidence-"), archiveCompareBytes/4)
	competing := append(append([]byte(nil), payload...), 'x')
	start := make(chan struct{})
	streamed, slice := make(chan error, 1), make(chan error, 1)
	go func() {
		<-start
		streamed <- first.PutStream(ctx, key, bytes.NewReader(payload), int64(len(payload)))
	}()
	go func() {
		<-start
		slice <- second.Put(ctx, key, competing)
	}()
	close(start)
	streamErr, sliceErr := <-streamed, <-slice
	want, conflict := payload, sliceErr
	if sliceErr == nil {
		want, conflict = competing, streamErr
	}
	if !errors.Is(conflict, ErrObjectConflict) || (streamErr != nil && sliceErr != nil) {
		t.Fatalf("streamed err=%v, slice err=%v, want one winner and one conflict", streamErr, sliceErr)
	}
	if err := first.PutStream(ctx, key, bytes.NewReader(want), int64(len(want))); err != nil {
		t.Fatalf("idempotent streamed retry: %v", err)
	}
	got, err := second.Get(ctx, key)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("published data not the intact winner: bytes=%d err=%v", len(got), err)
	}
	entries, err := os.ReadDir(filepath.Join(root, "exports"))
	if err != nil || len(entries) != 1 || entries[0].Name() != "final" {
		t.Fatalf("unexpected archive remnants: %v, err=%v", entries, err)
	}
}

type archiveUploadReaderAt func([]byte, int64) (int, error)

func (r archiveUploadReaderAt) ReadAt(p []byte, off int64) (int, error) { return r(p, off) }

func TestFileStorePutStreamNeverPublishesFailedOrCancelledCopy(t *testing.T) {
	root := t.TempDir()
	archive := &FileStore{Dir: root}
	key := "exports/final"
	payload := bytes.NewReader(bytes.Repeat([]byte("sealed-evidence-"), archiveCompareBytes/4))
	fault := errors.New("copy failed")
	for _, name := range []string{"truncated_source", "mid_copy_failure", "mid_copy_cancelled"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var source io.ReaderAt = payload
			size := payload.Size()
			expected := fault
			switch name {
			case "truncated_source":
				size++
				expected = io.ErrUnexpectedEOF
			case "mid_copy_failure":
				source = archiveUploadReaderAt(func(p []byte, off int64) (int, error) {
					if off == 0 {
						return 0, fault
					}
					return payload.ReadAt(p, off)
				})
			case "mid_copy_cancelled":
				expected = context.Canceled
				source = archiveUploadReaderAt(func(p []byte, off int64) (int, error) {
					n, err := payload.ReadAt(p, off)
					if off == 0 {
						cancel()
					}
					return n, err
				})
			}
			if err := archive.PutStream(ctx, key, source, size); !errors.Is(err, expected) {
				t.Fatalf("streamed upload returned %v, want %v", err, expected)
			}
			if _, err := os.Lstat(filepath.Join(root, key)); !os.IsNotExist(err) {
				t.Fatalf("failed unpublished write left an archive object: %v", err)
			}
			entries, err := os.ReadDir(filepath.Join(root, "exports"))
			if (err != nil && !os.IsNotExist(err)) || len(entries) != 0 {
				t.Fatalf("failed unpublished write left archive remnants: %v, err=%v", entries, err)
			}
		})
	}
}
