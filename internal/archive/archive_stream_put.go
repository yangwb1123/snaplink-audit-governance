package archive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/minio/minio-go/v7"
)

// StreamPutter is the optional archive capability for writing an immutable
// object without buffering its entire body. The caller owns src and keeps the
// bytes in [0, size) unchanged until PutStream returns. An adapter can read
// that range more than once to verify idempotent retries or a completed write.
type StreamPutter interface {
	PutStream(ctx context.Context, key string, src io.ReaderAt, size int64) error
}

var (
	_ StreamPutter = (*FileStore)(nil)
	_ StreamPutter = (*S3Store)(nil)
)

const archiveCompareBytes = 64 << 10

func checkArchiveUploadSource(ctx context.Context, src io.ReaderAt, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if src == nil || size < 0 {
		return fmt.Errorf("invalid archive upload source or size")
	}
	if size > 0 {
		var last [1]byte
		n, err := src.ReadAt(last[:], size-1)
		if n != 1 || (err != nil && !errors.Is(err, io.EOF)) {
			if err == nil || errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return fmt.Errorf("archive upload source: %w", err)
		}
	}
	return ctx.Err()
}

// compareArchiveBody consumes at most size+1 bytes from the archived object.
// Exact length and byte comparison preserve the existing WORM retry contract.
func compareArchiveBody(ctx context.Context, object io.Reader, src io.ReaderAt, size int64) error {
	expected := io.NewSectionReader(src, 0, size)
	buffer := make([]byte, max(1, int(min(size, archiveCompareBytes))))
	other := make([]byte, len(buffer))
	for remaining := size; remaining > 0; {
		n := min(remaining, int64(len(buffer)))
		if err := readArchiveCompareBlock(ctx, expected, buffer[:n]); err != nil {
			return fmt.Errorf("read archive upload source: %w", err)
		}
		if err := readArchiveCompareBlock(ctx, object, other[:n]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return ErrObjectConflict
			}
			return err
		}
		if !bytes.Equal(buffer[:n], other[:n]) {
			return ErrObjectConflict
		}
		remaining -= n
	}
	if err := readArchiveCompareBlock(ctx, object, other[:1]); err != io.EOF {
		if err != nil {
			return err
		}
		return ErrObjectConflict
	}
	return ctx.Err()
}

func readArchiveCompareBlock(ctx context.Context, reader io.Reader, block []byte) error {
	for len(block) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := reader.Read(block)
		block = block[n:]
		if err != nil {
			// A full read can report EOF with the last bytes. Other read
			// errors always fail, including one accompanying a full block.
			if err == io.EOF && len(block) == 0 {
				return nil
			}
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
	return nil
}

func (s *S3Store) PutStream(ctx context.Context, key string, src io.ReaderAt, size int64) error {
	key = strings.TrimPrefix(key, "/")
	if key == "" {
		return fmt.Errorf("archive object key is required")
	}
	if err := checkKeyLength(key); err != nil {
		return err
	}
	if err := checkArchiveUploadSource(ctx, src, size); err != nil {
		return err
	}
	_, err := s.client.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{})
	if err == nil {
		return s.verifyUploadedStream(ctx, key, src, size, "already exists and cannot be verified")
	}
	if minio.ToErrorResponse(err).Code != minio.NoSuchKey {
		return fmt.Errorf("s3 stat %s: %w", key, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := s.client.PutObject(ctx, s.bucket, key, io.NewSectionReader(src, 0, size), size, s.putObjectOptions()); err != nil {
		return fmt.Errorf("s3 put %s: %w", key, err)
	}
	return s.verifyUploadedStream(ctx, key, src, size, "cannot be verified after write")
}

func (s *S3Store) verifyUploadedStream(ctx context.Context, key string, src io.ReaderAt, size int64, stage string) error {
	object, err := s.Open(ctx, key)
	if err != nil {
		return fmt.Errorf("archive object %s %s: %w", key, stage, err)
	}
	err = errors.Join(compareArchiveBody(ctx, object, src, size), object.Close(), ctx.Err())
	if err != nil {
		return fmt.Errorf("archive object %s %s: %w", key, stage, err)
	}
	return nil
}
