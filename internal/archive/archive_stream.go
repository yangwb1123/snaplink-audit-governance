package archive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"

	"github.com/minio/minio-go/v7"
)

// StreamOpener is the optional archive capability for reading one immutable
// object through the caller's context without allocating its entire body.
// Callers must close the stream and handle errors from both Open and Read.
type StreamOpener interface {
	Open(ctx context.Context, key string) (io.ReadCloser, error)
}

var (
	_ StreamOpener = (*FileStore)(nil)
	_ StreamOpener = (*S3Store)(nil)
)

type archiveReadStream struct {
	io.ReadCloser
	ctx context.Context
}

func (s archiveReadStream) Read(p []byte) (int, error) {
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := s.ReadCloser.Read(p)
	if cancelErr := s.ctx.Err(); cancelErr != nil {
		return n, cancelErr
	}
	return n, err
}

// Open starts a read stream without issuing a separate StatObject. The MinIO
// client opens objects lazily, so a missing object can surface on Read.
func (s *S3Store) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key = strings.TrimPrefix(key, "/")
	if key == "" {
		return nil, fmt.Errorf("archive object key is required")
	}
	if err := checkKeyLength(key); err != nil {
		return nil, err
	}
	object, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, s3ArchiveReadError(err)
	}
	if object == nil {
		return nil, fmt.Errorf("archive stream is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, object.Close())
	}
	return archiveReadStream{ReadCloser: s3ArchiveStream{object}, ctx: ctx}, nil
}

type s3ArchiveStream struct{ io.ReadCloser }

func (s s3ArchiveStream) Read(p []byte) (int, error) {
	n, err := s.ReadCloser.Read(p)
	return n, s3ArchiveReadError(err)
}

func s3ArchiveReadError(err error) error {
	if minio.ToErrorResponse(err).Code == minio.NoSuchKey {
		return errors.Join(fs.ErrNotExist, err)
	}
	return err
}
