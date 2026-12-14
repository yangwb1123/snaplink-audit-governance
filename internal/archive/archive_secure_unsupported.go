//go:build !linux

package archive

import (
	"context"
	"fmt"
	"io"
)

const secureArchiveUnsupported = "secure local archive operations are unsupported on this platform"

func unsupportedArchive() error { return fmt.Errorf("%s", secureArchiveUnsupported) }

func (f *FileStore) Put(_ context.Context, key string, _ []byte) error {
	if _, err := validateArchiveKey(f.Dir, key); err != nil {
		return err
	}
	if err := checkKeyLength(key); err != nil {
		return err
	}
	return unsupportedArchive()
}

func (f *FileStore) PutStream(ctx context.Context, key string, _ io.ReaderAt, _ int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return f.Put(ctx, key, nil)
}

func (f *FileStore) Get(_ context.Context, key string) ([]byte, error) {
	if _, err := checkedArchiveReadKey(f.Dir, key); err != nil {
		return nil, err
	}
	return nil, unsupportedArchive()
}

func (f *FileStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := checkedArchiveReadKey(f.Dir, key); err != nil {
		return nil, err
	}
	return nil, unsupportedArchive()
}

func (f *FileStore) Ready(_ context.Context) error {
	if f.Dir == "" {
		return fmt.Errorf("archive directory is not configured")
	}
	return unsupportedArchive()
}
