package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"

	"github.com/snaplink/audit-governance/internal/archive"
	"github.com/snaplink/audit-governance/internal/domain"
	"github.com/snaplink/audit-governance/internal/security"
)

func IsSegmentedExportObject(path string) bool {
	return strings.HasSuffix(path, segmentedExportObjectSuffix)
}

func (s *Service) decryptExportObject(ctx context.Context, tenantID, jobID, path string, sealed []byte) ([]byte, error) {
	binding := security.ExportBinding(tenantID, jobID)
	if !IsSegmentedExportObject(path) {
		return security.DecryptExport(sealed, s.Config.EncryptionKey, binding)
	}
	var plaintext bytes.Buffer
	if _, err := security.ReadSegmentedExport(ctx, bytes.NewReader(sealed), &plaintext, s.Config.EncryptionKey, binding); err != nil {
		return nil, err
	}
	return plaintext.Bytes(), nil
}

// SegmentedExportDownload owns a private, unlinked file containing the exact
// ciphertext already verified. Only the request holding this descriptor can
// decode it for delivery; there is no second archive read or plaintext file.
type SegmentedExportDownload struct {
	file    *os.File
	length  int64
	key     string
	binding []byte
}

func (d *SegmentedExportDownload) Len() int64   { return d.length }
func (d *SegmentedExportDownload) Close() error { return d.file.Close() }

func (d *SegmentedExportDownload) WriteBody(ctx context.Context, dst io.Writer) error {
	_, err := security.ReadSegmentedExport(ctx, d.file, dst, d.key, d.binding)
	return err
}

// PrepareSegmentedExportDownload must complete before the response starts.
// Each frame authenticates against the captured job, and the ordered plaintext
// must match its complete digest. Current Hold and the download fact then gate
// release of the authenticated local copy.
func (s *Service) PrepareSegmentedExportDownload(ctx context.Context, tenantID, actor, jobID string) (*SegmentedExportDownload, error) {
	if err := requireTenantScope(tenantID); err != nil {
		return nil, err
	}
	if !archive.Configured(s.Config.Archive) {
		return nil, fmt.Errorf("export archive is not configured")
	}
	opener, ok := s.Config.Archive.(archive.StreamOpener)
	if !ok {
		return nil, fmt.Errorf("export archive does not support segmented reads")
	}
	var job domain.ExportJob
	var download *SegmentedExportDownload
	err := s.Store.WithOperation(ctx, func(opCtx context.Context) error {
		var err error
		job, err = s.completedExport(opCtx, tenantID, jobID)
		if err != nil {
			return err
		}
		if !IsSegmentedExportObject(job.ObjectPath) {
			return fmt.Errorf("%w: export object format changed", domain.ErrConflict)
		}
		download, err = s.verifySegmentedExportObject(opCtx, opener, job)
		return err
	})
	if err != nil {
		return nil, err
	}
	if err := s.recordExportDownload(ctx, tenantID, actor, jobID, &job); err != nil {
		return nil, errors.Join(err, download.Close())
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, download.Close())
	}
	return download, nil
}

func (s *Service) verifySegmentedExportObject(ctx context.Context, opener archive.StreamOpener, job domain.ExportJob) (*SegmentedExportDownload, error) {
	if !exportDigestPattern.MatchString(job.Digest) {
		s.recordExportRejected(ctx, job.TenantID, job.ID)
		return nil, fmt.Errorf("export: stored digest is empty or malformed")
	}
	readCtx, cancel := s.archiveFallbackContext(ctx)
	defer cancel()
	if err := readCtx.Err(); err != nil {
		return nil, err
	}
	file, err := newExportScratchFile()
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			_ = file.Close()
		}
	}()
	source, err := opener.Open(readCtx, job.ObjectPath)
	if err != nil {
		return nil, segmentedArchiveError(err)
	}
	if source == nil {
		return nil, errors.New("export archive did not open the segmented object")
	}
	digest := sha256.New()
	binding := security.ExportBinding(job.TenantID, job.ID)
	key := s.Config.EncryptionKey
	length, readErr := security.ReadSegmentedExport(readCtx, io.TeeReader(source, file), digest, key, binding)
	closeErr := source.Close()
	if readErr != nil {
		if errors.Is(readErr, security.ErrInvalidSegmentedExport) {
			s.recordExportRejected(ctx, job.TenantID, job.ID)
		}
		return nil, errors.Join(segmentedArchiveError(readErr), closeErr)
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if hex.EncodeToString(digest.Sum(nil)) != job.Digest {
		s.recordExportRejected(ctx, job.TenantID, job.ID)
		return nil, fmt.Errorf("export: decrypted content digest mismatch")
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	if err := readCtx.Err(); err != nil {
		return nil, err
	}
	success = true
	return &SegmentedExportDownload{file: file, length: length, key: key, binding: binding}, nil
}

func newExportScratchFile() (*os.File, error) {
	file, err := os.CreateTemp("", "audit-export-*")
	if err != nil {
		return nil, err
	}
	// Unlink before reading archive bytes, so abnormal process exit cannot
	// retain any staged evidence at a filesystem path.
	if err := os.Remove(file.Name()); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

func segmentedArchiveError(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w: export object is missing", domain.ErrNotFound)
	}
	return err
}
