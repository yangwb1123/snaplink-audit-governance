package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/snaplink/audit-governance/internal/archive"
	"github.com/snaplink/audit-governance/internal/security"
	"github.com/snaplink/audit-governance/internal/store"
)

// authenticateSegmentedExportCheckpoint validates the original sealed object
// while retaining only its event coordinates and at most one partial JSONL
// record. A failed open, archive read, or close leaves the stage retryable.
func (s *Service) authenticateSegmentedExportCheckpoint(ctx context.Context, claim exportClaim, sealed []byte) ([]store.EventReference, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validSegmentedCheckpointRead(claim.Checkpoint) {
		return nil, errExportCheckpointInvalid
	}
	if sealed != nil {
		return s.verifySegmentedCheckpointReader(ctx, claim, bytes.NewReader(sealed))
	}
	opener, ok := s.Config.Archive.(archive.StreamOpener)
	if !ok || !archive.Configured(s.Config.Archive) {
		return nil, fmt.Errorf("export archive does not support segmented reads")
	}
	readCtx, cancel := s.archiveFallbackContext(ctx)
	defer cancel()
	source, err := opener.Open(readCtx, claim.Checkpoint.ObjectPath)
	if err != nil {
		return nil, err
	}
	if source == nil {
		return nil, fmt.Errorf("export archive did not open the segmented object")
	}
	references, readErr := s.verifySegmentedCheckpointReader(readCtx, claim, source)
	closeErr := source.Close()
	if err := readCtx.Err(); err != nil {
		return nil, errors.Join(err, closeErr)
	}
	if closeErr != nil {
		if errors.Is(readErr, errExportCheckpointEvidence) {
			return nil, closeErr
		}
		return nil, errors.Join(closeErr, readErr)
	}
	return references, readErr
}

func validSegmentedCheckpointRead(cp store.ExportCheckpoint) bool {
	return cp.SealVersion == 3 && IsSegmentedExportObject(cp.ObjectPath) && cp.EventCount >= 0 && cp.EventCount <= store.MaxQuerySnapshotEvents
}

// verifySegmentedCheckpointReader leaves ownership of source with its caller.
func (s *Service) verifySegmentedCheckpointReader(ctx context.Context, claim exportClaim, source io.Reader) ([]store.EventReference, error) {
	cp := claim.Checkpoint
	if !validSegmentedCheckpointRead(cp) {
		return nil, errExportCheckpointInvalid
	}
	sealedDigest, plainDigest := sha256.New(), sha256.New()
	identity := exportCheckpointIdentities{tenantID: claim.TenantID, count: cp.EventCount}
	binding := security.ExportBinding(claim.TenantID, claim.ID)
	_, readErr := security.ReadSegmentedExport(ctx, io.TeeReader(source, sealedDigest), io.MultiWriter(plainDigest, &identity), s.Config.EncryptionKey, binding)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if readErr != nil {
		if errors.Is(readErr, security.ErrInvalidSegmentedExport) {
			return nil, errExportCheckpointEvidence
		}
		return nil, readErr
	}
	if identity.invalid || len(identity.partial) != 0 || len(identity.references) != cp.EventCount ||
		hex.EncodeToString(plainDigest.Sum(nil)) != cp.Digest || hex.EncodeToString(sealedDigest.Sum(nil)) != cp.SealedDigest {
		return nil, errExportCheckpointEvidence
	}
	return identity.references, nil
}

type exportCheckpointIdentities struct {
	tenantID   string
	count      int
	partial    []byte
	references []store.EventReference
	invalid    bool
}

func (p *exportCheckpointIdentities) Write(data []byte) (int, error) {
	length := len(data)
	for len(data) > 0 && !p.invalid {
		if len(p.references) == p.count {
			p.invalid = true
			break
		}
		line, rest, complete := bytes.Cut(data, []byte{'\n'})
		if !complete {
			// Ingest caps the payload rather than the exported JSONL record.
			// Allow historical rows whose complete encoding exceeds that cap.
			p.partial = append(p.partial, line...)
			break
		}
		if len(p.partial) > 0 {
			p.partial = append(p.partial, line...)
			line = p.partial
		}
		p.parseLine(line)
		p.partial = p.partial[:0]
		data = rest
	}
	// Keep checking the archive after a syntax error. A later read failure
	// leaves this stage retryable, even when an earlier record was invalid.
	return length, nil
}

func (p *exportCheckpointIdentities) parseLine(line []byte) {
	var identity struct {
		store.EventReference
		TenantID      string `json:"tenant_id"`
		SchemaID      string `json:"schema_id"`
		SchemaVersion int    `json:"schema_version"`
	}
	if json.Unmarshal(line, &identity) != nil ||
		identity.TenantID != p.tenantID || identity.SchemaID == "" || identity.SchemaVersion <= 0 {
		p.invalid = true
		return
	}
	p.references = append(p.references, identity.EventReference)
}
