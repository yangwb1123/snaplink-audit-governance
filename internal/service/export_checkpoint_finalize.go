package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/snaplink/audit-governance/internal/domain"
	"github.com/snaplink/audit-governance/internal/store"
)

var errExportCheckpointEvidence = fmt.Errorf("%w: sealed export checkpoint evidence verification failed", domain.ErrConflict)

// This resumes a real post-Put stage. It never reselects the output, reseals it
// or calls Put. The normal executor can reuse its sealed bytes; a restarted
// executor reads exactly the checkpoint's original object outside Store.mu.
func (s *Service) finalizeExportCheckpoint(ctx context.Context, claim exportClaim, sealed []byte) {
	s.finalizeAuthenticatedExportCheckpoint(ctx, claim, func(opCtx context.Context) ([]store.EventReference, error) {
		return s.authenticateExportCheckpoint(opCtx, claim, sealed)
	})
}

func (s *Service) finalizeStagedExportCheckpoint(ctx context.Context, claim exportClaim, sealed io.Reader) {
	s.finalizeAuthenticatedExportCheckpoint(ctx, claim, func(opCtx context.Context) ([]store.EventReference, error) {
		return s.verifySegmentedCheckpointReader(opCtx, claim, sealed)
	})
}

func (s *Service) finalizeAuthenticatedExportCheckpoint(ctx context.Context, claim exportClaim, authenticate func(context.Context) ([]store.EventReference, error)) {
	err := s.Store.WithOperation(ctx, func(opCtx context.Context) error {
		if err := s.checkExportLease(opCtx); err != nil {
			return err
		}
		references, err := authenticate(opCtx)
		if err != nil {
			if opCtx.Err() != nil {
				return opCtx.Err()
			}
			if errors.Is(err, errExportCheckpointEvidence) {
				s.rejectExportCheckpoint(opCtx, claim)
				return nil
			}
			return err
		}
		if err := s.verifyQueryReferences(opCtx, claim.TenantID, references); err != nil {
			if errors.Is(err, domain.ErrConflict) || errors.Is(err, domain.ErrNotFound) || errors.Is(err, domain.ErrQuotaExceeded) {
				s.rejectExportCheckpoint(opCtx, claim)
				return nil
			}
			return err
		}
		// Owned snapshot only; Hold may require remote current evidence. No
		// Store callback calls another Store method or retains its lock for Get.
		data, err := s.Store.Snapshot(opCtx)
		if err != nil {
			return err
		}
		hold, blocked, err := s.holdBlockingExportEvidence(opCtx, data, claim.ExportJob)
		if err != nil {
			return err
		}
		if blocked {
			s.failExportBlocked(opCtx, claim.ID, hold)
			return nil
		}
		if err := s.recordReadAction(opCtx, claim.TenantID, "governance-worker", domain.AdminActionEventRead, "export", claim.ID, "stage=sealed verification"); err != nil {
			return err
		}
		claim.HoldBinding = s.exportHoldBinding(data, claim.TenantID)
		s.finishExport(exportClaimContext(opCtx, claim), claim.ID, "completed", claim.Checkpoint.ObjectPath, claim.Checkpoint.Digest, claim.Checkpoint.EventCount, "")
		return nil
	})
	if err != nil {
		// Leave the authenticated checkpoint available for the next expired
		// lease claim. Never log errors, object keys, hashes, filters or owner.
		s.logf("export checkpoint finalization deferred job_id=%s category=verification", claim.ID)
	}
}

func (s *Service) authenticateExportCheckpoint(ctx context.Context, claim exportClaim, sealed []byte) ([]store.EventReference, error) {
	cp := claim.Checkpoint
	if cp.SealVersion == 3 {
		return s.authenticateSegmentedExportCheckpoint(ctx, claim, sealed)
	}
	if sealed == nil {
		readCtx, cancel := s.archiveFallbackContext(ctx)
		defer cancel()
		var err error
		sealed, err = s.Config.Archive.Get(readCtx, cp.ObjectPath)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !bytes.HasPrefix(sealed, []byte("export:v2:")) || domain.HashBytes(sealed) != cp.SealedDigest {
		return nil, errExportCheckpointEvidence
	}
	plain, err := s.decryptExportObject(ctx, claim.TenantID, claim.ID, cp.ObjectPath, sealed)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || domain.HashBytes(plain) != cp.Digest {
		return nil, errExportCheckpointEvidence
	}
	if cp.EventCount == 0 && len(plain) == 0 {
		return nil, nil
	}
	lines := bytes.Split(plain, []byte{'\n'})
	if len(lines) != cp.EventCount+1 || len(lines[len(lines)-1]) != 0 {
		return nil, errExportCheckpointEvidence
	}
	references := make([]store.EventReference, 0, cp.EventCount)
	for _, line := range lines[:len(lines)-1] {
		// Decode coordinates only, not another in-memory payload/ciphertext
		// history. These still have to match the authoritative cold receipts.
		var identity struct {
			store.EventReference
			TenantID      string `json:"tenant_id"`
			SchemaID      string `json:"schema_id"`
			SchemaVersion int    `json:"schema_version"`
		}
		if json.Unmarshal(line, &identity) != nil || identity.TenantID != claim.TenantID || identity.SchemaID == "" || identity.SchemaVersion <= 0 {
			return nil, errExportCheckpointEvidence
		}
		references = append(references, identity.EventReference)
	}
	return references, nil
}

func (s *Service) rejectExportCheckpoint(ctx context.Context, claim exportClaim) {
	s.persistTerminalExport(ctx, claim.ID, "failed", "", "", 0, "sealed export checkpoint evidence verification failed",
		func(data *store.Snapshot, job *domain.ExportJob) {
			s.appendAdminAction(data, s.adminAction(job.TenantID, "governance-worker", domain.AdminActionExportCheckpointRejected, "export", job.ID, "stage=sealed verification_failed"))
		})
}
