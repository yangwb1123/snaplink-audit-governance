package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"math"
	"os"

	"github.com/snaplink/audit-governance/internal/archive"
	"github.com/snaplink/audit-governance/internal/security"
	"github.com/snaplink/audit-governance/internal/store"
)

func (s *Service) runSegmentedExport(ctx context.Context, claim exportClaim, opener archive.StreamOpener, putter archive.StreamPutter) {
	file, err := newExportScratchFile()
	if err != nil {
		s.logf("export generation deferred job_id=%s category=staging", claim.ID)
		return
	}
	defer file.Close()
	claim, pages, err := s.stageExportPages(ctx, claim, file, opener)
	if err != nil {
		s.logf("export generation deferred job_id=%s category=verification", claim.ID)
		return
	}
	sealed, err := newExportScratchFile()
	if err != nil {
		s.logf("export generation deferred job_id=%s category=staging", claim.ID)
		return
	}
	defer sealed.Close()
	sealedDigest := sha256.New()
	binding := security.ExportBinding(claim.TenantID, claim.ID)
	if err := security.WriteSegmentedExport(ctx, io.MultiWriter(sealed, sealedDigest), pages, pages.plainSize, s.Config.EncryptionKey, binding); err != nil {
		s.logf("export generation deferred job_id=%s category=encoding", claim.ID)
		return
	}
	info, err := sealed.Stat()
	if err != nil {
		s.logf("export generation deferred job_id=%s category=staging", claim.ID)
		return
	}
	ctx = exportClaimContext(ctx, claim)
	if err := s.checkExportGenerationAccess(ctx, claim); err != nil {
		return
	}
	key := sealedExportObjectKey(claim, 3)
	putCtx, cancel := context.WithTimeout(ctx, exportPutTimeout)
	err = putter.PutStream(putCtx, key, sealed, info.Size())
	cancel()
	if err != nil {
		s.finishExport(ctx, claim.ID, "failed", "", "", 0, err.Error())
		return
	}
	checkpoint, err := s.saveExportCheckpointDigests(ctx, claim, 3, hex.EncodeToString(sealedDigest.Sum(nil)),
		hex.EncodeToString(pages.plainDigest.Sum(nil)), len(claim.Plan.Members))
	if err != nil {
		s.logf("export checkpoint persistence deferred job_id=%s category=control", claim.ID)
		return
	}
	claim.Checkpoint = checkpoint
	claim.Plan = store.ExportPlan{}
	s.finalizeStagedExportCheckpoint(exportClaimContext(ctx, claim), claim, io.NewSectionReader(sealed, 0, info.Size()))
}

// Stage the ciphertext of each page after its authorization and durable
// progress checks. Restart reads committed pages once and new pages reuse
// the bytes just committed. Scratch storage never receives plaintext.
func (s *Service) stageExportPages(ctx context.Context, claim exportClaim, file *os.File, opener archive.StreamOpener) (exportClaim, *stagedExportPages, error) {
	pages := &stagedExportPages{file: file, service: s, plainDigest: sha256.New()}
	holdBinding, err := s.visitExportGenerationPrefix(ctx, claim, func(opCtx context.Context, index int) error {
		return pages.stageCommittedPage(opCtx, opener, claim.Plan, index)
	})
	if err != nil {
		return claim, nil, err
	}
	claim.HoldBinding = holdBinding
	for exportGeneratedMembers(claim.Plan) < len(claim.Plan.Members) {
		updated, plain, sealed, err := s.generateExportPageWithSeal(exportClaimContext(ctx, claim), claim)
		if err != nil {
			return claim, nil, err
		}
		claim = updated
		if err := pages.addPage(plain, sealed); err != nil {
			return claim, nil, err
		}
	}
	pages.plan = claim.Plan
	return claim, pages, nil
}

// The signed generation plan authenticates the ciphertext digest. Spool and
// verify it before allocating for an archive-supplied object size. This keeps
// a malformed oversized object out of the heap as well as the evidence set.
func (p *stagedExportPages) stageCommittedPage(ctx context.Context, opener archive.StreamOpener, plan store.ExportPlan, index int) error {
	readCtx, cancel := p.service.archiveFallbackContext(ctx)
	defer cancel()
	chunk := plan.Chunks[index]
	source, err := opener.Open(readCtx, chunk.ObjectPath)
	if err != nil {
		return err
	}
	if source == nil {
		return errors.New("export archive did not open the committed page")
	}
	digest := sha256.New()
	size, readErr := io.Copy(io.MultiWriter(p.file, digest), source)
	if err := errors.Join(readErr, source.Close(), readCtx.Err()); err != nil {
		return err
	}
	if size > math.MaxInt || hex.EncodeToString(digest.Sum(nil)) != chunk.SealedDigest {
		return errExportPlanInvalid
	}
	location := stagedExportPage{offset: p.sealedSize, length: int(size)}
	plain, err := p.readPage(plan, index, location)
	if err != nil {
		return err
	}
	p.registerPage(plain, location.length)
	return nil
}

type stagedExportPage struct {
	offset int64
	length int
}

type stagedExportPages struct {
	file        *os.File
	service     *Service
	plan        store.ExportPlan
	locations   []stagedExportPage
	sealedSize  int64
	plainSize   int64
	plainDigest hash.Hash
	next        int
	remaining   []byte
}

func (p *stagedExportPages) addPage(plain, sealed []byte) error {
	if _, err := p.file.Write(sealed); err != nil {
		return err
	}
	p.registerPage(plain, len(sealed))
	return nil
}

func (p *stagedExportPages) registerPage(plain []byte, sealedLength int) {
	p.locations = append(p.locations, stagedExportPage{offset: p.sealedSize, length: sealedLength})
	p.sealedSize += int64(sealedLength)
	p.plainSize += int64(len(plain))
	_, _ = p.plainDigest.Write(plain)
}

func (p *stagedExportPages) readPage(plan store.ExportPlan, index int, location stagedExportPage) ([]byte, error) {
	sealed := make([]byte, location.length)
	if _, err := p.file.ReadAt(sealed, location.offset); err != nil {
		return nil, err
	}
	return p.service.authenticateExportChunk(plan, index, sealed)
}

// Read authenticates each page from the private descriptor before feeding
// the final seal. Only one decoded page is retained at a time.
func (p *stagedExportPages) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if len(p.remaining) == 0 {
		if p.next == len(p.locations) {
			return 0, io.EOF
		}
		plain, err := p.readPage(p.plan, p.next, p.locations[p.next])
		if err != nil {
			return 0, err
		}
		p.next++
		p.remaining = plain
	}
	n := copy(dst, p.remaining)
	p.remaining = p.remaining[n:]
	if len(p.remaining) == 0 {
		p.remaining = nil
	}
	return n, nil
}
