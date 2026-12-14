package security

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
)

// SegmentedExportPrefix identifies the segmented archive format. It identifies
// a candidate format only; each frame authenticates the full header.
const SegmentedExportPrefix = "export:v3:"

// SegmentedExportFrameBytes is the maximum plaintext in one authenticated frame.
const SegmentedExportFrameBytes = 1 << 20

const (
	segmentedExportSizeEnd    = len(SegmentedExportPrefix) + 8
	segmentedExportHeaderSize = segmentedExportSizeEnd + 32
	// NewGCMWithRandomNonce stores a 96-bit nonce and 128-bit tag per frame.
	segmentedExportFrameOverhead = 12 + 16
	// GCM with random nonces permits at most 2^32 invocations per key.
	// Each object derives its own key, and even an empty object has a frame.
	maxSegmentedExportBytes = (1 << 32) * SegmentedExportFrameBytes
)

// ErrInvalidSegmentedExport identifies malformed or unauthentic evidence.
var ErrInvalidSegmentedExport = errors.New("invalid segmented export")

// EncryptSegmentedExport seals an export in fixed-size plaintext frames and
// uses the supplied tenant/job binding as associated data. The header contains
// the magic prefix, big-endian plaintext size, and a random 32-byte salt. The
// frame count and last frame size follow from the authenticated plaintext size.
func EncryptSegmentedExport(plain []byte, key string, binding []byte) ([]byte, error) {
	size := uint64(len(plain))
	if len(binding) == 0 || size > maxSegmentedExportBytes {
		return nil, ErrInvalidSegmentedExport
	}
	frames := max(1, (size+SegmentedExportFrameBytes-1)/SegmentedExportFrameBytes)
	sealedLen := uint64(segmentedExportHeaderSize) + size + frames*segmentedExportFrameOverhead
	if sealedLen > math.MaxInt {
		return nil, ErrInvalidSegmentedExport
	}
	sealed := bytes.NewBuffer(make([]byte, 0, int(sealedLen)))
	if err := WriteSegmentedExport(context.Background(), sealed, bytes.NewReader(plain), int64(size), key, binding); err != nil {
		return nil, err
	}
	return sealed.Bytes(), nil
}

// WriteSegmentedExport writes the same format as EncryptSegmentedExport while
// holding at most one plaintext frame. The source must end exactly at the
// declared plaintext size. Treat dst as private staging until this succeeds.
// Readers and writers with blocking I/O must honor ctx themselves.
func WriteSegmentedExport(ctx context.Context, dst io.Writer, src io.Reader, plainSize int64, key string, binding []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(binding) == 0 || plainSize < 0 || uint64(plainSize) > maxSegmentedExportBytes {
		return ErrInvalidSegmentedExport
	}
	size := uint64(plainSize)
	var header [segmentedExportHeaderSize]byte
	copy(header[:], SegmentedExportPrefix)
	binary.BigEndian.PutUint64(header[len(SegmentedExportPrefix):segmentedExportSizeEnd], size)
	if _, err := rand.Read(header[segmentedExportSizeEnd:]); err != nil {
		return fmt.Errorf("generate export salt: %w", err)
	}
	gcm, err := segmentedExportCipher(key, header[segmentedExportSizeEnd:])
	if err != nil {
		return err
	}
	if err := writeSegmentedExportPart(ctx, dst, header[:]); err != nil {
		return err
	}
	reader := &segmentedExportReader{ctx: ctx, src: src}
	aad := segmentedExportAAD(header[:], binding)
	buffer := make([]byte, int(min(size, SegmentedExportFrameBytes))+gcm.Overhead())
	remaining := size
	for frame := uint64(0); frame == 0 || remaining > 0; frame++ {
		length := int(min(remaining, SegmentedExportFrameBytes))
		plain := buffer[:length]
		if err := reader.readPart(plain); err != nil {
			return err
		}
		remaining -= uint64(length)
		if remaining == 0 {
			if err := reader.readEnd(); err != nil {
				return err
			}
		}
		binary.BigEndian.PutUint64(aad[len(aad)-8:], frame)
		// NewGCMWithRandomNonce requires an empty nonce argument and prepends
		// a freshly generated random nonce to the frame.
		sealed := gcm.Seal(buffer[:0], nil, plain, aad)
		if err := writeSegmentedExportPart(ctx, dst, sealed); err != nil {
			return err
		}
	}
	return nil
}

// ReadSegmentedExport validates and decodes a segmented object one frame at a
// time. Earlier authenticated frames may already be in dst if a later frame
// or the final EOF check fails. Use private staging or a verifier as dst, and
// publish nothing before both this call and the caller's full digest check
// succeed. Readers and writers with blocking I/O must honor ctx themselves.
func ReadSegmentedExport(ctx context.Context, src io.Reader, dst io.Writer, key string, binding []byte) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	reader := &segmentedExportReader{ctx: ctx, src: src}
	var header [segmentedExportHeaderSize]byte
	if err := reader.readPart(header[:]); err != nil {
		return 0, err
	}
	size := binary.BigEndian.Uint64(header[len(SegmentedExportPrefix):segmentedExportSizeEnd])
	if len(binding) == 0 || size > maxSegmentedExportBytes || !bytes.HasPrefix(header[:], []byte(SegmentedExportPrefix)) {
		return 0, ErrInvalidSegmentedExport
	}
	gcm, err := segmentedExportCipher(key, header[segmentedExportSizeEnd:])
	if err != nil {
		return 0, err
	}
	aad := segmentedExportAAD(header[:], binding)
	buffer := make([]byte, int(min(size, SegmentedExportFrameBytes))+gcm.Overhead())
	remaining := size
	for frame := uint64(0); frame == 0 || remaining > 0; frame++ {
		length := int(min(remaining, SegmentedExportFrameBytes))
		sealed := buffer[:length+gcm.Overhead()]
		if err := reader.readPart(sealed); err != nil {
			return 0, err
		}
		binary.BigEndian.PutUint64(aad[len(aad)-8:], frame)
		plain, err := gcm.Open(sealed[:0], nil, sealed, aad)
		if err != nil {
			return 0, ErrInvalidSegmentedExport
		}
		if len(plain) > 0 {
			if err := writeSegmentedExportPart(ctx, dst, plain); err != nil {
				return 0, err
			}
		}
		remaining -= uint64(length)
	}
	if err := reader.readEnd(); err != nil {
		return 0, err
	}
	return int64(size), nil
}

func segmentedExportCipher(key string, salt []byte) (cipher.AEAD, error) {
	derived, err := hkdf.Key(sha256.New, keyBytes(key), salt, "snaplink/audit/export:v3", 32)
	if err != nil {
		return nil, fmt.Errorf("derive export key: %w", err)
	}
	defer clear(derived)
	block, err := aes.NewCipher(derived)
	if err != nil {
		return nil, fmt.Errorf("create export cipher: %w", err)
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func segmentedExportAAD(header, binding []byte) []byte {
	// The header and trailing ordinal are fixed width, so the binding is the
	// exact intervening byte span. Its internal encoding belongs to the caller.
	aad := make([]byte, len(header)+len(binding)+8)
	copy(aad, header)
	copy(aad[len(header):], binding)
	return aad
}

// io.ReadFull may discard an underlying error when the reader supplies all
// requested bytes with that error. Archive I/O errors must survive that case.
type segmentedExportReader struct {
	ctx        context.Context
	src        io.Reader
	err        error
	emptyReads int
}

func (r *segmentedExportReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.src.Read(p)
	if n == 0 && err == nil {
		r.emptyReads++
		if r.emptyReads == 100 {
			return 0, io.ErrNoProgress
		}
	} else {
		r.emptyReads = 0
	}
	r.err = err
	return n, err
}

func (r *segmentedExportReader) readPart(part []byte) error {
	_, err := io.ReadFull(r, part)
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if r.err != nil && !errors.Is(r.err, io.EOF) {
		err = r.err
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return ErrInvalidSegmentedExport
	}
	if err != nil {
		return fmt.Errorf("read export frame: %w", err)
	}
	return nil
}

func (r *segmentedExportReader) readEnd() error {
	var extra [1]byte
	n, err := io.ReadFull(r, extra[:])
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if r.err != nil && !errors.Is(r.err, io.EOF) {
		return fmt.Errorf("read export end: %w", r.err)
	}
	if n != 0 || err == nil {
		return ErrInvalidSegmentedExport
	}
	if !errors.Is(err, io.EOF) {
		return fmt.Errorf("read export end: %w", err)
	}
	return nil
}

func writeSegmentedExportPart(ctx context.Context, dst io.Writer, part []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := dst.Write(part)
	if err != nil {
		return fmt.Errorf("write export frame: %w", err)
	}
	if n != len(part) {
		return io.ErrShortWrite
	}
	return ctx.Err()
}
