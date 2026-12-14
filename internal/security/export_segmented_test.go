package security

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"testing"
)

const segmentedTestKey = "segmented-format-test-key"

func TestSegmentedExportRoundTrip(t *testing.T) {
	binding := ExportBinding("tenant", "export-job")
	for _, size := range []int{0, 1, SegmentedExportFrameBytes, SegmentedExportFrameBytes + 1, 2 * SegmentedExportFrameBytes} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			plain := make([]byte, size)
			for i := range plain {
				plain[i] = byte(i / 3)
			}
			sealed := sealSegmentedTest(t, plain, binding)
			if !bytes.HasPrefix(sealed, []byte(SegmentedExportPrefix)) || bytes.Equal(sealed, sealSegmentedTest(t, plain, binding)) {
				t.Fatal("missing format marker or reused randomness")
			}
			var decoded bytes.Buffer
			n, err := ReadSegmentedExport(t.Context(), iotestShortReader{bytes.NewReader(sealed)}, &decoded, segmentedTestKey, binding)
			if err != nil || n != int64(size) || !bytes.Equal(decoded.Bytes(), plain) {
				t.Fatalf("round trip: got size %d, err %v, identical %v", n, err, bytes.Equal(decoded.Bytes(), plain))
			}
		})
	}
}

func TestSegmentedExportRejectsMalformedOrUnauthenticFrames(t *testing.T) {
	binding := ExportBinding("tenant", "export-job")
	plain := bytes.Repeat([]byte{0x4a}, 2*SegmentedExportFrameBytes+5)
	sealed := sealSegmentedTest(t, plain, binding)
	other := sealSegmentedTest(t, plain, binding)
	// Each full frame contains one 96-bit nonce and one 128-bit AEAD tag.
	first := segmentedExportHeaderSize
	frameSize := SegmentedExportFrameBytes + 12 + 16
	second := first + frameSize
	third := second + frameSize
	for _, tc := range []struct {
		name    string
		alter   func([]byte) []byte
		key     string
		binding []byte
		written int
	}{
		{name: "wrong tenant", binding: ExportBinding("other-tenant", "export-job")},
		{name: "wrong job", binding: ExportBinding("tenant", "other-job")},
		{name: "wrong key", key: "other-key"},
		{name: "unknown prefix", alter: func(b []byte) []byte { b[0] ^= 1; return b }},
		{name: "changed size", alter: func(b []byte) []byte { b[segmentedExportSizeEnd-1] ^= 1; return b }},
		{name: "overlong size", alter: func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[len(SegmentedExportPrefix):], maxSegmentedExportBytes+1)
			return b
		}},
		{name: "changed salt", alter: func(b []byte) []byte { b[segmentedExportSizeEnd] ^= 1; return b }},
		{name: "truncated header", alter: func(b []byte) []byte { return b[:first-1] }},
		{name: "truncated first frame", alter: func(b []byte) []byte { return b[:second-1] }},
		{name: "truncated last frame", alter: func(b []byte) []byte { return b[:len(b)-1] }, written: 2 * SegmentedExportFrameBytes},
		{name: "changed last frame", alter: func(b []byte) []byte { b[len(b)-1] ^= 1; return b }, written: 2 * SegmentedExportFrameBytes},
		{name: "trailing byte", alter: func(b []byte) []byte { return append(b, 1) }, written: len(plain)},
		{name: "duplicate previous frame", alter: func(b []byte) []byte { copy(b[second:third], b[first:second]); return b }, written: SegmentedExportFrameBytes},
		{name: "reordered frame", alter: func(b []byte) []byte { copy(b[first:second], b[second:third]); return b }},
		{name: "swapped same ordinal from another export", alter: func(b []byte) []byte { copy(b[second:third], other[second:third]); return b }, written: SegmentedExportFrameBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := sealed
			if tc.alter != nil {
				input = tc.alter(bytes.Clone(input))
			}
			key := segmentedTestKey
			if tc.key != "" {
				key = tc.key
			}
			associated := binding
			if tc.binding != nil {
				associated = tc.binding
			}
			var decoded bytes.Buffer
			n, err := ReadSegmentedExport(t.Context(), bytes.NewReader(input), &decoded, key, associated)
			if !errors.Is(err, ErrInvalidSegmentedExport) || n != 0 || decoded.Len() != tc.written || !bytes.Equal(decoded.Bytes(), plain[:tc.written]) {
				t.Fatalf("expected no result and %d authenticated staged bytes, got result %d staged %d err %v", tc.written, n, decoded.Len(), err)
			}
		})
	}
}

func TestSegmentedExportAuthenticatesEmptyObject(t *testing.T) {
	binding := ExportBinding("tenant", "export-job")
	sealed := sealSegmentedTest(t, nil, binding)
	for _, input := range [][]byte{sealed[:segmentedExportHeaderSize], sealed[:len(sealed)-1]} {
		if _, err := ReadSegmentedExport(t.Context(), bytes.NewReader(input), io.Discard, segmentedTestKey, binding); !errors.Is(err, ErrInvalidSegmentedExport) {
			t.Fatalf("empty object without valid tag: %v", err)
		}
	}
	if _, err := ReadSegmentedExport(t.Context(), bytes.NewReader(sealed), io.Discard, segmentedTestKey, ExportBinding("tenant", "another-job")); !errors.Is(err, ErrInvalidSegmentedExport) {
		t.Fatalf("empty object with wrong binding: %v", err)
	}
}

func TestSegmentedExportKeepsIOAndCancellationErrors(t *testing.T) {
	binding := ExportBinding("tenant", "export-job")
	sealed := sealSegmentedTest(t, []byte("one frame"), binding)
	fault := errors.New("injected I/O failure")
	for _, tc := range []struct {
		name   string
		reader io.Reader
		writer io.Writer
		want   error
	}{
		{"reading frame", io.MultiReader(bytes.NewReader(sealed[:segmentedExportHeaderSize+1]), segmentedTestReaderError{fault}), io.Discard, fault},
		{"reading full frame with error", io.MultiReader(bytes.NewReader(sealed[:segmentedExportHeaderSize]), segmentedTestReadFunc(func(p []byte) (int, error) {
			return copy(p, sealed[segmentedExportHeaderSize:]), fault
		})), io.Discard, fault},
		{"reading EOF", io.MultiReader(bytes.NewReader(sealed), segmentedTestReaderError{fault}), io.Discard, fault},
		{"reader makes no progress", segmentedTestReadFunc(func([]byte) (int, error) { return 0, nil }), io.Discard, io.ErrNoProgress},
		{"writing frame", bytes.NewReader(sealed), segmentedTestWriter(func([]byte) (int, error) { return 0, fault }), fault},
		{"short write", bytes.NewReader(sealed), segmentedTestWriter(func(b []byte) (int, error) { return len(b) - 1, nil }), io.ErrShortWrite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := ReadSegmentedExport(t.Context(), tc.reader, tc.writer, segmentedTestKey, binding)
			if n != 0 || !errors.Is(err, tc.want) || errors.Is(err, ErrInvalidSegmentedExport) {
				t.Fatalf("expected error %v, got size %d err %v", tc.want, n, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader := io.MultiReader(bytes.NewReader(sealed), segmentedTestReaderError{fault})
	writer := segmentedTestWriter(func(plain []byte) (int, error) {
		cancel()
		return len(plain), nil
	})
	if n, err := ReadSegmentedExport(ctx, reader, writer, segmentedTestKey, binding); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation before final read, got size %d err %v", n, err)
	}
}

func TestSegmentedExportStreamRequiresExactLengthAndEOF(t *testing.T) {
	binding := ExportBinding("tenant", "export-job")
	fault := errors.New("injected source failure")
	for _, tc := range []struct {
		name   string
		source io.Reader
		size   int64
		want   error
		staged int
	}{
		{"short", bytes.NewBufferString("a"), 2, ErrInvalidSegmentedExport, segmentedExportHeaderSize},
		{"trailing", bytes.NewBufferString("ab"), 1, ErrInvalidSegmentedExport, segmentedExportHeaderSize},
		{"nonempty source for empty object", bytes.NewBufferString("a"), 0, ErrInvalidSegmentedExport, segmentedExportHeaderSize},
		{"negative size", bytes.NewBufferString("a"), -1, ErrInvalidSegmentedExport, 0},
		{"above frame-count ceiling", bytes.NewBufferString("a"), maxSegmentedExportBytes + 1, ErrInvalidSegmentedExport, 0},
		{"source failure", segmentedTestReaderError{fault}, 1, fault, segmentedExportHeaderSize},
		{"source failure at declared end", io.MultiReader(bytes.NewBufferString("a"), segmentedTestReaderError{fault}), 1, fault, segmentedExportHeaderSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var staged bytes.Buffer
			err := WriteSegmentedExport(t.Context(), &staged, tc.source, tc.size, segmentedTestKey, binding)
			if !errors.Is(err, tc.want) || staged.Len() != tc.staged {
				t.Fatalf("wanted %v and %d staged bytes, got %v and %d bytes", tc.want, tc.staged, err, staged.Len())
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var staged bytes.Buffer
	if err := WriteSegmentedExport(ctx, &staged, bytes.NewBufferString("a"), 1, segmentedTestKey, binding); !errors.Is(err, context.Canceled) || staged.Len() != 0 {
		t.Fatalf("cancelled encoding staged bytes or returned a different error: bytes %d err %v", staged.Len(), err)
	}
	destinationFault := segmentedTestWriter(func([]byte) (int, error) { return 0, fault })
	if err := WriteSegmentedExport(t.Context(), destinationFault, bytes.NewReader(nil), 0, segmentedTestKey, binding); !errors.Is(err, fault) {
		t.Fatalf("destination error lost: %v", err)
	}
}

func TestSegmentedExportStreamRoundTripUsesFrameSizedWrites(t *testing.T) {
	binding := ExportBinding("tenant", "export-job")
	plain := bytes.Repeat([]byte{0x78}, SegmentedExportFrameBytes+7)
	var staged bytes.Buffer
	var writes []int
	dst := segmentedTestWriter(func(part []byte) (int, error) {
		writes = append(writes, len(part))
		return staged.Write(part)
	})
	src := iotestShortReader{bytes.NewReader(plain)}
	if err := WriteSegmentedExport(t.Context(), dst, src, int64(len(plain)), segmentedTestKey, binding); err != nil {
		t.Fatal(err)
	}
	if len(writes) != 3 || writes[0] != segmentedExportHeaderSize || writes[1] != SegmentedExportFrameBytes+segmentedExportFrameOverhead || writes[2] != 7+segmentedExportFrameOverhead {
		t.Fatalf("unexpected frame boundaries: %v", writes)
	}
	var decoded bytes.Buffer
	if n, err := ReadSegmentedExport(t.Context(), &staged, &decoded, segmentedTestKey, binding); err != nil || n != int64(len(plain)) || !bytes.Equal(decoded.Bytes(), plain) {
		t.Fatalf("stream round trip: got size %d, err %v, identical %v", n, err, bytes.Equal(decoded.Bytes(), plain))
	}
}

type iotestShortReader struct{ io.Reader }

func (r iotestShortReader) Read(p []byte) (int, error) {
	return r.Reader.Read(p[:min(len(p), 4096)])
}

type segmentedTestReaderError struct{ err error }

func (r segmentedTestReaderError) Read([]byte) (int, error) { return 0, r.err }

type segmentedTestReadFunc func([]byte) (int, error)

func (read segmentedTestReadFunc) Read(p []byte) (int, error) { return read(p) }

type segmentedTestWriter func([]byte) (int, error)

func (write segmentedTestWriter) Write(p []byte) (int, error) { return write(p) }

func sealSegmentedTest(t *testing.T, plain, binding []byte) []byte {
	t.Helper()
	sealed, err := EncryptSegmentedExport(plain, segmentedTestKey, binding)
	if err != nil {
		t.Fatal(err)
	}
	return sealed
}
