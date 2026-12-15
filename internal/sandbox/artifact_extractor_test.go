package sandbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/Satvik-Roy/crucible/internal/domain"
)

func TestArtifactExtractor_ValidMarkerAndNormalLogs(t *testing.T) {
	var out bytes.Buffer
	ext := NewArtifactExtractor(&out, domain.MaxArtifactBytes)

	stream := "booting eval\n__CRUCIBLE_ARTIFACT__={\"b\":2,\"a\":1}\ndone\n"
	// Feed in awkward 3-byte chunks to verify split marker handling.
	for i := 0; i < len(stream); i += 3 {
		end := i + 3
		if end > len(stream) {
			end = len(stream)
		}
		n, err := ext.Write([]byte(stream[i:end]))
		if err != nil || n != end-i {
			t.Fatalf("Write chunk failed: n=%d err=%v", n, err)
		}
	}

	art, err := ext.Finalize()
	if err != nil {
		t.Fatalf("Finalize returned unexpected error: %v", err)
	}
	if art == nil {
		t.Fatalf("expected extracted artifact, got nil")
	}
	if string(art.Payload) != `{"a":1,"b":2}` {
		t.Fatalf("expected canonicalized JSON {\"a\":1,\"b\":2}, got %s", string(art.Payload))
	}
	if len(art.SHA256Hex) != 64 || art.SizeBytes != len(`{"a":1,"b":2}`) {
		t.Fatalf("unexpected artifact metadata: %+v", art)
	}
	if got := out.String(); got != "booting eval\ndone\n" {
		t.Fatalf("expected marker stripped from downstream logs, got %q", got)
	}
}

func TestArtifactExtractor_NoTrailingNewlineAndCRLF(t *testing.T) {
	var out bytes.Buffer
	ext := NewArtifactExtractor(&out, domain.MaxArtifactBytes)
	if _, err := ext.Write([]byte("line1\r\n__CRUCIBLE_ARTIFACT__={\"winner\":\"model_beta\"}\r")); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	art, err := ext.Finalize()
	if err != nil {
		t.Fatalf("Finalize failed: %v", err)
	}
	if art == nil || string(art.Payload) != `{"winner":"model_beta"}` {
		t.Fatalf("unexpected artifact: %+v", art)
	}
	if out.String() != "line1\r\n" {
		t.Fatalf("unexpected downstream stdout: %q", out.String())
	}
}

func TestArtifactExtractor_PartialPrefixFalsePositives(t *testing.T) {
	var out bytes.Buffer
	ext := NewArtifactExtractor(&out, domain.MaxArtifactBytes)

	inputs := "__CRUCIBLE_ARTIFACTS=not_marker\n__CRUCIBLE_ARTIFACT__X=typo\n__CRU"
	if _, err := ext.Write([]byte(inputs)); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	art, err := ext.Finalize()
	if err != nil {
		t.Fatalf("Finalize failed: %v", err)
	}
	if art != nil {
		t.Fatalf("expected nil artifact, got %+v", art)
	}
	if out.String() != inputs {
		t.Fatalf("expected exact pass-through of partial prefixes %q, got %q", inputs, out.String())
	}
}

func TestArtifactExtractor_RejectsDuplicateInvalidAndOversize(t *testing.T) {
	t.Run("duplicate", func(t *testing.T) {
		var out bytes.Buffer
		ext := NewArtifactExtractor(&out, domain.MaxArtifactBytes)
		_, _ = ext.Write([]byte("__CRUCIBLE_ARTIFACT__={\"x\":1}\n__CRUCIBLE_ARTIFACT__={\"x\":2}\nnormal\n"))
		_, err := ext.Finalize()
		if !errors.Is(err, domain.ErrDuplicateArtifact) {
			t.Fatalf("expected ErrDuplicateArtifact, got %v", err)
		}
		if out.String() != "normal\n" {
			t.Fatalf("expected normal log preserved, got %q", out.String())
		}
	})

	t.Run("invalid_json", func(t *testing.T) {
		var out bytes.Buffer
		ext := NewArtifactExtractor(&out, domain.MaxArtifactBytes)
		_, _ = ext.Write([]byte("__CRUCIBLE_ARTIFACT__={not-valid-json\n"))
		_, err := ext.Finalize()
		if !errors.Is(err, domain.ErrInvalidArtifact) {
			t.Fatalf("expected ErrInvalidArtifact, got %v", err)
		}
	})

	t.Run("exact_64k_ok_and_64k_plus_1_fails", func(t *testing.T) {
		// {"d":"..."} -> 8 wrapper bytes + payload bytes
		exactVal := strings.Repeat("a", domain.MaxArtifactBytes-8)
		exactJSON, _ := json.Marshal(map[string]string{"d": exactVal})
		if len(exactJSON) != domain.MaxArtifactBytes {
			t.Fatalf("expected exact %d bytes, got %d", domain.MaxArtifactBytes, len(exactJSON))
		}

		var outOK bytes.Buffer
		extOK := NewArtifactExtractor(&outOK, domain.MaxArtifactBytes)
		_, _ = extOK.Write([]byte(ArtifactMarkerPrefix))
		_, _ = extOK.Write(exactJSON)
		_, _ = extOK.Write([]byte("\r\n"))
		art, err := extOK.Finalize()
		if err != nil || art == nil || art.SizeBytes != domain.MaxArtifactBytes {
			t.Fatalf("expected exact 64KiB artifact to succeed, got art=%+v err=%v", art, err)
		}

		var outBig bytes.Buffer
		extBig := NewArtifactExtractor(&outBig, domain.MaxArtifactBytes)
		overVal := strings.Repeat("a", domain.MaxArtifactBytes-7)
		overJSON, _ := json.Marshal(map[string]string{"d": overVal})
		_, _ = extBig.Write([]byte(ArtifactMarkerPrefix))
		_, _ = extBig.Write(overJSON)
		_, _ = extBig.Write([]byte("\n"))
		_, err = extBig.Finalize()
		if !errors.Is(err, domain.ErrArtifactTooLarge) {
			t.Fatalf("expected ErrArtifactTooLarge for 64KiB+1, got %v", err)
		}
	})

	t.Run("10mb_single_line_marker_and_stdout_flood_bounded", func(t *testing.T) {
		ext := NewArtifactExtractor(nil, domain.MaxArtifactBytes)
		big := bytes.Repeat([]byte("Z"), 10*1024*1024)
		// 10 MiB normal single line without newline.
		if _, err := ext.Write(big); err != nil {
			t.Fatalf("Write big normal failed: %v", err)
		}
		_, _ = ext.Write([]byte("\n"))
		// 10 MiB marker line flood without newline.
		_, _ = ext.Write([]byte(ArtifactMarkerPrefix))
		_, _ = ext.Write(big)
		_, _ = ext.Write([]byte("\n"))

		if cap(ext.markerBuf) > domain.MaxArtifactBytes+4096 {
			t.Fatalf("markerBuf grew beyond O(maxBytes): %d", cap(ext.markerBuf))
		}
		_, err := ext.Finalize()
		if !errors.Is(err, domain.ErrArtifactTooLarge) {
			t.Fatalf("expected ErrArtifactTooLarge on 10MiB marker flood, got %v", err)
		}
	})
}
