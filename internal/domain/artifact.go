package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
)

// CanonicalizeArtifact validates raw JSON bytes, canonicalizes key ordering and formatting,
// enforces the [1, MaxArtifactBytes] size bound, and computes the content-addressed SHA-256 hex digest.
func CanonicalizeArtifact(raw []byte) (ArtifactSubmission, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ArtifactSubmission{}, fmt.Errorf("%w: empty payload", ErrInvalidArtifact)
	}
	if len(trimmed) > MaxArtifactBytes*4 {
		return ArtifactSubmission{}, fmt.Errorf("%w: raw payload %d bytes exceeds bound", ErrArtifactTooLarge, len(trimmed))
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return ArtifactSubmission{}, fmt.Errorf("%w: %v", ErrInvalidArtifact, err)
	}

	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return ArtifactSubmission{}, fmt.Errorf("%w: trailing JSON tokens", ErrInvalidArtifact)
	}

	canonical, err := json.Marshal(decoded)
	if err != nil {
		return ArtifactSubmission{}, fmt.Errorf("%w: marshal canonical JSON: %v", ErrInvalidArtifact, err)
	}
	if len(canonical) == 0 {
		return ArtifactSubmission{}, fmt.Errorf("%w: empty canonical JSON", ErrInvalidArtifact)
	}
	if len(canonical) > MaxArtifactBytes {
		return ArtifactSubmission{}, fmt.Errorf("%w: canonical payload %d bytes exceeds %d limit",
			ErrArtifactTooLarge, len(canonical), MaxArtifactBytes)
	}

	sum := sha256.Sum256(canonical)
	return ArtifactSubmission{
		SHA256Hex: hex.EncodeToString(sum[:]),
		SizeBytes: len(canonical),
		Payload:   json.RawMessage(canonical),
	}, nil
}
