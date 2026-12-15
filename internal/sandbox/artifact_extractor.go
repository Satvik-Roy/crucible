package sandbox

import (
	"bytes"
	"fmt"
	"io"
	"sync"

	"github.com/Satvik-Roy/crucible/internal/domain"
)

// ArtifactMarkerPrefix is the line-start stdout marker used by tasks to emit bounded JSON artifacts.
const ArtifactMarkerPrefix = "__CRUCIBLE_ARTIFACT__="

type extractLineState uint8

const (
	extractLineStart extractLineState = iota
	extractPassThrough
	extractCaptureMarker
	extractSkipLine
)

// ArtifactExtractor wraps a downstream stdout io.Writer (typically BoundedLogSink.StdoutWriter()),
// intercepts at most one line prefixed by __CRUCIBLE_ARTIFACT__= within O(maxBytes) memory,
// and streams all other stdout lines directly through without line buffering.
type ArtifactExtractor struct {
	downstream io.Writer
	maxBytes   int

	mu          sync.Mutex
	state       extractLineState
	prefixBuf   []byte
	markerBuf   []byte
	markerSeen  bool
	rawArtifact []byte
	artifactErr error
	finalized   bool
}

// NewArtifactExtractor constructs an ArtifactExtractor forwarding normal stdout to downstream.
func NewArtifactExtractor(downstream io.Writer, maxBytes int) *ArtifactExtractor {
	if maxBytes <= 0 {
		maxBytes = domain.MaxArtifactBytes
	}
	return &ArtifactExtractor{
		downstream: downstream,
		maxBytes:   maxBytes,
		state:      extractLineStart,
		prefixBuf:  make([]byte, 0, len(ArtifactMarkerPrefix)),
	}
}

// Write inspects incoming stdout chunks byte-by-line-start without buffering non-marker lines.
func (e *ArtifactExtractor) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	i := 0
	for i < len(p) {
		switch e.state {
		case extractLineStart:
			b := p[i]
			expected := ArtifactMarkerPrefix[len(e.prefixBuf)]
			if b == expected {
				e.prefixBuf = append(e.prefixBuf, b)
				i++
				if len(e.prefixBuf) == len(ArtifactMarkerPrefix) {
					e.prefixBuf = e.prefixBuf[:0]
					if e.markerSeen {
						if e.artifactErr == nil {
							e.artifactErr = fmt.Errorf("%w: multiple %s lines emitted",
								domain.ErrDuplicateArtifact, ArtifactMarkerPrefix)
						}
						e.state = extractSkipLine
					} else {
						e.markerSeen = true
						e.markerBuf = e.markerBuf[:0]
						e.state = extractCaptureMarker
					}
				}
				continue
			}

			// Mismatch at line start: flush partial prefix match and switch to direct streaming.
			if len(e.prefixBuf) > 0 {
				if err := e.writeDownstream(e.prefixBuf); err != nil {
					return i, err
				}
				e.prefixBuf = e.prefixBuf[:0]
			}
			e.state = extractPassThrough

		case extractPassThrough:
			nlIdx := bytes.IndexByte(p[i:], '\n')
			if nlIdx >= 0 {
				end := i + nlIdx + 1
				if err := e.writeDownstream(p[i:end]); err != nil {
					return i, err
				}
				i = end
				e.state = extractLineStart
			} else {
				if err := e.writeDownstream(p[i:]); err != nil {
					return i, err
				}
				i = len(p)
			}

		case extractCaptureMarker:
			nlIdx := bytes.IndexByte(p[i:], '\n')
			var segment []byte
			ended := false
			if nlIdx >= 0 {
				segment = p[i : i+nlIdx]
				i = i + nlIdx + 1
				ended = true
			} else {
				segment = p[i:]
				i = len(p)
			}

			rawLimit := e.maxBytes + 1 // Allow 1 byte headroom for CRLF '\r' checked on finalize.
			if len(e.markerBuf)+len(segment) > rawLimit {
				e.markerBuf = nil
				if e.artifactErr == nil {
					e.artifactErr = fmt.Errorf("%w: artifact marker exceeds %d byte cap",
						domain.ErrArtifactTooLarge, e.maxBytes)
				}
				if ended {
					e.state = extractLineStart
				} else {
					e.state = extractSkipLine
				}
				continue
			}

			e.markerBuf = append(e.markerBuf, segment...)
			if ended {
				e.completeCapturedLine()
				e.state = extractLineStart
			}

		case extractSkipLine:
			nlIdx := bytes.IndexByte(p[i:], '\n')
			if nlIdx >= 0 {
				i = i + nlIdx + 1
				e.state = extractLineStart
			} else {
				i = len(p)
			}
		}
	}

	return len(p), nil
}

// Finalize flushes any partial non-marker prefix at EOF, closes any unterminated marker line,
// and validates + canonicalizes the extracted artifact if one was emitted.
func (e *ArtifactExtractor) Finalize() (*domain.ArtifactSubmission, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if !e.finalized {
		e.finalized = true
		if len(e.prefixBuf) > 0 {
			if err := e.writeDownstream(e.prefixBuf); err != nil {
				return nil, err
			}
			e.prefixBuf = e.prefixBuf[:0]
		}
		if e.state == extractCaptureMarker {
			e.completeCapturedLine()
			e.state = extractLineStart
		}
	}

	if e.artifactErr != nil {
		return nil, e.artifactErr
	}
	if !e.markerSeen {
		return nil, nil
	}

	sub, err := domain.CanonicalizeArtifact(e.rawArtifact)
	if err != nil {
		return nil, err
	}
	return &sub, nil
}

func (e *ArtifactExtractor) completeCapturedLine() {
	trimmed := bytes.TrimSuffix(e.markerBuf, []byte{'\r'})
	if len(trimmed) > e.maxBytes {
		if e.artifactErr == nil {
			e.artifactErr = fmt.Errorf("%w: artifact payload %d bytes exceeds %d limit",
				domain.ErrArtifactTooLarge, len(trimmed), e.maxBytes)
		}
		e.markerBuf = nil
		return
	}
	e.rawArtifact = make([]byte, len(trimmed))
	copy(e.rawArtifact, trimmed)
	e.markerBuf = nil
}

func (e *ArtifactExtractor) writeDownstream(data []byte) error {
	if e.downstream == nil || len(data) == 0 {
		return nil
	}
	n, err := e.downstream.Write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}
