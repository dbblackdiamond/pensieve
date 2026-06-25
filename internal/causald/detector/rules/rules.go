// Package rules is the lightweight, dependency-free causal-link detector for
// `make local` (design §11.4 fast path; §21.3 demands conservative detection —
// explicit references and obvious continuations only). An LLM detector for the
// cold path / longer-range inference is a dev-only drop-in behind the same port.
//
// It inspects a later record against a backward window of earlier records and emits
// only explicitly-signalled links, so false positives are rare by construction.
package rules

import (
	"strings"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// backRefPhrases signal that a later turn explicitly refers to an earlier one.
var backRefPhrases = []string{
	"as i said earlier",
	"as i mentioned",
	"like i mentioned",
	"as mentioned earlier",
	"as i said before",
	"you said earlier",
	"you mentioned",
	"earlier you said",
	"as we discussed",
	"as discussed earlier",
	"going back to what",
	"referring back to",
}

// continuationPhrases signal that a later turn resumes a prior thread.
var continuationPhrases = []string{
	"as we were discussing",
	"continuing our discussion",
	"to continue",
	"picking up where we left off",
	"coming back to",
	"circling back",
	"to pick up where",
	"resuming our",
}

// Detector is the rules-based causal detector.
type Detector struct{}

// New returns a rules detector.
func New() Detector { return Detector{} }

// Version identifies the detector; it is part of the deterministic causal_link_id
// so a detector change forks new ids (mirrors the extractor model_version).
func (Detector) Version() string { return "rules-causal-v1" }

// Detect inspects the later record `rec` against `window` (the earlier records of
// the same conversation, ascending by time, NOT including rec) and returns the
// links rec should create. The Target is the nearest earlier raw_turn — the
// conservative local interpretation of "the thing being referred to". Returns nil
// when no explicit signal is present (the common case).
func (Detector) Detect(rec *memory.TimelineRecord, window []*memory.TimelineRecord) []causal.Detection {
	if rec.RecordType != memory.RecordTypeRawTurn {
		return nil
	}
	target := nearestEarlierTurn(window)
	if target == nil {
		return nil // nothing to link to
	}
	lc := strings.ToLower(rec.Content)

	if phrase, ok := firstMatch(lc, backRefPhrases); ok {
		return []causal.Detection{{Target: target, LinkType: causal.LinkBackReference, Confidence: 0.8, Evidence: phrase}}
	}
	if phrase, ok := firstMatch(lc, continuationPhrases); ok {
		return []causal.Detection{{Target: target, LinkType: causal.LinkContinuation, Confidence: 0.7, Evidence: phrase}}
	}
	return nil
}

// nearestEarlierTurn returns the most recent raw_turn in the ascending window.
func nearestEarlierTurn(window []*memory.TimelineRecord) *memory.TimelineRecord {
	for i := len(window) - 1; i >= 0; i-- {
		if window[i].RecordType == memory.RecordTypeRawTurn {
			return window[i]
		}
	}
	return nil
}

func firstMatch(lc string, phrases []string) (string, bool) {
	for _, p := range phrases {
		if strings.Contains(lc, p) {
			return p, true
		}
	}
	return "", false
}
