// Package rules is the lightweight, dependency-free BoundaryDetector for
// `make local` (design §8.4 demands a *lightweight* streaming detector; the LLM
// is a dev-only fallback). It detects explicit topic-switch markers in turn text.
// Temporal-gap and conversation-start boundaries are handled by episoded itself
// (they need no text analysis).
package rules

import "strings"

// markers are case-insensitive substrings that signal an explicit topic switch
// (design §8.2). Conservative by design (plan §11 decision #2): only obvious
// switches, to avoid over-segmenting.
var markers = []string{
	"let's switch topics",
	"lets switch topics",
	"let's switch gears",
	"changing subject",
	"change of subject",
	"change of topic",
	"new topic",
	"moving on",
	"on a different note",
	"different subject",
	"switching to",
	"back to the",
	"let's talk about something else",
}

// Detector is the rules-based boundary detector.
type Detector struct{}

// New returns a rules detector.
func New() Detector { return Detector{} }

// IsExplicitBoundary reports whether content contains an explicit topic-switch
// marker.
func (Detector) IsExplicitBoundary(content string) bool {
	lc := strings.ToLower(content)
	for _, m := range markers {
		if strings.Contains(lc, m) {
			return true
		}
	}
	return false
}
