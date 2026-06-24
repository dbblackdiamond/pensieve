// Package stub is a deterministic, LLM-free Extractor for `make local` and unit
// tests — the structured-extraction counterpart of embedd's stub embedder. It
// does NOT aim for extraction quality; it aims for reproducible, non-trivial
// output (a real graph-sync payload) so the substrate's idempotency, retry, and
// replace-by-job behaviour are testable. The real model is a dev drop-in behind
// the same enrichment.Extractor port. See the Phase-3 spec §5.5.
package stub

import (
	"context"
	"strings"
	"unicode"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Version is the stub's model identifier, stamped on every output and part of the
// job key. A bump here forks new jobs (recluster-on-reembed analogue).
const Version = "stub-extract-v1"

// Extractor is the deterministic stub. It holds no state, so the zero value is
// usable; New exists for symmetry with the other adapters.
type Extractor struct{}

// New returns the stub extractor.
func New() *Extractor { return &Extractor{} }

// Version implements enrichment.Extractor. Cheap and side-effect-free, so it can
// be read before claiming a job (the job key needs it).
func (*Extractor) Version() string { return Version }

// claimVerbs are first-person predicates the stub recognises as a user claim
// ("I prefer dark roast" -> user/prefers/dark roast). Ordered for determinism.
var claimVerbs = []string{"prefer", "like", "love", "hate", "want", "need", "use", "chose", "decided", "believe"}

// Extract implements enrichment.Extractor deterministically:
//   - entities  = distinct Capitalised tokens, in first-occurrence order;
//   - claims    = "I <verb> <object>" first-person statements;
//   - relations = co-occurrence edges between consecutive entities.
//
// Confidence is a fixed per-kind constant (the stub does not score), so output is
// fully reproducible for a given input.
func (*Extractor) Extract(_ context.Context, rec *memory.TimelineRecord) (enrichment.Extraction, error) {
	text := rec.Content
	if rec.Summary != "" {
		text = rec.Summary
	}
	words := strings.Fields(text)

	var ex enrichment.Extraction

	// Entities: distinct capitalised tokens (len > 1), first-occurrence order.
	seen := make(map[string]bool)
	var entityNames []string
	for _, w := range words {
		tok := strings.TrimFunc(w, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
		if len(tok) < 2 || !startsUpper(tok) {
			continue
		}
		if seen[tok] {
			continue
		}
		seen[tok] = true
		entityNames = append(entityNames, tok)
		ex.Entities = append(ex.Entities, enrichment.Entity{Name: tok, Confidence: 0.9})
	}

	// Claims: a first-person "I <verb> <rest>" statement. Lowercased scan; the
	// object is the remainder of the (whitespace-normalised) sentence after the verb.
	lower := strings.ToLower(text)
	for _, verb := range claimVerbs {
		needle := "i " + verb + " "
		idx := strings.Index(lower, needle)
		if idx < 0 {
			continue
		}
		rest := strings.TrimSpace(text[idx+len(needle):])
		rest = firstClause(rest)
		if rest == "" {
			continue
		}
		ex.Claims = append(ex.Claims, enrichment.Claim{
			Subject:    "user",
			Predicate:  verb,
			Object:     rest,
			Confidence: 0.7,
		})
	}

	// Relations: co-occurrence edges between consecutive distinct entities.
	for i := 0; i+1 < len(entityNames); i++ {
		ex.Relations = append(ex.Relations, enrichment.Relation{
			SubjectEntity: entityNames[i],
			RelationType:  "co_occurs_with",
			ObjectEntity:  entityNames[i+1],
			Confidence:    0.5,
		})
	}

	return ex, nil
}

func startsUpper(s string) bool {
	for _, r := range s {
		return unicode.IsUpper(r)
	}
	return false
}

// firstClause trims the object to the first clause (up to a sentence/clause
// terminator), so "dark roast, but tea is fine" -> "dark roast".
func firstClause(s string) string {
	if i := strings.IndexAny(s, ".,;!?\n"); i >= 0 {
		s = s[:i]
	}
	return strings.TrimSpace(s)
}
