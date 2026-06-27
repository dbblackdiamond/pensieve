// Package stub is a deterministic, zero-dependency Summarizer for `make local` and unit
// tests. It is extractive (no model): the narrative is the joined member snippets, topics
// are the most frequent salient words, and pivotal turns are those that look like
// decisions/corrections (the §15.3 heuristics, kept simple and deterministic). A real LLM
// summarizer is a dev drop-in behind the same consolidated.Summarizer port.
package stub

import (
	"context"
	"sort"
	"strings"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Version is part of nothing persisted as a key, but mirrors the other ports' contract.
const version = "stub-consolidate-v1"

// Summarizer is the deterministic extractive stub.
type Summarizer struct{}

// New returns a stub summarizer.
func New() *Summarizer { return &Summarizer{} }

// Version implements consolidated.Summarizer.
func (s *Summarizer) Version() string { return version }

// pivotalMarkers are the lower-cased cues a decision/correction/goal-completion turn
// tends to contain (design §8.2/§15.3). Deterministic and conservative.
var pivotalMarkers = []string{
	"decide", "decided", "decision", "let's", "lets ", "we'll", "choose", "chose",
	"conclusion", "agreed", "actually", "correction", "instead", "final",
}

// Summarize implements consolidated.Summarizer.
func (s *Summarizer) Summarize(ctx context.Context, in consolidated.SummarizerInput) (consolidated.Summary, error) {
	if err := ctx.Err(); err != nil {
		return consolidated.Summary{}, err
	}
	var snippets []string
	var pivotal []memory.Anchor
	wordFreq := make(map[string]int)

	for _, rec := range in.Records {
		text := strings.TrimSpace(snippet(rec))
		if text == "" {
			continue
		}
		snippets = append(snippets, text)
		if isPivotal(text) {
			pivotal = append(pivotal, rec.Anchor())
		}
		for _, w := range salientWords(text) {
			wordFreq[w]++
		}
	}

	summary := consolidated.Summary{
		Text:          buildNarrative(in.Episode.TopicSummary, snippets),
		Topics:        topTopics(wordFreq, 5),
		Pivotal:       pivotal,
		RetentionTier: consolidated.TierRecent,
	}
	return summary, nil
}

func snippet(rec *memory.TimelineRecord) string {
	if rec.Summary != "" {
		return rec.Summary
	}
	return rec.Content
}

func buildNarrative(topic string, snippets []string) string {
	var b strings.Builder
	b.WriteString("Episode summary")
	if topic != "" {
		b.WriteString(" (" + topic + ")")
	}
	b.WriteString(": ")
	b.WriteString(strings.Join(snippets, " | "))
	return b.String()
}

func isPivotal(lower string) bool {
	l := strings.ToLower(lower)
	for _, m := range pivotalMarkers {
		if strings.Contains(l, m) {
			return true
		}
	}
	return false
}

// salientWords lower-cases, splits on non-letters, and drops stopwords + very short words.
func salientWords(text string) []string {
	var out []string
	for _, raw := range strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !(r >= 'a' && r <= 'z') && !(r >= '0' && r <= '9')
	}) {
		if len(raw) < 4 || stopwords[raw] {
			continue
		}
		out = append(out, raw)
	}
	return out
}

// topTopics returns the n most frequent words, ties broken alphabetically for determinism.
func topTopics(freq map[string]int, n int) []string {
	type wc struct {
		word  string
		count int
	}
	all := make([]wc, 0, len(freq))
	for w, c := range freq {
		all = append(all, wc{w, c})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].count != all[j].count {
			return all[i].count > all[j].count
		}
		return all[i].word < all[j].word
	})
	if len(all) > n {
		all = all[:n]
	}
	out := make([]string, len(all))
	for i, w := range all {
		out[i] = w.word
	}
	return out
}

var stopwords = map[string]bool{
	"this": true, "that": true, "with": true, "from": true, "have": true, "been": true,
	"they": true, "them": true, "then": true, "there": true, "their": true, "would": true,
	"about": true, "which": true, "should": true, "could": true, "what": true, "when": true,
	"will": true, "your": true, "yours": true, "into": true, "than": true, "were": true,
}
