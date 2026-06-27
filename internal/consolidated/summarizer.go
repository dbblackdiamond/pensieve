package consolidated

import (
	"context"

	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// SummarizerInput is the consolidation input set (design §16.2): the episode, its ordered
// member turns, and the prior (superseded) consolidation if any. Causal links and
// assertions (§16.2) are a dev follow-on; the MVP summarizes from the turns.
type SummarizerInput struct {
	Episode episode.Episode
	Records []*memory.TimelineRecord // ordered raw-turn members
	Prior   *ConsolidatedMemory      // the prior active consolidation, nil if first generation
}

// Summary is one consolidation's output (design §16.3). The text is the narrative; the
// derived fields drive retention/projection. All of it is written to the episode_summary
// ledger record (its SOLE home, §3.2) and read back so a re-drive cannot split-brain.
type Summary struct {
	Text          string
	Topics        []string
	Pivotal       []memory.Anchor // pivotal turns (§5.3), full anchors
	RetentionTier RetentionTier
}

// Summarizer compresses an episode into a higher-level Summary (design §16.1). A local
// deterministic stub implements it (zero-dep); a real LLM is a dev drop-in behind the
// same port. Per §3.2 the daemon runs it at most once per (episode, generation) — a
// re-drive reads the existing summary back instead of re-running the model.
type Summarizer interface {
	// Version returns the summarizer/model identifier (cheap, side-effect-free).
	Version() string
	// Summarize turns ordered episode members into a Summary.
	Summarize(ctx context.Context, in SummarizerInput) (Summary, error)
}
