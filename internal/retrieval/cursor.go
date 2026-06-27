package retrieval

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// ErrBadCursor is returned for a malformed cursor or one issued by a DIFFERENT strategy
// (§6.3: a cross-strategy cursor is rejected — the opaque token is not portable).
var ErrBadCursor = errors.New("retrieval: invalid or cross-strategy cursor")

// cursorData is the opaque keyset cursor (§6.3). For BOTH ordered scans AND the causal walk
// it is a small keyset on the total order (ts_micros, record_id) — NEVER a serialized
// visited set (which would blow header limits and grow O(n²) on cyclic graphs, §13/M5). The
// causal walk recomputes its max_depth-bounded frontier server-side each page and resumes
// after this key; the frontier never leaves the server.
type cursorData struct {
	Strategy string `json:"s"`
	TSMicros int64  `json:"t"`
	RecordID string `json:"r"`
}

// encodeCursor builds the opaque cursor for the page's last item under a strategy.
func encodeCursor(strategy string, last memory.Anchor) string {
	b, _ := json.Marshal(cursorData{Strategy: strategy, TSMicros: last.TSMicros, RecordID: last.RecordID.String()})
	return base64.RawURLEncoding.EncodeToString(b)
}

// decodeCursor parses an opaque cursor and verifies it was issued by `strategy`. An empty
// cursor means "from the beginning" (after = zero anchor, ok=false-but-no-error).
func decodeCursor(cursor, strategy string) (after cursorData, present bool, err error) {
	if cursor == "" {
		return cursorData{}, false, nil
	}
	raw, derr := base64.RawURLEncoding.DecodeString(cursor)
	if derr != nil {
		return cursorData{}, false, fmt.Errorf("%w: %v", ErrBadCursor, derr)
	}
	var cd cursorData
	if uerr := json.Unmarshal(raw, &cd); uerr != nil {
		return cursorData{}, false, fmt.Errorf("%w: %v", ErrBadCursor, uerr)
	}
	if cd.Strategy != strategy {
		return cursorData{}, false, fmt.Errorf("%w: cursor for %q used on %q", ErrBadCursor, cd.Strategy, strategy)
	}
	return cd, true, nil
}

// afterKey reports whether the anchor is strictly after the cursor key in the total order
// (ts_micros, record_id) — the resume predicate.
func (c cursorData) afterKey(a memory.Anchor) bool {
	if a.TSMicros != c.TSMicros {
		return a.TSMicros > c.TSMicros
	}
	return a.RecordID.String() > c.RecordID
}

// paginate applies the cursor (resume) and limit (bound) to ordered evidence, returning the
// page plus a NextCursor that is empty when the set is exhausted (§6.3). `evs` MUST already
// be in (ts_micros, record_id) order. A malformed/cross-strategy cursor errors (ErrBadCursor).
func paginate(evs []Evidence, strategy, cursor string, limit int) (Page, error) {
	after, present, err := decodeCursor(cursor, strategy)
	if err != nil {
		return Page{}, err
	}
	if present {
		filtered := evs[:0:0]
		for _, ev := range evs {
			if after.afterKey(ev.Anchor) {
				filtered = append(filtered, ev)
			}
		}
		evs = filtered
	}
	if limit <= 0 {
		limit = defaultPageLimit
	}
	if len(evs) > limit {
		page := evs[:limit]
		return Page{Evidence: page, NextCursor: encodeCursor(strategy, page[len(page)-1].Anchor)}, nil
	}
	return Page{Evidence: evs}, nil
}
