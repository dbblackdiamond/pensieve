package memory

import "time"

// MaxTime is the "+∞" sentinel used for the open end of a half-open span — an
// episode's end_time while it is still open, an assertion's valid_until while it
// is still believed (contract §6.1, §9.3). Using a concrete far-future timestamp
// instead of NULL lets the membership predicate `start <= ts < end` match open
// spans with no NULL-handling branch, identically across backends.
var MaxTime = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)

// FieldKind classifies why a projected field has (or lacks) a value in normalized
// evidence (contract §5.2). Absence is TYPED so a reader never has to guess: a nil
// value means different things depending on the kind.
type FieldKind int

const (
	// FieldPresent: the field was computed and Value is meaningful.
	FieldPresent FieldKind = iota
	// FieldAbsentNotApplicable: the field is not part of this retrieval strategy
	// (e.g. causal_role on a plain timeline_window result). Not an error, not lag.
	FieldAbsentNotApplicable
	// FieldAbsentPending: the projection that would populate this field has not yet
	// run for this record (the async tail). Distinct from a real empty value.
	FieldAbsentPending
	// FieldAbsentTombstoned: the field's backing record was retention-tiered out
	// (compressed/archived/dropped — design §16.4, spec §5.4/§13 M4). The anchor and
	// its role still surface, so a chain is not silently broken; only the snippet is
	// absent-because-tiered. Distinct from pending (not-yet-computed) and N/A.
	FieldAbsentTombstoned
)

func (k FieldKind) String() string {
	switch k {
	case FieldPresent:
		return "present"
	case FieldAbsentNotApplicable:
		return "absent-not-applicable"
	case FieldAbsentPending:
		return "absent-pending"
	case FieldAbsentTombstoned:
		return "absent-tombstoned"
	default:
		return "unknown"
	}
}

// FieldState wraps a projected field with the reason it is (or is not) present.
type FieldState[T any] struct {
	Kind  FieldKind
	Value T
}

// Present builds a populated field state.
func Present[T any](v T) FieldState[T] { return FieldState[T]{Kind: FieldPresent, Value: v} }

// AbsentNotApplicable builds a "not part of this strategy" field state.
func AbsentNotApplicable[T any]() FieldState[T] { return FieldState[T]{Kind: FieldAbsentNotApplicable} }

// AbsentPending builds a "projection not yet computed" field state.
func AbsentPending[T any]() FieldState[T] { return FieldState[T]{Kind: FieldAbsentPending} }

// AbsentTombstoned builds a "backing record retention-tiered out" field state.
func AbsentTombstoned[T any]() FieldState[T] { return FieldState[T]{Kind: FieldAbsentTombstoned} }
