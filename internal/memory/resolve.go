package memory

// ResolveKind is the outcome of resolving one Anchor against the ledger.
type ResolveKind int

const (
	// ResolveMissing means no record was ever written for this anchor (or it was
	// hard-deleted without a tombstone). Above the retention horizon this is an
	// integrity orphan; below it, it is expected.
	ResolveMissing ResolveKind = iota
	// ResolveFound means the record is present and returned.
	ResolveFound
	// ResolveTombstoned means the record was legitimately tiered out by retention
	// (compressed/archived/dropped); Tier names which.
	ResolveTombstoned
)

func (k ResolveKind) String() string {
	switch k {
	case ResolveFound:
		return "found"
	case ResolveTombstoned:
		return "tombstoned"
	default:
		return "missing"
	}
}

// ResolveResult is one slot of a Resolve call, index-aligned to the input anchors.
type ResolveResult struct {
	Anchor Anchor
	Kind   ResolveKind
	Record *TimelineRecord // set iff Kind == ResolveFound
	Tier   string          // set iff Kind == ResolveTombstoned
}
