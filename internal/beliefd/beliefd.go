// Package beliefd is the bi-temporal belief daemon (design §12). It promotes
// extracted_claims into assertions and detects supersession of FUNCTIONAL predicates
// (§7.2). It consumes group "beliefd" but GATES on extraction_status='done' — it
// needs enrichd's claims, and the two daemons run independently on the fan-out — so
// a record whose extraction is not yet done is re-DEFERRED (left belief_status
// pending) and re-driven by a pending-sweep, NOT processed against an empty claim
// set (§13/F3/F9).
//
// Supersession is the single-stamp, ledger-first transaction (§4.5): append the
// assertion_revised record (deterministic IdempotencyKey), take decision_time from
// the Anchor it returns, then the AssertionStore tx. Content is never mutated in
// place (§4.1). See docs/specs/2026-06-23-phase-4-causality-graph-belief.md §7.
package beliefd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/beliefd/supersession"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// ConsumerGroup is the consumer-group name beliefd reads under (fan-out).
const ConsumerGroup = "beliefd"

const (
	defaultMinConfidence = 0.5
	defaultSweepInterval = 30 * time.Second
	defaultBatch         = 32
	defaultSweepLimit    = 128
)

// Consumer pulls enrichment tasks (fan-out group).
type Consumer interface {
	Consume(ctx context.Context, group string, max int) ([]queue.EnrichmentTask, error)
}

// Timeline resolves records and appends assertion_created/assertion_revised markers.
type Timeline interface {
	Resolve(ctx context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error)
	Append(ctx context.Context, rec *memory.TimelineRecord) (memory.Anchor, error)
}

// Processing reads extraction/belief status for the gate + idempotent skip + sweep.
type Processing interface {
	GetProcessingState(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]meta.ProcessingState, error)
	SetStageStatus(ctx context.Context, anchor memory.Anchor, stage meta.Stage, status meta.StageStatus, errMsg string) error
	ListPendingReady(ctx context.Context, stage, dependsOn meta.Stage, limit int) ([]memory.Anchor, error)
}

// Config wires the daemon's collaborators.
type Config struct {
	Consumer      Consumer
	Timeline      Timeline
	Claims        enrichment.ClaimReader
	Store         belief.Store
	Proc          Processing
	MinConfidence float64
	SweepInterval time.Duration
	BatchSize     int
	Clock         func() time.Time
	// Decider decides which existing active belief (if any) a new functional-predicate
	// claim supersedes. Defaults to the lexical supersession.Deterministic; dev wires
	// the LLM decider. Only consulted for functional predicates (§7.2).
	Decider supersession.Decider
}

// Daemon is the belief daemon.
type Daemon struct {
	consumer  Consumer
	timeline  Timeline
	claims    enrichment.ClaimReader
	store     belief.Store
	proc      Processing
	minConf   float64
	sweepEach time.Duration
	batch     int
	clock     func() time.Time
	decider   supersession.Decider
}

// New builds the belief daemon, applying defaults.
func New(cfg Config) *Daemon {
	d := &Daemon{
		consumer:  cfg.Consumer,
		timeline:  cfg.Timeline,
		claims:    cfg.Claims,
		store:     cfg.Store,
		proc:      cfg.Proc,
		minConf:   cfg.MinConfidence,
		sweepEach: cfg.SweepInterval,
		batch:     cfg.BatchSize,
		clock:     cfg.Clock,
		decider:   cfg.Decider,
	}
	if d.decider == nil {
		d.decider = supersession.Deterministic{}
	}
	if d.minConf <= 0 {
		d.minConf = defaultMinConfidence
	}
	if d.sweepEach <= 0 {
		d.sweepEach = defaultSweepInterval
	}
	if d.batch <= 0 {
		d.batch = defaultBatch
	}
	if d.clock == nil {
		d.clock = time.Now
	}
	return d
}

// Run drives the consume loop plus the pending-sweep (which re-drives records whose
// extraction had not finished when first consumed) until ctx is cancelled.
func (d *Daemon) Run(ctx context.Context) error {
	go d.sweepLoop(ctx)
	for {
		batch, err := d.consumer.Consume(ctx, ConsumerGroup, d.batch)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			return fmt.Errorf("beliefd consume: %w", err)
		}
		if err := d.ProcessBatch(ctx, batch); err != nil {
			return err
		}
	}
}

// sweepLoop periodically re-drives belief-pending records whose extraction has since
// completed (the enrichd->beliefd ordering heal, §13/F9).
func (d *Daemon) sweepLoop(ctx context.Context) {
	ticker := time.NewTicker(d.sweepEach)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := d.Sweep(ctx); err != nil && ctx.Err() == nil {
				logging.Logger().Warn("beliefd sweep failed", "error", err)
			}
		}
	}
}

// Sweep re-processes belief-pending records whose extraction is DONE. Using the
// dependency-aware ListPendingReady (not a plain ListPending(belief)) is what keeps the
// sweep non-starving: records still blocked on extraction are excluded by the query, so
// a backlog of extraction-pending records at the head of the timeline cannot fill the
// limit window and shadow records that are ready to promote (the bug that left belief
// stuck at 0 promotions behind a large extraction backlog). Exported so the deferral
// heal is testable without the ticker.
func (d *Daemon) Sweep(ctx context.Context) error {
	ready, err := d.proc.ListPendingReady(ctx, meta.StageBelief, meta.StageExtraction, defaultSweepLimit)
	if err != nil {
		return err
	}
	return d.processAnchors(ctx, ready)
}

// ProcessBatch processes a batch of consumed tasks. Exported so tests can drive a
// single batch deterministically.
func (d *Daemon) ProcessBatch(ctx context.Context, tasks []queue.EnrichmentTask) error {
	anchors := make([]memory.Anchor, len(tasks))
	for i, t := range tasks {
		anchors[i] = t.Anchor
	}
	return d.processAnchors(ctx, anchors)
}

func (d *Daemon) processAnchors(ctx context.Context, anchors []memory.Anchor) error {
	if len(anchors) == 0 {
		return nil
	}
	states, err := d.proc.GetProcessingState(ctx, anchors)
	if err != nil {
		return fmt.Errorf("beliefd get processing state: %w", err)
	}
	for _, a := range anchors {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		st := states[a]
		if st.BeliefStatus == meta.StatusDone {
			continue // idempotent skip
		}
		if st.ExtractionStatus != meta.StatusDone {
			continue // GATE: extraction not finished — re-defer (leave belief pending)
		}
		if err := d.process(ctx, a); err != nil {
			_ = d.proc.SetStageStatus(ctx, a, meta.StageBelief, meta.StatusFailed, err.Error())
		}
	}
	return nil
}

// process promotes/supersedes the claims of one record.
func (d *Daemon) process(ctx context.Context, anchor memory.Anchor) error {
	res, err := d.timeline.Resolve(ctx, []memory.Anchor{anchor})
	if err != nil {
		return fmt.Errorf("resolve: %w", err)
	}
	if len(res) == 0 || res[0].Kind != memory.ResolveFound {
		return nil // not visible — leave pending
	}
	rec := res[0].Record
	if rec.RecordType != memory.RecordTypeRawTurn {
		return d.store.CompleteBelief(ctx, anchor)
	}

	claims, err := d.claims.ClaimsForAnchor(ctx, anchor)
	if err != nil {
		return fmt.Errorf("claims for anchor: %w", err)
	}
	// Write every promotable claim FIRST; only then mark the record's belief stage
	// done (CompleteBelief). Flipping per-claim would mark the record done after the
	// first claim — a re-drive would then skip an unwritten later claim (§13/F-multi).
	for _, c := range filterByConfidence(claims, d.minConf) {
		if err := d.handleClaim(ctx, rec, c); err != nil {
			return err // belief_status stays pending; re-drive retries (idempotent)
		}
	}
	return d.store.CompleteBelief(ctx, anchor)
}

// handleClaim promotes a claim, superseding an existing active functional belief if
// the new value replaces it.
func (d *Daemon) handleClaim(ctx context.Context, rec *memory.TimelineRecord, c enrichment.Claim) error {
	src := rec.Anchor()
	newA := belief.Assertion{
		ClaimID:       belief.DeterministicClaimID(rec.ParticipantID, c.Subject, c.Predicate, c.Object, src),
		Source:        src,
		ParticipantID: rec.ParticipantID,
		Subject:       c.Subject,
		Predicate:     c.Predicate,
		Object:        c.Object,
		Confidence:    c.Confidence,
		ValidFrom:     rec.TimestampStart,
		ValidUntil:    memory.MaxTime,
		Status:        belief.StatusActive,
		CreatedAt:     d.clock().UTC(),
	}

	// Supersession only applies to FUNCTIONAL predicates (§7.2). For everything else
	// the claim is additive (a user can like many things) and never supersedes.
	if belief.IsFunctional(c.Predicate) {
		existing, err := d.store.ActiveBySubjectPredicate(ctx, rec.ParticipantID, c.Subject, c.Predicate)
		if err != nil {
			return fmt.Errorf("supersession lookup: %w", err)
		}
		old, ok, err := d.decider.Superseded(ctx, c, existing)
		if err != nil {
			return fmt.Errorf("supersession decision: %w", err)
		}
		if ok {
			return d.supersede(ctx, rec, old, newA)
		}
	}
	return d.promote(ctx, rec, newA)
}

// promote appends an assertion_created record (ledger-first) and inserts the active
// assertion + 'created' revision.
func (d *Daemon) promote(ctx context.Context, rec *memory.TimelineRecord, a belief.Assertion) error {
	// Ledger-first: the assertion_created record, stamped at the source record's time
	// (decision_time for a 'created' belief is when it was stated).
	decisionAnchor, err := d.appendAssertionRecord(ctx, rec, a, memory.RecordTypeAssertionCreated)
	if err != nil {
		return err
	}
	rev := belief.Revision{
		RevisionID:     belief.DeterministicRevisionID(a.ClaimID, uuid.Nil, belief.ChangeCreated),
		ClaimID:        a.ClaimID,
		ParticipantID:  a.ParticipantID,
		Subject:        a.Subject,
		Predicate:      a.Predicate,
		Object:         a.Object,
		ChangeType:     belief.ChangeCreated,
		NewStatus:      belief.StatusActive,
		ValidFrom:      a.ValidFrom,
		ValidUntil:     a.ValidUntil,
		DecisionTime:   decisionAnchor.Time(),
		EvidenceAnchor: a.Source,
		Confidence:     a.Confidence,
		CreatedAt:      d.clock().UTC(),
	}
	ev, err := beliefEvent(enrichment.EventRevises, a, nil)
	if err != nil {
		return err
	}
	return d.store.PromoteClaim(ctx, a, rev, []enrichment.GraphSyncEvent{ev})
}

// supersede runs the single-stamp ledger-first supersession transaction.
func (d *Daemon) supersede(ctx context.Context, rec *memory.TimelineRecord, old, newA belief.Assertion) error {
	// Ledger-first: the assertion_revised record; the Anchor it returns is the SINGLE
	// stamp used for decision_time AND the new belief's valid_from (§4.5).
	revisedAnchor, err := d.appendAssertionRecord(ctx, rec, newA, memory.RecordTypeAssertionRevised)
	if err != nil {
		return err
	}
	decisionTime := revisedAnchor.Time()
	newA.ValidFrom = decisionTime // new belief becomes true as of the correction

	rev := belief.Revision{
		RevisionID:     belief.DeterministicRevisionID(old.ClaimID, newA.ClaimID, belief.ChangeSuperseded),
		ClaimID:        old.ClaimID,
		ParticipantID:  old.ParticipantID,
		Subject:        old.Subject,
		Predicate:      old.Predicate,
		Object:         old.Object, // content snapshot AS OF this change (the OLD value)
		ChangeType:     belief.ChangeSuperseded,
		PriorStatus:    belief.StatusActive,
		NewStatus:      belief.StatusSuperseded,
		ValidFrom:      old.ValidFrom,
		ValidUntil:     decisionTime,
		DecisionTime:   decisionTime,
		EvidenceAnchor: newA.Source,
		Confidence:     old.Confidence,
		CreatedAt:      d.clock().UTC(),
	}
	ev, err := beliefEvent(enrichment.EventSupersedes, newA, &old)
	if err != nil {
		return err
	}
	return d.store.Supersede(ctx, old.ClaimID, decisionTime, newA, rev, []enrichment.GraphSyncEvent{ev})
}

// appendAssertionRecord writes the synthetic assertion_created/assertion_revised
// record, stamped at the source record's time and carrying the new belief's content,
// returning the Anchor (the single decision-time stamp).
func (d *Daemon) appendAssertionRecord(ctx context.Context, rec *memory.TimelineRecord, a belief.Assertion, rt memory.RecordType) (memory.Anchor, error) {
	mdata, err := json.Marshal(map[string]any{
		"claim_id":  a.ClaimID.String(),
		"subject":   a.Subject,
		"predicate": a.Predicate,
		"object":    a.Object,
	})
	if err != nil {
		return memory.Anchor{}, fmt.Errorf("marshal %s metadata: %w", rt, err)
	}
	marker := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: rec.TimestampStart,
		ParticipantID:  rec.ParticipantID,
		ConversationID: rec.ConversationID,
		EpisodeID:      rec.EpisodeID, // source/triggering episode (§6.5); nil for raw turns
		RecordType:     rt,
		Content:        a.Subject + " " + a.Predicate + " " + a.Object,
		Metadata:       mdata,
		IdempotencyKey: string(rt) + ":" + a.ClaimID.String(),
		CreatedAt:      d.clock().UTC(),
	}
	anchor, err := d.timeline.Append(ctx, marker)
	if err != nil {
		return memory.Anchor{}, fmt.Errorf("append %s: %w", rt, err)
	}
	return anchor, nil
}

func filterByConfidence(claims []enrichment.Claim, min float64) []enrichment.Claim {
	out := make([]enrichment.Claim, 0, len(claims))
	for _, c := range claims {
		if c.Confidence >= min && c.Subject != "" && c.Predicate != "" {
			out = append(out, c)
		}
	}
	return out
}

// beliefEvent builds a self-sufficient graph-sync event (§5.2a): the (new) claim
// node anchored at its source, plus — for a supersession — the superseded claim's id
// AND anchor, so graphd can anchor BOTH endpoints of the supersedes edge.
func beliefEvent(t enrichment.GraphSyncEventType, a belief.Assertion, old *belief.Assertion) (enrichment.GraphSyncEvent, error) {
	payload := map[string]any{
		"claim_id":  a.ClaimID.String(),
		"subject":   a.Subject,
		"predicate": a.Predicate,
		"object":    a.Object,
		"source": map[string]any{
			"record_id":  a.Source.RecordID.String(),
			"ts_micros":  a.Source.TSMicros,
			"confidence": a.Confidence,
		},
	}
	if old != nil {
		payload["superseded_claim_id"] = old.ClaimID.String()
		payload["superseded_source"] = map[string]any{
			"record_id":  old.Source.RecordID.String(),
			"ts_micros":  old.Source.TSMicros,
			"confidence": old.Confidence,
		}
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return enrichment.GraphSyncEvent{}, fmt.Errorf("marshal belief event: %w", err)
	}
	return enrichment.GraphSyncEvent{Type: t, Payload: b}, nil
}
