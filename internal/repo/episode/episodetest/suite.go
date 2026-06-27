// Package episodetest provides the shared episode.Store contract suite, run
// against every adapter (mem, postgres) so membership/soft-close semantics are
// verified by construction.
package episodetest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

var base = time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC)

// RunSuite executes the episode.Store contract against a factory that returns a
// fresh, empty store on each call.
func RunSuite(t *testing.T, newStore func(t *testing.T) episode.Store) {
	t.Run("CreateGetUpdate", func(t *testing.T) { testCreateGetUpdate(t, newStore(t)) })
	t.Run("OpenEpisode", func(t *testing.T) { testOpenEpisode(t, newStore(t)) })
	t.Run("MemberHalfOpenAndScoping", func(t *testing.T) { testMember(t, newStore(t)) })
	t.Run("CloseIdle", func(t *testing.T) { testCloseIdle(t, newStore(t)) })
	t.Run("MoveBoundary", func(t *testing.T) { testMoveBoundary(t, newStore(t)) })
	t.Run("ListConsolidatable", func(t *testing.T) { testListConsolidatable(t, newStore(t)) })
}

// testMoveBoundary checks a boundary MOVE updates start AND end (which Update does not)
// and is reflected by the membership predicate, with no other rows touched.
func testMoveBoundary(t *testing.T, s episode.Store) {
	ctx := context.Background()
	p, c := uuid.New(), uuid.New()
	e := openEpisode(p, c, base)
	e.Status = episode.StatusClosed
	e.EndTime = base.Add(10 * time.Minute)
	mustCreate(t, s, e)

	newStart := base.Add(2 * time.Minute)
	newEnd := base.Add(6 * time.Minute)
	srid, erid := uuid.New(), uuid.New()
	if err := s.MoveBoundary(ctx, e.EpisodeID, episode.Boundary{
		StartTime: newStart, EndTime: newEnd, StartRecordID: &srid, EndRecordID: &erid,
	}, base.Add(time.Hour)); err != nil {
		t.Fatalf("move boundary: %v", err)
	}
	got, ok, err := s.Get(ctx, e.EpisodeID)
	if err != nil || !ok {
		t.Fatalf("get: ok=%v err=%v", ok, err)
	}
	if !got.StartTime.Equal(newStart) || !got.EndTime.Equal(newEnd) {
		t.Fatalf("boundary not moved: start=%v end=%v", got.StartTime, got.EndTime)
	}
	if got.StartRecordID == nil || *got.StartRecordID != srid {
		t.Fatalf("start_record_id not moved: %v (Update does NOT persist start_*)", got.StartRecordID)
	}
	// Membership now reflects the moved span: a ts inside the old-but-not-new region is out.
	if _, in, _ := s.Member(ctx, p, c, base.Add(1*time.Minute)); in {
		t.Fatal("ts before new start still a member")
	}
	if _, in, _ := s.Member(ctx, p, c, base.Add(4*time.Minute)); !in {
		t.Fatal("ts inside new span not a member")
	}

	// Move of a missing episode fails.
	if err := s.MoveBoundary(ctx, uuid.New(), episode.Boundary{StartTime: base, EndTime: newEnd}, base); err == nil {
		t.Fatal("move of missing episode succeeded, want error")
	}
}

// testListConsolidatable checks the poller's candidate set: every closed episode plus open
// episodes idle past the watermark; a fresh open episode is excluded.
func testListConsolidatable(t *testing.T, s episode.Store) {
	ctx := context.Background()
	p := uuid.New()

	closed := openEpisode(p, uuid.New(), base)
	closed.Status = episode.StatusClosed
	closed.EndTime = base.Add(time.Minute)
	mustCreate(t, s, closed)

	idleOpen := openEpisode(p, uuid.New(), base)
	idleOpen.LastActivity = base // old
	mustCreate(t, s, idleOpen)

	freshOpen := openEpisode(p, uuid.New(), base)
	freshOpen.LastActivity = base.Add(time.Hour) // recent
	mustCreate(t, s, freshOpen)

	got, err := s.ListConsolidatable(ctx, base.Add(30*time.Minute), 10)
	if err != nil {
		t.Fatalf("list consolidatable: %v", err)
	}
	ids := map[uuid.UUID]bool{}
	for _, e := range got {
		ids[e.EpisodeID] = true
	}
	if !ids[closed.EpisodeID] {
		t.Fatal("closed episode not listed")
	}
	if !ids[idleOpen.EpisodeID] {
		t.Fatal("idle open episode not listed")
	}
	if ids[freshOpen.EpisodeID] {
		t.Fatal("fresh open episode wrongly listed (still accumulating)")
	}
}

func openEpisode(p, c uuid.UUID, start time.Time) *episode.Episode {
	id := uuid.New()
	rid := uuid.New()
	return &episode.Episode{
		EpisodeID:      id,
		ParticipantID:  p,
		ConversationID: c,
		StartTime:      start,
		EndTime:        memory.MaxTime,
		LastActivity:   start,
		StartRecordID:  &rid,
		Status:         episode.StatusOpen,
		CreatedAt:      start,
		UpdatedAt:      start,
	}
}

func testCreateGetUpdate(t *testing.T, s episode.Store) {
	ctx := context.Background()
	p, c := uuid.New(), uuid.New()
	e := openEpisode(p, c, base)
	if err := s.Create(ctx, e); err != nil {
		t.Fatalf("create: %v", err)
	}
	// Duplicate create must fail.
	if err := s.Create(ctx, e); err == nil {
		t.Fatal("duplicate create succeeded, want error")
	}

	got, ok, err := s.Get(ctx, e.EpisodeID)
	if err != nil || !ok {
		t.Fatalf("get: ok=%v err=%v", ok, err)
	}
	if got.Status != episode.StatusOpen || !got.EndTime.Equal(memory.MaxTime) {
		t.Fatalf("got status=%v end=%v", got.Status, got.EndTime)
	}

	// Extend then close.
	e.LastActivity = base.Add(10 * time.Minute)
	rid := uuid.New()
	e.EndRecordID = &rid
	e.EndTime = e.LastActivity
	e.Status = episode.StatusClosed
	if err := s.Update(ctx, e); err != nil {
		t.Fatalf("update: %v", err)
	}
	got, _, _ = s.Get(ctx, e.EpisodeID)
	if got.Status != episode.StatusClosed || !got.EndTime.Equal(base.Add(10*time.Minute)) {
		t.Fatalf("after close: status=%v end=%v", got.Status, got.EndTime)
	}
	if got.EndRecordID == nil || *got.EndRecordID != rid {
		t.Fatalf("end_record_id not persisted: %v", got.EndRecordID)
	}

	// Update of a missing episode fails.
	missing := openEpisode(p, c, base)
	if err := s.Update(ctx, missing); err == nil {
		t.Fatal("update of missing episode succeeded, want error")
	}
}

func testOpenEpisode(t *testing.T, s episode.Store) {
	ctx := context.Background()
	p, c := uuid.New(), uuid.New()

	if _, ok, err := s.OpenEpisode(ctx, p, c); err != nil || ok {
		t.Fatalf("open episode on empty store: ok=%v err=%v", ok, err)
	}

	// A closed episode is not returned.
	closed := openEpisode(p, c, base)
	closed.Status = episode.StatusClosed
	closed.EndTime = base.Add(time.Minute)
	mustCreate(t, s, closed)
	if _, ok, _ := s.OpenEpisode(ctx, p, c); ok {
		t.Fatal("open episode returned a closed episode")
	}

	// The single open episode is returned; a different conversation is isolated.
	open := openEpisode(p, c, base.Add(time.Hour))
	mustCreate(t, s, open)
	other := openEpisode(p, uuid.New(), base.Add(time.Hour))
	mustCreate(t, s, other)

	got, ok, err := s.OpenEpisode(ctx, p, c)
	if err != nil || !ok {
		t.Fatalf("open episode: ok=%v err=%v", ok, err)
	}
	if got.EpisodeID != open.EpisodeID {
		t.Fatalf("open episode = %v, want %v", got.EpisodeID, open.EpisodeID)
	}
}

func testMember(t *testing.T, s episode.Store) {
	ctx := context.Background()
	p, c := uuid.New(), uuid.New()

	// Closed episode covering [base, base+10m).
	e1 := openEpisode(p, c, base)
	e1.Status = episode.StatusClosed
	e1.EndTime = base.Add(10 * time.Minute)
	mustCreate(t, s, e1)
	// Open episode starting at base+20m (end = +∞).
	e2 := openEpisode(p, c, base.Add(20*time.Minute))
	mustCreate(t, s, e2)

	cases := []struct {
		name string
		ts   time.Time
		want *uuid.UUID
	}{
		{"start inclusive", base, &e1.EpisodeID},
		{"inside closed", base.Add(5 * time.Minute), &e1.EpisodeID},
		{"end exclusive", base.Add(10 * time.Minute), nil}, // half-open: not in e1, before e2
		{"gap", base.Add(15 * time.Minute), nil},
		{"inside open", base.Add(25 * time.Minute), &e2.EpisodeID},
		{"far future in open", base.Add(1000 * time.Hour), &e2.EpisodeID},
	}
	for _, tc := range cases {
		got, ok, err := s.Member(ctx, p, c, tc.ts)
		if err != nil {
			t.Fatalf("%s: member err %v", tc.name, err)
		}
		if tc.want == nil {
			if ok {
				t.Fatalf("%s: got episode %v, want none", tc.name, got.EpisodeID)
			}
			continue
		}
		if !ok || got.EpisodeID != *tc.want {
			t.Fatalf("%s: got ok=%v id=%v, want %v", tc.name, ok, got, *tc.want)
		}
	}

	// Participant isolation: another participant in the same conversation id sees nothing.
	if _, ok, _ := s.Member(ctx, uuid.New(), c, base.Add(5*time.Minute)); ok {
		t.Fatal("member leaked across participant")
	}
	// Conversation isolation.
	if _, ok, _ := s.Member(ctx, p, uuid.New(), base.Add(5*time.Minute)); ok {
		t.Fatal("member leaked across conversation")
	}
}

func testCloseIdle(t *testing.T, s episode.Store) {
	ctx := context.Background()
	p := uuid.New()

	idle := openEpisode(p, uuid.New(), base)
	idle.LastActivity = base // old
	mustCreate(t, s, idle)

	fresh := openEpisode(p, uuid.New(), base)
	fresh.LastActivity = base.Add(time.Hour) // recent
	mustCreate(t, s, fresh)

	// Close everything idle before base+30m: only `idle` qualifies.
	n, err := s.CloseIdle(ctx, base.Add(30*time.Minute))
	if err != nil {
		t.Fatalf("close idle: %v", err)
	}
	if n != 1 {
		t.Fatalf("closed %d, want 1", n)
	}
	got, _, _ := s.Get(ctx, idle.EpisodeID)
	// Closed at an EXCLUSIVE upper bound just past last_activity (half-open spans).
	if got.Status != episode.StatusClosed || !got.EndTime.Equal(got.LastActivity.Add(time.Microsecond)) {
		t.Fatalf("idle not closed just past last_activity: status=%v end=%v last=%v", got.Status, got.EndTime, got.LastActivity)
	}
	gotFresh, _, _ := s.Get(ctx, fresh.EpisodeID)
	if gotFresh.Status != episode.StatusOpen {
		t.Fatal("fresh episode wrongly closed")
	}

	// Idempotent: a second sweep closes nothing new.
	if n2, _ := s.CloseIdle(ctx, base.Add(30*time.Minute)); n2 != 0 {
		t.Fatalf("second sweep closed %d, want 0", n2)
	}
}

func mustCreate(t *testing.T, s episode.Store, e *episode.Episode) {
	t.Helper()
	if err := s.Create(context.Background(), e); err != nil {
		t.Fatalf("create: %v", err)
	}
}
