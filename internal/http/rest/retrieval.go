package rest

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
)

const reinforceWindowMicros = int64(60 * 60 * 1_000_000) // 1h, matching ingest idempotency W

// registerRetrieval wires the JSON retrieval-primitive + reinforcement API. Each strategy is
// POST /v1/retrieve/{strategy} with a JSON body; reinforcement is POST /v1/reinforcement.
func (s *Server) registerRetrieval(mux *http.ServeMux) {
	if s.retriever != nil {
		mux.HandleFunc("POST /v1/retrieve/timeline_window", s.retrieve(s.doTimelineWindow))
		mux.HandleFunc("POST /v1/retrieve/conversation_replay", s.retrieve(s.doConversationReplay))
		mux.HandleFunc("POST /v1/retrieve/episode_replay", s.retrieve(s.doEpisodeReplay))
		mux.HandleFunc("POST /v1/retrieve/range_around", s.retrieve(s.doRangeAround))
		mux.HandleFunc("POST /v1/retrieve/semantic_to_timeline", s.retrieve(s.doSemantic))
		mux.HandleFunc("POST /v1/retrieve/semantic_to_episode_replay", s.retrieve(s.doSemanticEpisode))
		mux.HandleFunc("POST /v1/retrieve/causal_chain_replay", s.retrieve(s.doCausalChain))
		mux.HandleFunc("POST /v1/retrieve/graph_to_timeline", s.retrieve(s.doGraphToTimeline))
		mux.HandleFunc("POST /v1/retrieve/belief_state_resolution", s.retrieve(s.doBeliefState))
		mux.HandleFunc("POST /v1/retrieve/timeline_diff", s.retrieve(s.doTimelineDiff))
		mux.HandleFunc("POST /v1/retrieve/iterative_evolution_retrieval", s.retrieve(s.doEvolution))
	}
	if s.reinforce != nil {
		mux.HandleFunc("POST /v1/reinforcement", s.handleReinforce)
	}
}

// retrieveBody is the union of all strategy request fields (each handler reads what it needs).
type retrieveBody struct {
	ParticipantID  string      `json:"participant_id"`
	ConversationID string      `json:"conversation_id"`
	EpisodeID      string      `json:"episode_id"`
	Anchor         *anchorJSON `json:"anchor"` // range_around pivot (proto: RangeAroundRequest.anchor)
	Seed           *anchorJSON `json:"seed"`   // causal_chain_replay seed (proto: CausalChainRequest.seed)
	Query          string      `json:"query"`
	Subject        string      `json:"subject"`
	Mode           string      `json:"mode"`
	SeedKey        string      `json:"seed_key"`
	EdgeType       string      `json:"edge_type"`
	From           string      `json:"from"`
	To             string      `json:"to"`
	At             string      `json:"at"`
	Limit          int         `json:"limit"`
	K              int         `json:"k"`
	Before         int         `json:"before"`
	After          int         `json:"after"`
	MaxDepth       int         `json:"max_depth"`
	MinConfidence  float64     `json:"min_confidence"`
	Cursor         string      `json:"cursor"`
}

// retrieve wraps a strategy handler with body decoding and uniform error→status mapping.
func (s *Server) retrieve(fn func(r *http.Request, b retrieveBody) (retrieval.Page, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var b retrieveBody
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			writeError(w, http.StatusBadRequest, "invalid json body")
			return
		}
		page, err := fn(r, b)
		switch {
		case err == nil:
			writeJSON(w, http.StatusOK, toPageJSON(page))
		case errors.Is(err, retrieval.ErrBadCursor), errors.Is(err, retrieval.ErrBadRequest):
			writeError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, retrieval.ErrStrategyUnavailable):
			writeError(w, http.StatusNotImplemented, "strategy not configured")
		case errors.Is(err, errBadField):
			writeError(w, http.StatusBadRequest, err.Error())
		default:
			writeInternal(w, "retrieve", err)
		}
	}
}

func (s *Server) doTimelineWindow(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	pid, err := reqUUID(b.ParticipantID)
	if err != nil {
		return retrieval.Page{}, err
	}
	from, to, err := reqRange(b.From, b.To)
	if err != nil {
		return retrieval.Page{}, err
	}
	return s.retriever.TimelineWindow(r.Context(), pid, from, to, b.Limit, b.Cursor)
}

func (s *Server) doConversationReplay(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	pid, err := reqUUID(b.ParticipantID)
	if err != nil {
		return retrieval.Page{}, err
	}
	conv, err := reqUUID(b.ConversationID)
	if err != nil {
		return retrieval.Page{}, err
	}
	from, to, err := reqRange(b.From, b.To)
	if err != nil {
		return retrieval.Page{}, err
	}
	return s.retriever.ConversationReplay(r.Context(), pid, conv, from, to, b.Limit, b.Cursor)
}

func (s *Server) doEpisodeReplay(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	ep, err := reqUUID(b.EpisodeID)
	if err != nil {
		return retrieval.Page{}, err
	}
	return s.retriever.EpisodeReplay(r.Context(), ep, b.Limit, b.Cursor)
}

func (s *Server) doRangeAround(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	anchor, err := reqAnchor(b.Anchor)
	if err != nil {
		return retrieval.Page{}, err
	}
	return s.retriever.RangeAround(r.Context(), anchor, b.Before, b.After)
}

func (s *Server) doSemantic(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	pid, err := reqUUID(b.ParticipantID)
	if err != nil {
		return retrieval.Page{}, err
	}
	ev, err := s.retriever.SemanticToTimeline(r.Context(), pid, b.Query, b.K)
	if err != nil {
		return retrieval.Page{}, err
	}
	return retrieval.Page{Evidence: ev}, nil
}

func (s *Server) doSemanticEpisode(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	pid, err := reqUUID(b.ParticipantID)
	if err != nil {
		return retrieval.Page{}, err
	}
	return s.retriever.SemanticToEpisodeReplay(r.Context(), pid, b.Query, b.K, b.Limit, b.Cursor)
}

func (s *Server) doCausalChain(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	seed, err := reqAnchor(b.Seed)
	if err != nil {
		return retrieval.Page{}, err
	}
	if b.MaxDepth <= 0 {
		return retrieval.Page{}, fieldErr("max_depth is mandatory and must be > 0")
	}
	return s.retriever.CausalChainReplay(r.Context(), seed, causal.ChainOptions{
		MaxDepth: b.MaxDepth, MinConfidence: b.MinConfidence, Limit: b.Limit,
	}, b.Cursor)
}

func (s *Server) doGraphToTimeline(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	return s.retriever.GraphToTimeline(r.Context(), graph.Query{
		SeedKey: b.SeedKey, EdgeType: graph.EdgeType(b.EdgeType), Limit: b.Limit,
	}, b.Cursor)
}

func (s *Server) doBeliefState(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	pid, err := reqUUID(b.ParticipantID)
	if err != nil {
		return retrieval.Page{}, err
	}
	at, err := reqTime(b.At)
	if err != nil {
		return retrieval.Page{}, err
	}
	return s.retriever.BeliefStateResolution(r.Context(), pid, b.Subject, retrieval.BeliefMode(b.Mode), at, b.Limit)
}

func (s *Server) doTimelineDiff(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	pid, err := reqUUID(b.ParticipantID)
	if err != nil {
		return retrieval.Page{}, err
	}
	from, to, err := reqRange(b.From, b.To)
	if err != nil {
		return retrieval.Page{}, err
	}
	return s.retriever.TimelineDiff(r.Context(), pid, b.Subject, from, to, b.Limit, b.Cursor)
}

func (s *Server) doEvolution(r *http.Request, b retrieveBody) (retrieval.Page, error) {
	pid, err := reqUUID(b.ParticipantID)
	if err != nil {
		return retrieval.Page{}, err
	}
	return s.retriever.EvolutionRetrieval(r.Context(), pid, b.Query, b.Subject, b.K)
}

type reinforceBody struct {
	Anchors  []anchorJSON `json:"anchors"`
	Signal   string       `json:"signal"`
	AtMicros int64        `json:"at_micros"`
}

func (s *Server) handleReinforce(w http.ResponseWriter, r *http.Request) {
	var body reinforceBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if body.Signal == "" {
		writeError(w, http.StatusBadRequest, "signal required")
		return
	}
	anchors := make([]memory.Anchor, 0, len(body.Anchors))
	for _, a := range body.Anchors {
		id, err := uuid.Parse(a.RecordID)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid anchor record_id")
			return
		}
		anchors = append(anchors, memory.Anchor{RecordID: id, TSMicros: a.TSMicros})
	}
	at := body.AtMicros
	if at == 0 {
		at = s.nowMicros()
	}
	if err := s.reinforce.BumpReinforcement(r.Context(), anchors, body.Signal, at, reinforceWindowMicros); err != nil {
		writeInternal(w, "reinforce", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) nowMicros() int64 {
	if s.now != nil {
		return s.now()
	}
	return time.Now().UTC().UnixMicro()
}

// --- response mapping ---

type freshnessJSON struct {
	Vector        string `json:"vector"`
	Episode       string `json:"episode"`
	Extraction    string `json:"extraction"`
	GraphSync     string `json:"graph_sync"`
	Causal        string `json:"causal"`
	Belief        string `json:"belief"`
	Consolidation string `json:"consolidation"`
	LagMicros     int64  `json:"lag_micros"`
}

type evidenceJSON struct {
	Anchor                anchorJSON    `json:"anchor"`
	Source                string        `json:"source"`
	RecordType            string        `json:"record_type"`
	Snippet               string        `json:"snippet"`
	SemanticScore         *float32      `json:"semantic_score,omitempty"`
	SemanticScoreAbsence  string        `json:"semantic_score_absence"`
	EpisodeID             string        `json:"episode_id,omitempty"`
	EpisodeIDAbsence      string        `json:"episode_id_absence"`
	CausalRole            string        `json:"causal_role,omitempty"`
	CausalRoleAbsence     string        `json:"causal_role_absence"`
	BeliefStatus          string        `json:"belief_status,omitempty"`
	BeliefStatusAbsence   string        `json:"belief_status_absence"`
	GraphRelations        []string      `json:"graph_relations,omitempty"`
	GraphRelationsAbsence string        `json:"graph_relations_absence"`
	ResolveKind           string        `json:"resolve_kind"`
	Freshness             freshnessJSON `json:"freshness"`
}

type pageJSON struct {
	Evidence   []evidenceJSON `json:"evidence"`
	NextCursor string         `json:"next_cursor,omitempty"`
}

func toPageJSON(p retrieval.Page) pageJSON {
	out := pageJSON{Evidence: make([]evidenceJSON, 0, len(p.Evidence)), NextCursor: p.NextCursor}
	for _, ev := range p.Evidence {
		ej := evidenceJSON{
			Anchor:                anchorJSON{RecordID: ev.Anchor.RecordID.String(), TSMicros: ev.Anchor.TSMicros},
			Source:                ev.Source,
			RecordType:            string(ev.RecordType),
			Snippet:               ev.Snippet,
			SemanticScoreAbsence:  ev.SemanticScore.Kind.String(),
			EpisodeIDAbsence:      ev.EpisodeID.Kind.String(),
			CausalRoleAbsence:     ev.CausalRole.Kind.String(),
			BeliefStatusAbsence:   ev.BeliefStatus.Kind.String(),
			GraphRelationsAbsence: ev.GraphRelations.Kind.String(),
			ResolveKind:           ev.ResolveKind.String(),
			Freshness: freshnessJSON{
				Vector: string(ev.Freshness.Vector), Episode: string(ev.Freshness.Episode),
				Extraction: string(ev.Freshness.Extraction), GraphSync: string(ev.Freshness.GraphSync),
				Causal: string(ev.Freshness.Causal), Belief: string(ev.Freshness.Belief),
				Consolidation: string(ev.Freshness.Consolidation), LagMicros: ev.Freshness.LagMicros,
			},
		}
		if ev.SemanticScore.Kind == memory.FieldPresent {
			v := ev.SemanticScore.Value
			ej.SemanticScore = &v
		}
		if ev.EpisodeID.Kind == memory.FieldPresent {
			ej.EpisodeID = ev.EpisodeID.Value.String()
		}
		if ev.CausalRole.Kind == memory.FieldPresent {
			ej.CausalRole = ev.CausalRole.Value
		}
		if ev.BeliefStatus.Kind == memory.FieldPresent {
			ej.BeliefStatus = ev.BeliefStatus.Value
		}
		if ev.GraphRelations.Kind == memory.FieldPresent {
			ej.GraphRelations = ev.GraphRelations.Value
		}
		out.Evidence = append(out.Evidence, ej)
	}
	return out
}

// --- request parsing helpers ---

var errBadField = errors.New("bad request field")

func fieldErr(msg string) error { return wrapField(msg) }

type fieldError struct{ msg string }

func (e fieldError) Error() string        { return e.msg }
func (e fieldError) Is(target error) bool { return target == errBadField }
func wrapField(msg string) error          { return fieldError{msg: msg} }

func reqUUID(v string) (uuid.UUID, error) {
	id, err := uuid.Parse(v)
	if err != nil {
		return uuid.Nil, fieldErr("invalid uuid: " + v)
	}
	return id, nil
}

func reqAnchor(a *anchorJSON) (memory.Anchor, error) {
	if a == nil {
		return memory.Anchor{}, fieldErr("anchor required")
	}
	id, err := reqUUID(a.RecordID)
	if err != nil {
		return memory.Anchor{}, err
	}
	return memory.Anchor{RecordID: id, TSMicros: a.TSMicros}, nil
}

func reqTime(v string) (time.Time, error) {
	if v == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return time.Time{}, fieldErr("invalid time (want RFC3339): " + v)
	}
	return t, nil
}

func reqRange(from, to string) (time.Time, time.Time, error) {
	f, err := reqTime(from)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	t, err := reqTime(to)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	return f, t, nil
}
