package rest

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// registerMemory wires the JSON memory API onto the mux.
func (s *Server) registerMemory(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/ingest", s.handleIngest)
	mux.HandleFunc("GET /v1/replay", s.handleReplay)
	mux.HandleFunc("GET /v1/latest", s.handleLatest)
}

type ingestBody struct {
	ParticipantID  string `json:"participant_id"`
	ConversationID string `json:"conversation_id"`
	Role           string `json:"role"`
	Content        string `json:"content"`
	IdempotencyKey string `json:"idempotency_key"`
	Priority       string `json:"priority"`
}

type anchorJSON struct {
	RecordID string `json:"record_id"`
	TSMicros int64  `json:"ts_micros"`
}

type recordJSON struct {
	Anchor         anchorJSON `json:"anchor"`
	ParticipantID  string     `json:"participant_id"`
	ConversationID string     `json:"conversation_id"`
	TurnID         string     `json:"turn_id"`
	RecordType     string     `json:"record_type"`
	Role           string     `json:"role,omitempty"`
	Content        string     `json:"content,omitempty"`
	Summary        string     `json:"summary,omitempty"`
	TimestampStart time.Time  `json:"timestamp_start"`
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	var body ingestBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}
	participant, err := uuid.Parse(body.ParticipantID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid participant_id")
		return
	}
	conversation, err := uuid.Parse(body.ConversationID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid conversation_id")
		return
	}
	anchor, err := s.memory.Ingest(r.Context(), ingestd.Turn{
		ParticipantID:  participant,
		ConversationID: conversation,
		Role:           body.Role,
		Content:        body.Content,
		IdempotencyKey: body.IdempotencyKey,
		Priority:       body.Priority,
	})
	if err != nil {
		writeInternal(w, "ingest", err)
		return
	}
	writeJSON(w, http.StatusOK, toAnchorJSON(anchor))
}

func (s *Server) handleReplay(w http.ResponseWriter, r *http.Request) {
	participant, err := uuid.Parse(r.URL.Query().Get("participant_id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid participant_id")
		return
	}
	conversation, err := uuid.Parse(r.URL.Query().Get("conversation_id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid conversation_id")
		return
	}
	from, to, ok := parseRange(w, r)
	if !ok {
		return
	}
	recs, err := s.memory.Replay(r.Context(), participant, conversation, from, to)
	if err != nil {
		writeInternal(w, "replay", err)
		return
	}
	writeJSON(w, http.StatusOK, toRecordsJSON(recs))
}

func (s *Server) handleLatest(w http.ResponseWriter, r *http.Request) {
	participant, err := uuid.Parse(r.URL.Query().Get("participant_id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid participant_id")
		return
	}
	n := 10
	if v := r.URL.Query().Get("n"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed <= 0 {
			writeError(w, http.StatusBadRequest, "invalid n")
			return
		}
		n = parsed
	}
	recs, err := s.memory.Latest(r.Context(), participant, n)
	if err != nil {
		writeInternal(w, "latest", err)
		return
	}
	writeJSON(w, http.StatusOK, toRecordsJSON(recs))
}

// parseRange reads optional RFC3339 `from`/`to` query params. Returns ok=false
// (after writing a 400) when a supplied value is malformed; an absent value is a
// zero time (unbounded).
func parseRange(w http.ResponseWriter, r *http.Request) (from, to time.Time, ok bool) {
	parse := func(name string) (time.Time, bool) {
		v := r.URL.Query().Get(name)
		if v == "" {
			return time.Time{}, true
		}
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid "+name+" (want RFC3339)")
			return time.Time{}, false
		}
		return t, true
	}
	if from, ok = parse("from"); !ok {
		return
	}
	to, ok = parse("to")
	return
}

// writeInternal logs the full error server-side and returns a generic 500, so
// implementation detail never reaches the caller.
func writeInternal(w http.ResponseWriter, op string, err error) {
	logging.Logger().Error("memory http handler failed", "op", op, "error", err)
	writeError(w, http.StatusInternalServerError, op+" failed")
}

func toAnchorJSON(a memory.Anchor) anchorJSON {
	return anchorJSON{RecordID: a.RecordID.String(), TSMicros: a.TSMicros}
}

func toRecordsJSON(recs []*memory.TimelineRecord) []recordJSON {
	out := make([]recordJSON, 0, len(recs))
	for _, r := range recs {
		out = append(out, recordJSON{
			Anchor:         toAnchorJSON(r.Anchor()),
			ParticipantID:  r.ParticipantID.String(),
			ConversationID: r.ConversationID.String(),
			TurnID:         r.TurnID.String(),
			RecordType:     string(r.RecordType),
			Role:           r.Role,
			Content:        r.Content,
			Summary:        r.Summary,
			TimestampStart: r.TimestampStart,
		})
	}
	return out
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
