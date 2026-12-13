package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"time"
)

const maxBody = 64 << 10

var datasetIDRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,63}$`)

// Problem types of admin-replay.yaml (RFC 9457, `application/problem+json`).
const (
	problemValidation        = "urn:pptrade:problem:validation"
	problemIllegalTransition = "urn:pptrade:problem:illegal-transition"
	problemDatasetNotFound   = "urn:pptrade:problem:dataset-not-found"
	problemInternal          = "urn:pptrade:problem:internal"
)

type problem struct {
	Type     string              `json:"type"`
	Title    string              `json:"title"`
	Status   int                 `json:"status"`
	Detail   string              `json:"detail,omitempty"`
	Instance string              `json:"instance,omitempty"`
	TraceID  string              `json:"traceId,omitempty"`
	Errors   map[string][]string `json:"errors,omitempty"`
}

type statusBody struct {
	State          State   `json:"state"`
	DatasetID      *string `json:"datasetId"`
	Speed          int     `json:"speed"`
	PositionTsUs   *int64  `json:"positionTsUs"`
	TicksPublished int64   `json:"ticksPublished"`
	StartedAt      *string `json:"startedAt"`
}

func toBody(s Status) statusBody {
	b := statusBody{State: s.State, Speed: s.Speed, PositionTsUs: s.PositionTsUs, TicksPublished: s.TicksPublished}
	if s.DatasetID != "" {
		id := s.DatasetID
		b.DatasetID = &id
	}
	if s.StartedAt != nil {
		t := s.StartedAt.UTC().Format(time.RFC3339)
		b.StartedAt = &t
	}
	return b
}

// Guard wraps a handler in a check of who is calling (auth.Require).
type Guard func(http.Handler) http.Handler

// Handler serves the API of admin-replay.yaml at its own paths (/status, /start, /pause,
// /resume, /stop, /speed); the gateway's prefix is the gateway's business. Every route is behind
// guard (E2.7): the control API has no route that is open. A nil guard is not "no check": it
// refuses every call, so a wiring mistake closes the API instead of opening it.
func Handler(c *Controller, log *slog.Logger, guard Guard) http.Handler {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if guard == nil {
		guard = func(http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("WWW-Authenticate", "Bearer")
				writeJSON(w, http.StatusUnauthorized, "application/problem+json", problem{Type: "urn:pptrade:problem:unauthorized", Title: "Sign in to continue", Status: http.StatusUnauthorized})
			})
		}
	}
	h := &api{c: c, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", h.status)
	mux.HandleFunc("POST /start", h.start)
	mux.HandleFunc("POST /pause", h.pause)
	mux.HandleFunc("POST /resume", h.resume)
	mux.HandleFunc("POST /stop", h.stop)
	mux.HandleFunc("POST /speed", h.speed)
	return h.recoverer(guard(mux))
}

// recoverer turns a panic below it into the contract's 500, so that one bad request cannot take
// the process (and the replay) down.
func (a *api) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				a.log.Error("replay control request panicked", "path", r.URL.Path, "panic", fmt.Sprint(v))
				a.reply(w, r, Status{}, errors.New("panic"))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

type api struct {
	c   *Controller
	log *slog.Logger
}

func (a *api) status(w http.ResponseWriter, r *http.Request) {
	a.reply(w, r, a.c.Status(), nil)
}

func (a *api) pause(w http.ResponseWriter, r *http.Request) {
	s, err := a.c.Pause()
	a.reply(w, r, s, err)
}
func (a *api) resume(w http.ResponseWriter, r *http.Request) {
	s, err := a.c.Resume()
	a.reply(w, r, s, err)
}
func (a *api) stop(w http.ResponseWriter, r *http.Request) {
	s, err := a.c.Stop(r.Context())
	a.reply(w, r, s, err)
}

func (a *api) start(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DatasetID *string         `json:"datasetId"`
		Speed     json.RawMessage `json:"speed"`
	}
	if v := decodeBody(r, &req); v != nil {
		a.reply(w, r, Status{}, v)
		return
	}
	fields := map[string][]string{}
	id := ""
	switch {
	case req.DatasetID == nil:
		fields["datasetId"] = []string{"is required"}
	case !datasetIDRe.MatchString(*req.DatasetID):
		fields["datasetId"] = []string{"must match ^[a-z0-9][a-z0-9-]{1,63}$"}
	default:
		id = *req.DatasetID
	}
	speed := MinSpeed
	if len(req.Speed) > 0 {
		n, ok := wholeNumber(req.Speed)
		if !ok || n < MinSpeed || n > MaxSpeed {
			fields["speed"] = badSpeed().Fields["speed"]
		} else {
			speed = n
		}
	}
	if len(fields) > 0 {
		a.reply(w, r, Status{}, &ValidationError{Fields: fields})
		return
	}
	s, err := a.c.Start(r.Context(), id, speed)
	a.reply(w, r, s, err)
}

func (a *api) speed(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Speed json.RawMessage `json:"speed"`
	}
	if v := decodeBody(r, &req); v != nil {
		a.reply(w, r, Status{}, v)
		return
	}
	if len(req.Speed) == 0 {
		a.reply(w, r, Status{}, &ValidationError{Fields: map[string][]string{"speed": {"is required"}}})
		return
	}
	n, ok := wholeNumber(req.Speed)
	if !ok || n < MinSpeed || n > MaxSpeed { // a bad number is a 400 whatever state the replay is in
		a.reply(w, r, Status{}, badSpeed())
		return
	}
	s, err := a.c.SetSpeed(n)
	a.reply(w, r, s, err)
}

// wholeNumber reads a JSON number that is an integer. A string, null, 10.5, 1e1 and a number
// past int range are not.
func wholeNumber(raw json.RawMessage) (int, bool) {
	text := string(bytes.TrimSpace(raw))
	if text == "" || text[0] == '"' {
		return 0, false
	}
	v, err := strconv.ParseInt(text, 10, 32)
	return int(v), err == nil
}

// decodeBody reads one JSON object into v: unknown members, a second value and a body that is
// too large are refused (the contract's schemas are closed).
func decodeBody(r *http.Request, v any) *ValidationError {
	body, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, maxBody))
	if err != nil {
		return &ValidationError{Fields: map[string][]string{"body": {"could not be read or is larger than 64 KiB"}}}
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return &ValidationError{Fields: map[string][]string{"body": {"must be a JSON object with the documented members only: " + err.Error()}}}
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return &ValidationError{Fields: map[string][]string{"body": {"must hold one JSON object and nothing after it"}}}
	}
	return nil
}

func (a *api) reply(w http.ResponseWriter, r *http.Request, s Status, err error) {
	if err == nil {
		writeJSON(w, http.StatusOK, "application/json", toBody(s))
		return
	}
	p := problem{Instance: r.URL.Path, TraceID: r.Header.Get("X-Request-Id")}
	var (
		illegal *IllegalTransitionError
		valid   *ValidationError
		invalid *DatasetInvalidError
	)
	switch {
	case errors.As(err, &valid):
		p.Type, p.Title, p.Status, p.Detail, p.Errors = problemValidation, "The request is not valid", http.StatusBadRequest, "One or more fields are invalid.", valid.Fields
	case errors.As(err, &illegal):
		p.Type, p.Title, p.Status, p.Detail = problemIllegalTransition, "The replay can't do that now", http.StatusConflict, illegal.Error()
	case errors.Is(err, ErrDatasetNotFound):
		p.Type, p.Title, p.Status = problemDatasetNotFound, "No such dataset", http.StatusNotFound
	case errors.As(err, &invalid):
		// the reason (it can name paths) stays in the log
		a.log.Error("dataset cannot be replayed", "dataset", invalid.ID, "reason", invalid.Reason)
		p.Type, p.Title, p.Status, p.Detail = problemInternal, "Something went wrong", http.StatusInternalServerError, "The dataset's manifest or files are not valid; see the service log."
	default:
		a.log.Error("replay control request failed", "path", r.URL.Path, "error", err.Error())
		p.Type, p.Title, p.Status = problemInternal, "Something went wrong", http.StatusInternalServerError
	}
	writeJSON(w, p.Status, "application/problem+json", p)
}

func writeJSON(w http.ResponseWriter, status int, contentType string, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	_, _ = w.Write(b)
}
