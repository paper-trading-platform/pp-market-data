package control

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
)

const specURL = "https://pp.test/openapi/admin-replay.yaml"

// loadSpec reads the pinned admin-replay.yaml and common.yaml (copies of the contract), and
// returns the compiled schemas of a status body and a problem, and every (method, path, status)
// the contract lists.
func loadSpec(t *testing.T) (status, prob *jsonschema.Schema, operations []string) {
	t.Helper()
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	var admin map[string]any
	for url, file := range map[string]string{specURL: "admin-replay.yaml", "https://pp.test/openapi/common.yaml": "common.yaml"} {
		raw, err := os.ReadFile(filepath.Join("testdata", file))
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		asJSON, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		v, err := jsonschema.UnmarshalJSON(bytes.NewReader(asJSON))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.AddResource(url, v); err != nil {
			t.Fatal(err)
		}
		if file == "admin-replay.yaml" {
			admin = doc
		}
	}
	var err error
	if status, err = c.Compile(specURL + "#/components/schemas/ReplayStatus"); err != nil {
		t.Fatal(err)
	}
	if prob, err = c.Compile("https://pp.test/openapi/common.yaml#/components/schemas/Problem"); err != nil {
		t.Fatal(err)
	}
	paths, _ := admin["paths"].(map[string]any)
	for path, item := range paths {
		for method, op := range item.(map[string]any) {
			resp, _ := op.(map[string]any)["responses"].(map[string]any)
			for code := range resp {
				operations = append(operations, strings.ToUpper(method)+" "+path+" "+code)
			}
		}
	}
	sort.Strings(operations)
	return status, prob, operations
}

type call struct {
	name     string
	method   string
	path     string
	body     string
	state    State // the state to drive the controller into first
	factory  error // make the factory fail with this
	wantCode int
	wantType string // the problem type, for an error
}

func do(t *testing.T, tc call) (reply, []byte) {
	t.Helper()
	c, f := newCtl(t, "sample", "other-set")
	if tc.state != "" && tc.state != Idle {
		inStateOn(t, c, tc.state)
	}
	f.err = tc.factory
	srv := httptest.NewServer(Handler(c, nil, testGuard))
	defer srv.Close()
	return send(t, tc.method, srv.URL+tc.path, tc.body)
}

// send makes one request with a request id and returns the response and its body, closed.
func send(t *testing.T, method, url, body string) (reply, []byte) {
	t.Helper()
	return sendAs(t, "Bearer "+adminToken, method, url, body)
}

// sendAs is send with the given Authorization header ("" for none).
func sendAs(t *testing.T, authorization, method, url, body string) (reply, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("X-Request-Id", "req-123")
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(res.Body)
	if cerr := res.Body.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	return reply{StatusCode: res.StatusCode, Header: res.Header}, b
}

// reply is what a test needs of a response: its status and headers (the body is already read and closed).
type reply struct {
	StatusCode int
	Header     http.Header
}

func inStateOn(t *testing.T, c *Controller, s State) {
	t.Helper()
	if _, err := c.Start(ctx, "sample", 5); err != nil {
		t.Fatal(err)
	}
	switch s {
	case Paused:
		if _, err := c.Pause(); err != nil {
			t.Fatal(err)
		}
	case Stopped:
		if _, err := c.Stop(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestEveryRouteAndStatusCodeOfTheContractHasAHandlerTestAndItsBodyValidates(t *testing.T) {
	statusSchema, problemSchema, contract := loadSpec(t)
	covered := map[string]bool{}
	cases := []call{
		{name: "status idle", method: "GET", path: "/status", wantCode: 200},
		{name: "status running", method: "GET", path: "/status", state: Running, wantCode: 200},
		{name: "start", method: "POST", path: "/start", body: `{"datasetId":"sample","speed":10}`, wantCode: 200},
		{name: "start default speed", method: "POST", path: "/start", body: `{"datasetId":"sample"}`, wantCode: 200},
		{name: "start again after stop", method: "POST", path: "/start", body: `{"datasetId":"other-set"}`, state: Stopped, wantCode: 200},
		{name: "start bad speed", method: "POST", path: "/start", body: `{"datasetId":"sample","speed":101}`, wantCode: 400, wantType: problemValidation},
		{name: "start speed zero", method: "POST", path: "/start", body: `{"datasetId":"sample","speed":0}`, wantCode: 400, wantType: problemValidation},
		{name: "start fractional speed", method: "POST", path: "/start", body: `{"datasetId":"sample","speed":2.5}`, wantCode: 400, wantType: problemValidation},
		{name: "start string speed", method: "POST", path: "/start", body: `{"datasetId":"sample","speed":"5"}`, wantCode: 400, wantType: problemValidation},
		{name: "start no dataset", method: "POST", path: "/start", body: `{"speed":5}`, wantCode: 400, wantType: problemValidation},
		{name: "start bad dataset id", method: "POST", path: "/start", body: `{"datasetId":"../etc"}`, wantCode: 400, wantType: problemValidation},
		{name: "start unknown member", method: "POST", path: "/start", body: `{"datasetId":"sample","x":1}`, wantCode: 400, wantType: problemValidation},
		{name: "start not json", method: "POST", path: "/start", body: `datasetId=sample`, wantCode: 400, wantType: problemValidation},
		{name: "start empty body", method: "POST", path: "/start", wantCode: 400, wantType: problemValidation},
		{name: "start two objects", method: "POST", path: "/start", body: `{"datasetId":"sample"}{}`, wantCode: 400, wantType: problemValidation},
		{name: "start unknown dataset", method: "POST", path: "/start", body: `{"datasetId":"no-such-set"}`, wantCode: 404, wantType: problemDatasetNotFound},
		{name: "start while running", method: "POST", path: "/start", body: `{"datasetId":"sample"}`, state: Running, wantCode: 409, wantType: problemIllegalTransition},
		{name: "start factory failure", method: "POST", path: "/start", body: `{"datasetId":"sample"}`, factory: &DatasetInvalidError{ID: "sample", Reason: "x"}, wantCode: 500, wantType: problemInternal},
		{name: "pause", method: "POST", path: "/pause", state: Running, wantCode: 200},
		{name: "pause idle", method: "POST", path: "/pause", wantCode: 409, wantType: problemIllegalTransition},
		{name: "resume", method: "POST", path: "/resume", state: Paused, wantCode: 200},
		{name: "resume running", method: "POST", path: "/resume", state: Running, wantCode: 409, wantType: problemIllegalTransition},
		{name: "stop", method: "POST", path: "/stop", state: Running, wantCode: 200},
		{name: "stop paused", method: "POST", path: "/stop", state: Paused, wantCode: 200},
		{name: "stop idle", method: "POST", path: "/stop", wantCode: 409, wantType: problemIllegalTransition},
		{name: "speed", method: "POST", path: "/speed", body: `{"speed":100}`, state: Running, wantCode: 200},
		{name: "speed paused", method: "POST", path: "/speed", body: `{"speed":1}`, state: Paused, wantCode: 200},
		{name: "speed bad", method: "POST", path: "/speed", body: `{"speed":0}`, state: Running, wantCode: 400, wantType: problemValidation},
		{name: "speed missing", method: "POST", path: "/speed", body: `{}`, state: Running, wantCode: 400, wantType: problemValidation},
		{name: "speed idle", method: "POST", path: "/speed", body: `{"speed":5}`, wantCode: 409, wantType: problemIllegalTransition},
		{name: "speed stopped", method: "POST", path: "/speed", body: `{"speed":5}`, state: Stopped, wantCode: 409, wantType: problemIllegalTransition},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, body := do(t, tc)
			if res.StatusCode != tc.wantCode {
				t.Fatalf("status %d, want %d: %s", res.StatusCode, tc.wantCode, body)
			}
			covered[tc.method+" "+tc.path+" "+itoa(tc.wantCode)] = true
			if tc.wantCode == 200 {
				if ct := res.Header.Get("Content-Type"); ct != "application/json" {
					t.Fatalf("content type %q", ct)
				}
				if err := validateJSON(t, statusSchema, body); err != nil {
					t.Fatalf("the body fails ReplayStatus: %v\n%s", err, body)
				}
				return
			}
			if ct := res.Header.Get("Content-Type"); ct != "application/problem+json" {
				t.Fatalf("content type %q", ct)
			}
			if err := validateJSON(t, problemSchema, body); err != nil {
				t.Fatalf("the body fails Problem: %v\n%s", err, body)
			}
			var p problem
			_ = json.Unmarshal(body, &p)
			if p.Type != tc.wantType || p.Status != tc.wantCode || p.Instance != tc.path || p.TraceID != "req-123" {
				t.Fatalf("problem %+v", p)
			}
		})
	}
	t.Run("500 on every route", func(t *testing.T) {
		for _, r := range []struct{ method, path, body string }{
			{"GET", "/status", ""}, {"POST", "/pause", ""}, {"POST", "/resume", ""}, {"POST", "/stop", ""}, {"POST", "/speed", `{"speed":5}`},
		} {
			c, _ := newCtl(t, "sample")
			// a session that panics when touched, to reach the 500 of every operation
			armed := false
			c.factory = func(_ context.Context, _ string, _ int) (Session, error) { return panicky{&armed}, nil }
			if _, err := c.Start(ctx, "sample", 1); err != nil {
				t.Fatal(err)
			}
			armed = true
			if r.path == "/resume" {
				c.mu.Lock()
				c.state = Paused
				c.mu.Unlock()
			}
			srv := httptest.NewServer(Handler(c, nil, testGuard))
			res, b := send(t, r.method, srv.URL+r.path, r.body)
			srv.Close()
			if res.StatusCode != 500 || validateJSON(t, problemSchema, b) != nil {
				t.Fatalf("%s %s: %d %s", r.method, r.path, res.StatusCode, b)
			}
			var p problem
			_ = json.Unmarshal(b, &p)
			if p.Type != problemInternal || strings.Contains(string(b), "boom") {
				t.Fatalf("%s %s: %s (a 500 must not leak the cause)", r.method, r.path, b)
			}
			covered[r.method+" "+r.path+" 500"] = true
		}
	})
	t.Run("401 and 403 on every route", func(t *testing.T) {
		for _, r := range allRoutes {
			c, _ := newCtl(t, "sample")
			srv := httptest.NewServer(Handler(c, nil, testGuard))
			for _, tc := range []struct {
				authorization string
				want          int
				typ           string
			}{{"", 401, "urn:pptrade:problem:unauthorized"}, {"Bearer " + traderToken, 403, "urn:pptrade:problem:forbidden"}} {
				res, body := sendAs(t, tc.authorization, r.method, srv.URL+r.path, r.body)
				if res.StatusCode != tc.want || res.Header.Get("Content-Type") != "application/problem+json" || validateJSON(t, problemSchema, body) != nil {
					t.Fatalf("%s %s: %d %s %s", r.method, r.path, res.StatusCode, res.Header.Get("Content-Type"), body)
				}
				var p problem
				_ = json.Unmarshal(body, &p)
				if p.Type != tc.typ || p.Status != tc.want {
					t.Fatalf("%s %s: problem %+v", r.method, r.path, p)
				}
				covered[r.method+" "+r.path+" "+itoa(tc.want)] = true
			}
			srv.Close()
		}
	})
	t.Run("the contract is covered", func(t *testing.T) {
		var missing []string
		for _, op := range contract {
			if !covered[op] {
				missing = append(missing, op)
			}
		}
		if len(missing) > 0 {
			t.Fatalf("no handler test for: %v", missing)
		}
		if len(contract) < 20 {
			t.Fatalf("only %d operations read from the contract: the parser found too little", len(contract))
		}
	})
}

// panicky is a session that panics when touched, once armed (it must survive the Start).
type panicky struct{ armed *bool }

func (panicky) Run(c context.Context) error { <-c.Done(); return c.Err() }
func (p panicky) Pause()                    { p.boom() }
func (p panicky) Resume()                   { p.boom() }
func (p panicky) SetSpeed(int) error        { p.boom(); return nil }
func (p panicky) Position() (int64, int64)  { p.boom(); return 0, 0 }
func (p panicky) Stats() SessionStats       { return SessionStats{} }
func (p panicky) boom() {
	if *p.armed {
		panic("boom")
	}
}

func TestUnknownRoutesAndWrongMethodsAreNotOurRoutes(t *testing.T) {
	c, _ := newCtl(t, "sample")
	srv := httptest.NewServer(Handler(c, nil, testGuard))
	defer srv.Close()
	for _, r := range []struct {
		method, path string
		want         int
	}{{"GET", "/nope", 404}, {"POST", "/status", 405}, {"GET", "/start", 405}, {"DELETE", "/stop", 405}} {
		res, _ := send(t, r.method, srv.URL+r.path, "")
		if res.StatusCode != r.want {
			t.Errorf("%s %s: %d, want %d", r.method, r.path, res.StatusCode, r.want)
		}
	}
}

func TestAnOversizedBodyIsRefused(t *testing.T) {
	c, _ := newCtl(t, "sample")
	srv := httptest.NewServer(Handler(c, nil, testGuard))
	defer srv.Close()
	big := `{"datasetId":"sample","speed":1,"pad":"` + strings.Repeat("x", 100<<10) + `"}`
	res, _ := send(t, "POST", srv.URL+"/start", big)
	if res.StatusCode != 400 {
		t.Fatalf("status %d", res.StatusCode)
	}
}

func validateJSON(t *testing.T, s *jsonschema.Schema, doc []byte) error {
	t.Helper()
	v, err := jsonschema.UnmarshalJSON(bytes.NewReader(doc))
	if err != nil {
		t.Fatalf("not JSON: %v", err)
	}
	return s.Validate(v)
}

func itoa(n int) string { b, _ := json.Marshal(n); return string(b) }
