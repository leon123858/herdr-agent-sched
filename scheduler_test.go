package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

type arrival struct {
	model    string
	release  chan struct{}
	canceled <-chan struct{}
}
type response struct {
	code int
	body string
}

func fixture(t *testing.T, limit int, policy ...string) (*Scheduler, *httptest.Server, <-chan arrival) {
	t.Helper()
	received := make(chan arrival, 20)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("X-Run-ID") != "" {
			t.Error("invalid upstream path or internal header leak")
		}
		if r.Header.Get("Authorization") != "Bearer client-test-token" {
			t.Error("client Authorization was changed")
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		model, _ := body["model"].(string)
		if body["unknown"] != "preserved" {
			t.Error("unknown field lost")
		}
		a := arrival{model: model, release: make(chan struct{}), canceled: r.Context().Done()}
		received <- a
		if model == "error" {
			w.WriteHeader(429)
			fmt.Fprint(w, "gateway error")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: first\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-a.release:
			fmt.Fprint(w, "data: done\n\n")
		case <-r.Context().Done():
		}
	}))
	s := newScheduler(limit, 32, time.Minute)
	if len(policy) > 0 {
		s.policy = policy[0]
	}
	u, _ := url.Parse(up.URL)
	front := httptest.NewServer(handler(s, u, 5*time.Second, 5*time.Second))
	t.Cleanup(func() { front.CloseClientConnections(); front.Close(); up.CloseClientConnections(); up.Close() })
	return s, front, received
}
func id(run string) Identity { return Identity{run + "@instance", "session-" + run, run} }
func submit(t *testing.T, front *httptest.Server, run, model string) (context.CancelFunc, <-chan *http.Response) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	body, _ := json.Marshal(map[string]string{"model": model, "unknown": "preserved"})
	req, _ := http.NewRequestWithContext(ctx, "POST", front.URL+"/v1/chat/completions", bytes.NewReader(body))
	if run != "" {
		i := id(run)
		req.Header.Set("X-Agent-ID", i.Agent)
		req.Header.Set("X-Session-ID", i.Session)
		req.Header.Set("X-Run-ID", i.Run)
	}
	req.Header.Set("Authorization", "Bearer client-test-token")
	responses := make(chan *http.Response, 1)
	go func() { res, _ := front.Client().Do(req); responses <- res }()
	return cancel, responses
}
func take[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for channel")
		var zero T
		return zero
	}
}
func observed(t *testing.T, ch <-chan arrival, model string) arrival {
	t.Helper()
	a := take(t, ch)
	if a.model != model {
		t.Fatalf("upstream received %q, expected %q", a.model, model)
	}
	return a
}
func state(t *testing.T, s *Scheduler, predicate func(Snapshot) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		snap := s.snapshot()
		s.mu.Unlock()
		if predicate(snap) {
			return
		}
		runtime.Gosched()
	}
	t.Fatal("scheduler state did not converge")
}
func event(t *testing.T, s *Scheduler, e Event) {
	t.Helper()
	if err := s.event(e); err != nil {
		t.Fatal(err)
	}
}
func complete(t *testing.T, responses <-chan *http.Response) response {
	t.Helper()
	res := take(t, responses)
	if res == nil {
		t.Fatal("missing response")
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response{res.StatusCode, string(body)}
}
func TestRunToIdleDemo(t *testing.T) {
	s, front, received := fixture(t, 1, "run_to_idle")
	_, a1 := submit(t, front, "A", "A1")
	a := observed(t, received, "A1")
	_, b := submit(t, front, "B", "B")
	state(t, s, func(s Snapshot) bool { return len(s.Pending) == 1 })
	res := take(t, a1)
	if res == nil {
		t.Fatal("SSE headers did not arrive")
	}
	first := make([]byte, len("data: first\n\n"))
	if _, err := io.ReadFull(res.Body, first); err != nil || string(first) != "data: first\n\n" {
		t.Fatalf("first SSE chunk: %q %v", first, err)
	}
	close(a.release)
	if _, err := io.ReadAll(res.Body); err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	state(t, s, func(s Snapshot) bool { return s.Owner == "A" && s.Capacity == 1 && len(s.Pending) == 1 })
	t.Log("A1 結束，A 持有服務權，B 排隊，upstream 空閒")
	_, a2 := submit(t, front, "A", "A2")
	next := observed(t, received, "A2")
	t.Log("upstream 收到 A2")
	close(next.release)
	complete(t, a2)
	event(t, s, Event{Identity: id("A"), Action: "end"})
	t.Log("A 結束")
	next = observed(t, received, "B")
	t.Log("upstream 收到 B")
	close(next.release)
	complete(t, b)
	event(t, s, Event{Identity: id("A"), Action: "start"})
	_, late := submit(t, front, "A", "late")
	if got := complete(t, late); got.code != 409 {
		t.Fatalf("terminal request returned %d", got.code)
	}
}
func TestWaitParallelCancelAndReap(t *testing.T) {
	s, front, received := fixture(t, 2, "run_to_idle")
	cancelA, a := submit(t, front, "A", "A")
	first := observed(t, received, "A")
	_, a2 := submit(t, front, "A", "A2")
	second := observed(t, received, "A2")
	state(t, s, func(s Snapshot) bool { return s.Capacity == 0 && len(s.InFlight) == 2 })
	cancelB, b := submit(t, front, "B", "B")
	event(t, s, Event{Identity: id("C"), Action: "start", Parent: "A"})
	event(t, s, Event{Identity: id("D"), Action: "start", Parent: "A"})
	event(t, s, Event{Identity: Identity{Run: "A"}, Action: "wait", Target: "C"})
	if err := s.event(Event{Identity: Identity{Run: "C"}, Action: "wait", Target: "A"}); err == nil {
		t.Fatal("accepted cycle")
	}
	_, d := submit(t, front, "D", "D")
	state(t, s, func(s Snapshot) bool { return len(s.Pending) == 2 })
	_, unrelated := submit(t, front, "E", "E")
	state(t, s, func(s Snapshot) bool { return len(s.Pending) == 3 })
	_, c := submit(t, front, "C", "C")
	state(t, s, func(s Snapshot) bool { return len(s.Pending) == 4 })
	cancelB()
	take(t, b)
	state(t, s, func(s Snapshot) bool { return len(s.Pending) == 3 })
	ares := take(t, a)
	cancelA()
	ares.Body.Close()
	take(t, first.canceled)
	child := observed(t, received, "C")
	cres := take(t, c)
	event(t, s, Event{Identity: id("C"), Action: "abort"})
	take(t, child.canceled)
	cres.Body.Close()
	close(second.release)
	complete(t, a2)
	state(t, s, func(s Snapshot) bool {
		return s.Owner == "A" && s.Capacity == 2 && len(s.Pending) == 2 && len(s.Runs["A"].Waits) == 0
	})
	s.mu.Lock()
	s.runs["A"].Seen = time.Now().Add(-2 * time.Minute)
	s.mu.Unlock()
	s.reap(time.Now())
	background := observed(t, received, "D")
	close(background.release)
	complete(t, d)
	event(t, s, Event{Identity: id("D"), Action: "end"})
	last := observed(t, received, "E")
	close(last.release)
	complete(t, unrelated)
}
func TestPrioritySwitchAndErrors(t *testing.T) {
	s, front, received := fixture(t, 1, "run_to_idle")
	_, one := submit(t, front, "A", "A")
	current := observed(t, received, "A")
	_, b := submit(t, front, "B", "B")
	state(t, s, func(s Snapshot) bool { return len(s.Pending) == 1 })
	_, c := submit(t, front, "C", "error")
	state(t, s, func(s Snapshot) bool { return len(s.Pending) == 2 })
	priority := 80
	event(t, s, Event{Identity: Identity{Agent: "C"}, Action: "agent", Priority: &priority})
	close(current.release)
	complete(t, one)
	event(t, s, Event{Identity: id("A"), Action: "end"})
	observed(t, received, "error")
	if out := complete(t, c); out.code != 429 || out.body != "gateway error" {
		t.Fatalf("upstream error changed: %+v", out)
	}
	event(t, s, Event{Action: "policy", Target: "fifo"})
	current = observed(t, received, "B")
	close(current.release)
	complete(t, b)
	event(t, s, Event{Identity: id("Z"), Action: "abort"})
	event(t, s, Event{Identity: id("Z"), Action: "start"})
	_, late := submit(t, front, "Z", "late")
	if out := complete(t, late); out.code != 409 {
		t.Fatal(out)
	}
}

func TestClassificationUsesOriginalRequest(t *testing.T) {
	const gatewayModel = "agentsched-default"
	body := fmt.Sprintf(`{"model":%q,"tools":[{"type":"function","function":{"name":"tool","description":%q}}],"messages":[{"role":"user","content":"urgent task at the end"}]}`,
		gatewayModel, strings.Repeat("x", classificationInputLimit+1))
	classified, forwarded := make(chan string, 1), make(chan string, 1)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		var chat struct {
			Model    string
			Messages []struct{ Content string }
		}
		if err := json.Unmarshal(payload, &chat); err != nil {
			t.Error(err)
			http.Error(w, "invalid chat", http.StatusBadRequest)
			return
		}
		if chat.Model == "classifier" {
			classified <- chat.Messages[1].Content
			fmt.Fprint(w, `{"choices":[{"message":{"content":"urgent"}}]}`)
			return
		}
		forwarded <- string(payload)
	}))
	defer backend.Close()
	upstream, _ := url.Parse(backend.URL)
	s := newScheduler(1, 32, time.Minute)
	s.classifier = &Classifier{base: backend.URL, model: "classifier", cache: map[[32]byte]string{}, active: map[[32]byte]bool{}}
	event(t, s, Event{Action: "policy", Target: "classify"})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	identity := id("A")
	req.Header.Set("X-Agent-ID", identity.Agent)
	req.Header.Set("X-Session-ID", identity.Session)
	req.Header.Set("X-Run-ID", identity.Run)
	rec := httptest.NewRecorder()
	handler(s, upstream, time.Second, time.Second).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("chat returned %d: %s", rec.Code, rec.Body)
	}
	if got := take(t, classified); !strings.Contains(got, "urgent task at the end") {
		t.Fatal("classifier lost the latest user message")
	}
	if got := take(t, forwarded); got != body {
		t.Fatal("forwarded body was changed")
	}
}

func TestProxyPreservesClientRequest(t *testing.T) {
	const body = " { \"model\": \"agentsched-default\", \"extra\": 42 }\n"
	const credentials = "Bearer client-token"
	const apiKey = "client-api-key"
	cases := []struct {
		method, path string
	}{
		{http.MethodPost, "/v1/responses?tag=one&tag=two"},
		{http.MethodPut, "/custom//a%2Fb?literal=a;b&escape=%2f"},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != tc.method || r.RequestURI != "/gateway"+tc.path {
					t.Errorf("upstream got %s %s", r.Method, r.RequestURI)
				}
				if r.Header.Get("Authorization") != credentials || r.Header.Get("x-api-key") != apiKey ||
					r.Header.Get("Anthropic-Version") != "2023-06-01" {
					t.Error("client headers were changed")
				}
				if r.Header.Get("X-Request-ID") != "" {
					t.Error("internal request header reached the upstream")
				}
				got, err := io.ReadAll(r.Body)
				if err != nil || string(got) != body {
					t.Errorf("upstream body = %q, read error = %v", got, err)
				}
				http.Error(w, "gateway validation", http.StatusUnprocessableEntity)
			}))
			defer backend.Close()
			target, _ := url.Parse(backend.URL + "/gateway/")
			proxy := handler(newScheduler(1, 8, time.Minute), target, time.Second, time.Second)
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(body))
			req.Header.Set("Authorization", credentials)
			req.Header.Set("x-api-key", apiKey)
			req.Header.Set("Anthropic-Version", "2023-06-01")
			req.Header.Set("X-Request-ID", "internal")
			rec := httptest.NewRecorder()
			proxy.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnprocessableEntity || rec.Body.String() != "gateway validation\n" {
				t.Fatalf("proxy returned %d %q", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestInferenceRoutesShareConcurrency(t *testing.T) {
	type inference struct {
		path    string
		release chan struct{}
	}
	arrived := make(chan inference, 4)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models", "/v1/messages/count_tokens":
			w.WriteHeader(http.StatusNoContent)
			return
		}
		request := inference{path: r.URL.Path, release: make(chan struct{})}
		arrived <- request
		select {
		case <-request.release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer backend.Close()
	target, _ := url.Parse(backend.URL)
	s := newScheduler(1, 8, time.Minute)
	proxy := handler(s, target, 5*time.Second, 5*time.Second)
	submit := func(method, path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader("invalid JSON")))
		return rec
	}
	paths := []string{"/v1/chat/completions", "/v1/responses", "/v1/messages", "/v1/completions"}
	results := make(chan int, len(paths))
	for i, path := range paths {
		go func() { results <- submit(http.MethodPost, path).Code }()
		state(t, s, func(snap Snapshot) bool {
			return len(snap.InFlight) == 1 && len(snap.Pending) == i
		})
	}
	first := take(t, arrived)
	select {
	case extra := <-arrived:
		t.Fatalf("unexpected simultaneous inference: %s", extra.path)
	default:
	}
	for _, check := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, "/v1/models", http.StatusNoContent},
		{http.MethodPost, "/v1/messages/count_tokens", http.StatusNoContent},
		{http.MethodGet, "/admin/status", http.StatusOK},
		{http.MethodGet, "/admin/unknown", http.StatusNotFound},
	} {
		if got := submit(check.method, check.path).Code; got != check.status {
			t.Errorf("%s returned %d, want %d", check.path, got, check.status)
		}
	}
	for i, path := range paths {
		request := first
		if i > 0 {
			request = take(t, arrived)
		}
		close(request.release)
		if request.path != path {
			t.Errorf("upstream got %s, want %s", request.path, path)
		}
		if got := take(t, results); got != http.StatusNoContent {
			t.Errorf("%s returned %d, want %d", path, got, http.StatusNoContent)
		}
	}
}

func TestClassificationLateAndCached(t *testing.T) {
	s, front, received := fixture(t, 1, "run_to_idle")
	input := make(chan string, 4)
	release := make(chan struct{})
	classifier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		input <- string(body)
		select {
		case <-release:
			fmt.Fprint(w, `{"choices":[{"message":{"content":"urgent"}}]}`)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(classifier.Close)
	s.classifier = &Classifier{base: classifier.URL + "/v1", model: "small", cache: map[[32]byte]string{}, active: map[[32]byte]bool{}}
	event(t, s, Event{Action: "policy", Target: "classify"})
	event(t, s, Event{Identity: id("A"), Action: "start", Task: "review release"})
	_, a := submit(t, front, "A", "test")
	data := take(t, input)
	if !bytes.Contains([]byte(data), []byte("review release")) || !bytes.Contains([]byte(data), []byte("preserved")) {
		t.Fatalf("classifier did not see task and request: %s", data)
	}
	event(t, s, Event{Identity: id("A"), Action: "abort"})
	if got := complete(t, a); got.code != 409 {
		t.Fatal(got)
	}
	close(release)
	state(t, s, func(Snapshot) bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.classifier.cache) == 1
	})
	event(t, s, Event{Identity: id("B"), Action: "start", Task: "review release"})
	_, b := submit(t, front, "B", "test")
	next := observed(t, received, "test")
	close(next.release)
	complete(t, b)
	select {
	case <-input:
		t.Fatal("repeated classifier call for cached input")
	default:
	}
	event(t, s, Event{Identity: id("A"), Action: "start"})
	_, late := submit(t, front, "A", "test")
	if got := complete(t, late); got.code != 409 {
		t.Fatal(got)
	}
	select {
	case unexpected := <-received:
		t.Fatalf("unexpected upstream request: %s", unexpected.model)
	default:
	}
}

func TestNonStreamingAndQueueTimeout(t *testing.T) {
	arrived := make(chan string, 4)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		arrived <- string(body)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"tool_calls":[{"id":"call-1"}]}}]}`)
	}))
	t.Cleanup(upstream.Close)
	s := newScheduler(1, 2, time.Minute)
	s.policy = "run_to_idle"
	u, _ := url.Parse(upstream.URL)
	front := httptest.NewServer(handler(s, u, 50*time.Millisecond, time.Second))
	t.Cleanup(front.Close)
	_, a := submit(t, front, "A", "A")
	if got := complete(t, a); got.code != 200 || !bytes.Contains([]byte(got.body), []byte("call-1")) {
		t.Fatal(got)
	}
	take(t, arrived)
	_, b := submit(t, front, "B", "B")
	if got := complete(t, b); got.code != 504 {
		t.Fatal(got)
	}
	event(t, s, Event{Identity: id("A"), Action: "end"})
	_, c := submit(t, front, "C", "C")
	if got := complete(t, c); got.code != 200 {
		t.Fatal(got)
	}
	if in := take(t, arrived); !bytes.Contains([]byte(in), []byte(`"model":"C"`)) {
		t.Fatalf("expired request reached gateway: %s", in)
	}
}

func TestFullQueueAllowsOwnerAndDependency(t *testing.T) {
	s := newScheduler(1, 1, time.Minute)
	s.policy = "run_to_idle"
	id := func(run string) Identity { return Identity{Agent: "worker", Session: "session", Run: run} }
	request := func(run string) *pending {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		return &pending{Request: Request{Identity: id(run), Body: json.RawMessage(`{"model":"demo"}`)},
			ctx: ctx, cancel: cancel, ready: make(chan int, 1), queuedUntil: time.Now().Add(time.Minute)}
	}
	admit := func(p *pending) {
		t.Helper()
		if _, err := s.enqueue(p); err != nil {
			t.Fatal(err)
		}
	}
	owner := request("owner")
	admit(owner)
	s.done(owner)
	blocked := request("blocked")
	admit(blocked)
	admit(request("owner"))
	s.done(s.flight[s.next])
	event(t, s, Event{Action: "start", Identity: id("child")})
	event(t, s, Event{Action: "wait", Identity: id("owner"), Target: "child"})
	child := request("child")
	admit(child)
	if s.flight[child.ID] != child || len(s.queue) != 1 || s.queue[0] != blocked {
		t.Fatal("eligible dependency did not bypass blocked queue")
	}
	snapshot := s.snapshot()
	if snapshot.Pending[0].Body != nil || snapshot.InFlight[0].Body != nil || len(child.Body) == 0 {
		t.Fatal("chat body leaked to snapshot or was removed from live request")
	}
}

func TestPolicySkipsIneligibleRequests(t *testing.T) {
	request := func(n uint64, run, class string) Request {
		return Request{ID: n, Identity: Identity{Run: run}, Class: class}
	}
	s := Snapshot{Capacity: 1, Runs: map[string]Run{
		"parent": {State: "active", Effective: 20, Waits: map[string]bool{"child": true}},
		"child":  {State: "active", Effective: 1},
		"other":  {State: "active", Effective: 10},
	}}
	s.Pending = []Request{request(1, "parent", "normal"), request(2, "other", "normal")}
	if d := builtin("run_to_idle").Decide(s); d.Owner != "other" || len(d.Admit) != 1 || d.Admit[0] != 2 {
		t.Fatalf("ready unrelated Run was blocked: %+v", d)
	}
	s.Pending = append(s.Pending, request(3, "child", "normal"))
	if d := builtin("run_to_idle").Decide(s); d.Owner != "parent" || len(d.Admit) != 1 || d.Admit[0] != 3 {
		t.Fatalf("ready dependency was skipped: %+v", d)
	}
	s.Pending = []Request{request(1, "child", "normal"), request(2, "parent", ""), request(3, "other", "normal")}
	if d := builtin("classify").Decide(s); len(d.Admit) != 1 || d.Admit[0] != 3 {
		t.Fatalf("classification bypassed priority: %+v", d)
	}
}

func TestAnonymousChat(t *testing.T) {
	s, front, received := fixture(t, 1)
	_, first := submit(t, front, "", "first")
	a := observed(t, received, "first")
	res := take(t, first)
	if res == nil || res.StatusCode != 200 || res.Header.Get("X-Request-ID") == "" {
		t.Fatalf("unexpected response: %v", res)
	}
	firstChunk := make([]byte, len("data: first\n\n"))
	if _, err := io.ReadFull(res.Body, firstChunk); err != nil || string(firstChunk) != "data: first\n\n" {
		t.Fatalf("first SSE chunk: %q, %v", firstChunk, err)
	}
	s.mu.Lock()
	snapshot := s.snapshot()
	s.mu.Unlock()
	if snapshot.Policy != "rr" || len(snapshot.Runs) != 0 || len(snapshot.InFlight) != 1 || snapshot.Capacity != 0 {
		t.Fatalf("unexpected state: %+v", snapshot)
	}
	_, second := submit(t, front, "", "second")
	stateWhenQueued := func(s Snapshot) bool { return len(s.Pending) == 1 && len(s.InFlight) == 1 }
	// Keep the first stream open until the second request is queued.
	state(t, s, stateWhenQueued)
	close(a.release)
	res.Body.Close()
	close(observed(t, received, "second").release)
	if got := complete(t, second); got.code != 200 {
		t.Fatal(got)
	}

	event(t, s, Event{Action: "policy", Target: "run_to_idle"})
	_, rejected := submit(t, front, "", "rejected")
	if got := complete(t, rejected); got.code != 409 || !bytes.Contains([]byte(got.body), []byte("rr or fifo")) {
		t.Fatal(got)
	}
	for _, agent := range []string{"", "partial"} {
		req := httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewBufferString(`{"model":"demo"}`))
		req.Header.Set("X-Agent-ID", agent)
		rec := httptest.NewRecorder()
		handler(s, nil, time.Second, time.Second).ServeHTTP(rec, req)
		if rec.Code != 409 || rec.Body.String() != "invalid identity\n" {
			t.Fatalf("partial identity: %d %s", rec.Code, rec.Body)
		}
	}
}

func TestRoundRobinMixedQueue(t *testing.T) {
	s := newScheduler(1, 16, time.Minute)
	add := func(agent, run string) *pending {
		var identity Identity
		if agent != "" {
			identity = Identity{agent, "session", run}
		}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		p := &pending{Request: Request{Identity: identity}, ctx: ctx, cancel: cancel,
			ready: make(chan int, 1), queuedUntil: time.Now().Add(time.Minute)}
		if _, err := s.enqueue(p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	blocker := add("", "")
	first := add("agent-a", "a1")
	second := add("agent-a", "a2")
	anonymous := add("", "")
	canceled := add("", "")
	canceled.cancel()
	expired := add("agent-b", "expired")
	expired.queuedUntil = time.Now().Add(-time.Second)
	third := add("agent-b", "b1")
	last := add("", "")
	if err := s.event(Event{Action: "policy", Target: "run_to_idle"}); err == nil || s.policy != "rr" {
		t.Fatal("advanced policy accepted with anonymous work queued")
	}
	snapshot := s.snapshot()
	snapshot.Capacity = 3
	want := []uint64{first.ID, anonymous.ID, third.ID}
	if decision := policies["rr"].Decide(snapshot); !slices.Equal(decision.Admit, want) {
		t.Fatalf("dispatch order: got %v, want %v", decision.Admit, want)
	}
	s.limit = 3
	s.done(blocker)
	for i, p := range []*pending{first, anonymous, third} {
		if take(t, p.ready) != 200 || s.flight[p.ID] != p {
			t.Fatalf("request %d was not admitted in first dispatch", i)
		}
	}
	if take(t, canceled.ready) != 499 || take(t, expired.ready) != 504 {
		t.Fatal("canceled or expired request was dispatched")
	}
	s.done(first)
	if take(t, second.ready) != 200 {
		t.Fatal("agent A did not get its next turn")
	}
	s.done(third)
	if take(t, last.ready) != 200 || len(s.rrOrder) != 0 {
		t.Fatal("anonymous FIFO order or group cleanup failed")
	}
	event(t, s, Event{Action: "policy", Target: "run_to_idle"})
	if s.flight[last.ID] != last || s.flight[anonymous.ID] != anonymous {
		t.Fatal("strategy change interrupted in-flight anonymous work")
	}
}
