package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"agentsched/internal/settings"
)

func TestHerdrRunLifecycle(t *testing.T) {
	s := newScheduler(1, 10, time.Second)
	s.policy = "run_to_idle"
	var agent *herdrAgent
	s.herdr = &herdrRuntime{socket: "session-a", lookup: func(context.Context, string) (*herdrAgent, error) {
		return agent, nil
	}}
	start := func(id string, seq uint64) {
		t.Helper()
		err := s.event(Event{Action: "start", Identity: Identity{Agent: "worker", Session: "session", Run: id},
			Pane: "w1:p1", HerdrSocket: "session-a", herdrBaseline: &seq})
		if err != nil {
			t.Fatal(err)
		}
	}
	notify := func(name, status, socket string, want, wantError bool) {
		t.Helper()
		got, err := s.applyHerdr(context.Background(), herdrNotice{Name: name, Status: status, Socket: socket, Pane: "w1:p1"})
		if got != want || (err != nil) != wantError {
			t.Fatalf("%s %s: applied=%t, err=%v", name, status, got, err)
		}
	}
	const status = "pane.agent_status_changed"
	start("first", 1)
	request := func(run string) *pending {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		p := &pending{
			Request: Request{Identity: Identity{Agent: "worker", Session: "session", Run: run}},
			ctx:     ctx, cancel: cancel, ready: make(chan int, 1),
			queuedUntil: time.Now().Add(time.Second),
		}
		if _, err := s.enqueue(p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	first := request("first")
	<-first.ready
	s.done(first)
	queued := request("queued")
	select {
	case <-queued.ready:
		t.Fatal("queued Run dispatched while Herdr Run still owned the scheduler")
	default:
	}
	seq := uint64(2)
	agent = &herdrAgent{Status: "idle", Sequence: &seq}
	notify(status, "idle", "session-b", false, true)
	notify(status, "blocked", "session-a", false, false)
	notify(status, "idle", "session-a", true, false)
	select {
	case code := <-queued.ready:
		if code != 200 {
			t.Fatalf("queued request returned %d", code)
		}
	default:
		t.Fatal("Herdr END did not release queued request")
	}
	s.done(queued)
	notify(status, "idle", "session-a", false, false)

	start("second", 2)
	notify(status, "idle", "session-a", false, false)
	seq = 3
	agent.Status = "working"
	notify(status, "idle", "session-a", false, false)
	notify("pane.exited", "", "session-a", false, false)
	seq = 4
	agent.Status = "done"
	notify(status, "done", "session-a", true, false)

	start("third", 4)
	agent = nil
	notify("pane.closed", "", "session-a", true, false)
	start("lost", 5)
	s.reap(time.Now().Add(2 * time.Second))
	if s.runs["lost"].State == "active" {
		t.Fatal("Run survived its lease")
	}
}

func TestHerdrRegistrationRestoredByHeartbeat(t *testing.T) {
	s := newScheduler(1, 10, 0)
	s.policy = "run_to_idle"
	seq := uint64(7)
	current := &herdrAgent{Status: "working", Sequence: &seq}
	s.herdr = &herdrRuntime{socket: "session-a", lookup: func(context.Context, string) (*herdrAgent, error) {
		value := *current.Sequence
		return &herdrAgent{Status: current.Status, Sequence: &value}, nil
	}}
	id := Identity{Agent: "worker", Session: "session", Run: "recovered"}
	target, err := url.Parse("http://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	admin := handler(s, target, time.Second, time.Second, settings.Upstream{})
	post := func(action string) {
		t.Helper()
		data, err := json.Marshal(Event{Action: action, Identity: id, Pane: "w1:p1", HerdrSocket: "session-a"})
		if err != nil {
			t.Fatal(err)
		}
		res := httptest.NewRecorder()
		admin.ServeHTTP(res, httptest.NewRequest("POST", "/admin/events", bytes.NewReader(data)))
		if res.Code != 200 {
			t.Fatalf("%s returned %d: %s", action, res.Code, res.Body)
		}
	}
	post("heartbeat")
	seq++
	current.Status = "done"
	got, err := s.applyHerdr(context.Background(), herdrNotice{Name: "pane.agent_status_changed", Status: "done", Socket: "session-a", Pane: "w1:p1"})
	if err != nil || !got || s.runs[id.Run].State != "end" {
		t.Fatalf("recovered Run did not end: applied=%t err=%v", got, err)
	}

	id.Run = "restart-before-settle"
	post("herdr-settled")
	post("heartbeat")
	if s.runs[id.Run].State != "end" {
		t.Fatal("settle fallback failed or late heartbeat reopened the Run")
	}
}

func TestHerdrSettledRunDoesNotBlockNextExecution(t *testing.T) {
	for _, settleFirst := range []bool{true, false} {
		s := newScheduler(1, 10, 0)
		s.policy = "run_to_idle"
		s.herdr = &herdrRuntime{socket: "socket"}
		first := Identity{Agent: "worker", Session: "session", Run: "first"}
		next := first
		next.Run = "next"
		start := func(id Identity, seq uint64) {
			event(t, s, Event{Action: "start", Identity: id, Pane: "pane", HerdrSocket: "socket", herdrBaseline: &seq})
		}
		settle := func() {
			event(t, s, Event{Action: "herdr-settled", Identity: first, Pane: "pane", HerdrSocket: "socket"})
		}
		start(first, 1)
		if settleFirst {
			settle()
			if s.runs[first.Run].State != "active" {
				t.Fatal("settled event ended healthy Run before Herdr confirmation")
			}
			start(next, 3)
		} else {
			start(next, 3)
			settle()
		}
		if s.runs[first.Run].State != "end" || s.runs[next.Run].State != "active" {
			t.Fatalf("settleFirst=%t: prior execution did not end cleanly", settleFirst)
		}
	}
}
