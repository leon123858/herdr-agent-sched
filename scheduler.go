package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Identity struct {
	Agent   string `json:"agent"`
	Session string `json:"session"`
	Run     string `json:"run"`
}
type Run struct {
	herdrManaged  bool
	herdrSettled  bool
	herdrBaseline *uint64
	Identity
	Pane       string          `json:"pane,omitempty"`
	Parent     string          `json:"parent,omitempty"`
	Task       string          `json:"-"`
	Waits      map[string]bool `json:"waits_for"`
	State      string          `json:"state"`
	Priority   *int            `json:"override,omitempty"`
	Effective  int             `json:"priority"`
	Seen       time.Time       `json:"last_seen"`
	StartedAt  time.Time       `json:"started_at"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
}
type Event struct {
	herdrCurrent  *herdrAgent
	HerdrSocket   string `json:"herdr_socket,omitempty"`
	herdrBaseline *uint64
	Identity
	Pane     string `json:"pane"`
	Action   string `json:"action"`
	Target   string `json:"target"`
	Parent   string `json:"parent"`
	Task     string `json:"task"`
	Priority *int   `json:"priority"`
}
type Request struct {
	ID uint64 `json:"id"`
	Identity
	Model string          `json:"model"`
	Body  json.RawMessage `json:"-"`
	Class string          `json:"classification,omitempty"`
}
type pending struct {
	Request
	ctx                    context.Context
	cancel                 context.CancelFunc
	ready                  chan int
	queuedUntil            time.Time
	classificationTask     string
	classificationKey      [32]byte
	classificationKeyReady bool
}
type Snapshot struct {
	rrOrder  []string
	Owner    string         `json:"owner"`
	Runs     map[string]Run `json:"runs"`
	Pending  []Request      `json:"pending"`
	InFlight []Request      `json:"in_flight"`
	Capacity int            `json:"capacity"`
	Policy   string         `json:"policy"`
	Reason   string         `json:"reason"`
	Agents   map[string]int `json:"agent_priorities"`
	Lease    string         `json:"lease"`
}
type Decision struct {
	Owner  string
	Admit  []uint64
	Reason string
}
type Policy interface{ Decide(Snapshot) Decision }
type builtin string

const defaultPolicy = "rr"

var policies = map[string]Policy{"rr": builtin("rr"), "fifo": builtin("fifo"), "run_to_idle": builtin("run_to_idle"), "classify": builtin("classify")}

func (p builtin) Decide(s Snapshot) Decision {
	d := Decision{Reason: "waiting for upstream capacity"}
	if p == "run_to_idle" && s.Runs[s.Owner].State == "active" {
		d.Owner = s.Owner
	}
	if s.Capacity == 0 {
		return d
	}
	if p == "rr" {
		return roundRobin(s)
	}
	q := s.Pending
	if p == "classify" {
		q = make([]Request, 0, len(s.Pending))
		for _, r := range s.Pending {
			if r.Class != "" {
				q = append(q, r)
			}
		}
	} else if p != "fifo" {
		q = append([]Request(nil), q...)
	}
	if p != "fifo" {
		sort.SliceStable(q, func(i, j int) bool {
			if p == "classify" && (q[i].Class == "urgent") != (q[j].Class == "urgent") {
				return q[i].Class == "urgent"
			}
			return s.Runs[q[i].Run].Effective > s.Runs[q[j].Run].Effective
		})
	}
	if p == "run_to_idle" && d.Owner == "" {
		dispatchable := map[string]bool{}
		for _, r := range q {
			if s.Runs[r.Run].State == "active" && len(s.Runs[r.Run].Waits) == 0 {
				dispatchable[r.Run] = true
			}
		}
		var canDispatch func(string) bool
		canDispatch = func(id string) bool {
			if ready, seen := dispatchable[id]; seen {
				return ready
			}
			dispatchable[id] = false
			if s.Runs[id].State == "active" {
				for child := range s.Runs[id].Waits {
					if canDispatch(child) {
						dispatchable[id] = true
						break
					}
				}
			}
			return dispatchable[id]
		}
		for _, r := range q {
			if canDispatch(r.Run) {
				d.Owner = r.Run
				break
			}
		}
	}
	eligible := map[string]bool{}
	var visit func(string)
	visit = func(id string) {
		if eligible[id] || s.Runs[id].State != "active" {
			return
		}
		eligible[id] = true
		for child := range s.Runs[id].Waits {
			visit(child)
		}
	}
	visit(d.Owner)
	d.Reason = "no pending requests"
	if p == "classify" && len(q) == 0 && len(s.Pending) != 0 {
		d.Reason = "waiting for classification"
	}
	if d.Owner != "" {
		d.Reason = "owner retains service while running tools or waiting"
	}
	for _, r := range q {
		if p == "run_to_idle" && (!eligible[r.Run] || len(s.Runs[r.Run].Waits) > 0) {
			continue
		}

		d.Admit = append(d.Admit, r.ID)
		d.Reason = "admitted by " + string(p)
		if len(d.Admit) == s.Capacity {
			break
		}
	}
	return d
}

// An empty agent ID denotes the shared anonymous group.
func roundRobin(s Snapshot) Decision {
	groups := make(map[string][]uint64)
	for _, r := range s.Pending {
		groups[r.Agent] = append(groups[r.Agent], r.ID)
	}
	order := slices.Clone(s.rrOrder)
	d := Decision{Reason: "no pending requests"}
	for len(order) > 0 && len(d.Admit) < s.Capacity {
		agent := order[0]
		order = order[1:]
		requests := groups[agent]
		d.Admit = append(d.Admit, requests[0])
		d.Reason = "admitted by rr"
		if len(requests) > 1 {
			groups[agent] = requests[1:]
			order = append(order, agent)
		}
	}
	return d
}

type Scheduler struct {
	herdr                 *herdrRuntime
	mu                    sync.Mutex
	runs                  map[string]*Run
	agents                map[string]int
	queue                 []*pending
	rrOrder               []string
	flight                map[uint64]*pending
	owner, policy, reason string
	limit, queueLimit     int
	next                  uint64
	lease                 time.Duration
	classifier            *Classifier
}

func newScheduler(limit, queue int, lease time.Duration) *Scheduler {
	return &Scheduler{runs: map[string]*Run{}, agents: map[string]int{}, flight: map[uint64]*pending{}, limit: limit, queueLimit: queue, lease: lease, policy: defaultPolicy}
}
func validID(s string) bool {
	return len(s) > 0 && len(s) <= 256 && !strings.ContainsAny(s, " /\t\r\n")
}
func (s *Scheduler) identify(i Identity) (*Run, error) {
	if !validID(i.Agent) || !validID(i.Session) || !validID(i.Run) {
		return nil, errors.New("invalid identity")
	}
	r := s.runs[i.Run]
	if r == nil {
		now := time.Now()
		r = &Run{Identity: i, Waits: map[string]bool{}, State: "active", Seen: now, StartedAt: now}
		s.runs[i.Run] = r
	}
	if r.Identity != i {
		return nil, errors.New("run identity conflict")
	}
	return r, nil
}
func (s *Scheduler) snapshot() Snapshot {
	out := Snapshot{rrOrder: slices.Clone(s.rrOrder), Owner: s.owner, Runs: map[string]Run{}, Capacity: s.limit - len(s.flight), Policy: s.policy, Reason: s.reason, Agents: map[string]int{}, Lease: s.lease.String()}
	for k, v := range s.agents {
		out.Agents[k] = v
	}
	for k, r := range s.runs {
		copyRun := *r
		copyRun.Waits = map[string]bool{}
		for child := range r.Waits {
			copyRun.Waits[child] = true
		}
		copyRun.Effective = s.agents[strings.SplitN(r.Agent, "@", 2)[0]]
		if r.Priority != nil {
			v := *r.Priority
			copyRun.Priority = &v
			copyRun.Effective = v
		}
		out.Runs[k] = copyRun
	}
	copyRequest := func(p *pending) Request { r := p.Request; r.Body = nil; return r }
	for _, p := range s.queue {
		out.Pending = append(out.Pending, copyRequest(p))
	}
	for _, p := range s.flight {
		out.InFlight = append(out.InFlight, copyRequest(p))
	}
	sort.Slice(out.InFlight, func(i, j int) bool { return out.InFlight[i].ID < out.InFlight[j].ID })
	return out
}
func (s *Scheduler) syncRROrder() {
	queued := make(map[string]bool)
	for _, p := range s.queue {
		queued[p.Agent] = true
	}
	s.rrOrder = slices.DeleteFunc(s.rrOrder, func(agent string) bool {
		return !queued[agent]
	})
	for _, agent := range s.rrOrder {
		delete(queued, agent)
	}
	for _, p := range s.queue {
		if queued[p.Agent] {
			s.rrOrder = append(s.rrOrder, p.Agent)
			delete(queued, p.Agent)
		}
	}
}

func acceptsAnonymous(policy string) bool {
	return policy == "rr" || policy == "fifo"
}

func (s *Scheduler) dispatch() {
	for i := len(s.queue) - 1; i >= 0; i-- {
		p := s.queue[i]
		if p.ctx.Err() != nil || !time.Now().Before(p.queuedUntil) {
			s.queue = slices.Delete(s.queue, i, i+1)
			code := 504
			if p.ctx.Err() != nil {
				code = 499
			}
			p.ready <- code
		}
	}
	if s.policy == "classify" {
		s.classify()
	}
	if s.policy == "rr" {
		s.syncRROrder()
	}
	d := policies[s.policy].Decide(s.snapshot())
	if d.Owner == "" || (s.runs[d.Owner] != nil && s.runs[d.Owner].State == "active") {
		s.owner = d.Owner
	}
	s.reason = d.Reason
	for _, id := range d.Admit {
		if len(s.flight) >= s.limit {
			break
		}
		for i, p := range s.queue {
			if p.ID != id || p.ctx.Err() != nil || !time.Now().Before(p.queuedUntil) || (p.Run != "" && s.runs[p.Run].State != "active") {
				continue
			}
			s.queue = slices.Delete(s.queue, i, i+1)
			s.flight[id] = p
			if s.policy == "rr" {
				group := slices.Index(s.rrOrder, p.Agent)
				s.rrOrder = append(slices.Delete(s.rrOrder, group, group+1), p.Agent)
			}
			p.ready <- 200
			break
		}
	}
	if s.policy == "rr" {
		s.syncRROrder()
	}
}
func (s *Scheduler) enqueue(p *pending) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	anonymous := p.Identity == (Identity{})
	if anonymous && !acceptsAnonymous(s.policy) {
		return 409, errors.New("policy requires request identity; switch to rr or fifo")
	}
	if len(s.queue) >= s.queueLimit {
		s.dispatch()
		if len(s.queue) >= s.queueLimit && (s.policy != "run_to_idle" || len(s.flight) >= s.limit) {
			return 429, errors.New("queue full")
		}
	}
	var r *Run
	_, existed := s.runs[p.Run]
	if !anonymous {
		var err error
		r, err = s.identify(p.Identity)
		if err != nil {
			return 409, err
		}
		if r.State != "active" {
			return 409, errors.New("terminal run")
		}
	}
	s.next++
	p.ID = s.next
	s.queue = append(s.queue, p)
	s.dispatch()
	if len(s.queue) > s.queueLimit {
		// An over-limit candidate is accepted only if it can dispatch immediately.
		s.queue[len(s.queue)-1] = nil
		s.queue = s.queue[:len(s.queue)-1]
		if r != nil && !existed {
			delete(s.runs, p.Run)
		}
		return 429, errors.New("queue full")
	}
	if r != nil {
		r.Seen = time.Now()
	}
	return 200, nil
}
func (s *Scheduler) done(p *pending) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p.cancel()
	_, wasFlying := s.flight[p.ID]
	delete(s.flight, p.ID)
	if r := s.runs[p.Run]; wasFlying && r != nil && r.State == "active" {
		r.Seen = time.Now()
	}
	s.dispatch()
}
func (s *Scheduler) finish(r *Run, state string) {
	now := time.Now()
	r.FinishedAt = &now
	r.State = state
	clear(r.Waits)
	for _, other := range s.runs {
		delete(other.Waits, r.Run)
	}
	for i := len(s.queue) - 1; i >= 0; i-- {
		p := s.queue[i]
		if p.Run == r.Run {
			s.queue = slices.Delete(s.queue, i, i+1)
			p.ready <- 409
		}
	}
	if state != "end" {
		for _, p := range s.flight {
			if p.Run == r.Run {
				p.cancel()
			}
		}
	}
}
func (s *Scheduler) reap(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lease <= 0 {
		return
	}
	for _, r := range s.runs {
		if r.State != "active" || now.Sub(r.Seen) < s.lease {
			continue
		}
		busy := false
		for _, p := range s.flight {
			if p.Run == r.Run {
				busy = true
				break
			}
		}
		if !busy {
			s.finish(r, "expired")
		}
	}
	s.dispatch()
}
func (s *Scheduler) event(e Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.HerdrSocket != "" && (s.herdr == nil || s.herdr.socket != e.HerdrSocket) {
		return errors.New("Herdr session mismatch")
	}
	switch e.Action {
	case "policy":
		if policies[e.Target] == nil || (e.Target == "classify" && s.classifier == nil) {
			return errors.New("policy unavailable")
		}
		if s.policy != e.Target {
			if !acceptsAnonymous(e.Target) {
				s.dispatch() // Drop canceled or expired requests before checking the queue.
				for _, p := range s.queue {
					if p.Run == "" {
						return errors.New("anonymous requests still queued; retry after they dispatch")
					}
				}
			}
			s.rrOrder = nil
			s.policy = e.Target
			s.owner = ""
		}
	case "classification-timeout", "classification-concurrency":
		if s.classifier == nil {
			return errors.New("classifier unavailable")
		}
		if e.Action == "classification-timeout" {
			timeout, err := time.ParseDuration(e.Target)
			if err != nil || timeout <= 0 {
				return errors.New("invalid classifier timeout")
			}
			s.classifier.timeout = timeout
		} else {
			limit, err := strconv.Atoi(e.Target)
			if err != nil || limit < 1 || limit > 32 {
				return errors.New("classifier concurrency must be between 1 and 32")
			}
			s.classifier.limit = limit
		}
	case "lease":
		lease, err := time.ParseDuration(e.Target)
		if err != nil || lease < 0 {
			return errors.New("invalid lease")
		}
		s.lease = lease
	case "agent":
		if !validID(e.Agent) || e.Priority == nil {
			return errors.New("agent and priority required")
		}
		s.agents[e.Agent] = *e.Priority
	case "priority", "wait", "unwait":
		r := s.runs[e.Run]
		if r == nil || r.State != "active" {
			return errors.New("active run required")
		}
		switch e.Action {
		case "priority":
			r.Priority = e.Priority
		case "unwait":
			delete(r.Waits, e.Target)
		case "wait":
			child := s.runs[e.Target]
			if child == nil || child.State != "active" {
				return errors.New("active target required")
			}
			visited := map[string]bool{}
			var reaches func(string) bool
			reaches = func(id string) bool {
				if id == r.Run {
					return true
				}
				if visited[id] {
					return false
				}
				visited[id] = true
				for next := range s.runs[id].Waits {
					if reaches(next) {
						return true
					}
				}
				return false
			}
			if reaches(e.Target) {
				return errors.New("wait cycle")
			}
			r.Waits[e.Target] = true
		}
	case "start", "heartbeat", "end", "abort", "fail", "herdr-settled":
		if e.Action == "herdr-settled" {
			if existing := s.runs[e.Run]; e.HerdrSocket == "" || e.Pane == "" ||
				(existing != nil && existing.Pane != "" && existing.Pane != e.Pane) {
				return errors.New("Herdr settle requires matching pane and session")
			}
		}
		r, err := s.identify(e.Identity)
		if err != nil {
			return err
		}
		if r.State != "active" {
			return nil
		}
		r.Seen = time.Now()
		if r.Pane == "" {
			r.Pane = e.Pane
		}
		if e.Action == "start" || e.Action == "heartbeat" {
			if e.HerdrSocket != "" && e.Pane != "" && r.Pane == e.Pane && r.herdrBaseline == nil {
				r.herdrManaged = true
				if e.herdrBaseline != nil {
					s.bindHerdrBaseline(r, e.herdrBaseline)
				}
			}
		}
		switch e.Action {
		case "herdr-settled":
			r.herdrSettled = true
			if !r.herdrManaged || r.herdrBaseline == nil || herdrCompleted(r.herdrBaseline, e.herdrCurrent) || s.hasNewerHerdrRun(r) {
				s.finish(r, "end")
			}
		case "start":
			if r.Task == "" {
				r.Task = e.Task
			}
			if r.Parent == "" {
				r.Parent = e.Parent
			}
		case "end", "abort", "fail":
			s.finish(r, e.Action)
		}
	default:
		return fmt.Errorf("unknown action %q", e.Action)
	}
	s.dispatch()
	return nil
}
