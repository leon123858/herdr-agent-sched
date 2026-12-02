package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"agentsched/internal/settings"
)

type herdrNotice struct {
	Name   string `json:"name"`
	Socket string `json:"socket"`
	Pane   string `json:"pane_id"`
	Status string `json:"agent_status"`
}

type herdrAgent struct {
	Pane     string  `json:"pane_id"`
	Status   string  `json:"agent_status"`
	Sequence *uint64 `json:"state_change_seq"`
}

type herdrRuntime struct {
	socket string
	lookup func(context.Context, string) (*herdrAgent, error)
}

func (n herdrNotice) valid() bool {
	switch n.Name {
	case "pane.agent_status_changed", "pane.closed", "pane.exited":
		return n.Socket != "" && n.Pane != ""
	}
	return false
}

func localHerdr() (*herdrRuntime, error) {
	socket, binary := os.Getenv("HERDR_SOCKET_PATH"), os.Getenv("HERDR_BIN_PATH")
	if socket == "" || binary == "" {
		return nil, errors.New("Herdr plugin context required")
	}
	return &herdrRuntime{socket: socket, lookup: func(ctx context.Context, pane string) (*herdrAgent, error) {
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, binary, "agent", "list").Output()
		if err != nil {
			return nil, err
		}
		var reply struct {
			Result struct {
				Type   string       `json:"type"`
				Agents []herdrAgent `json:"agents"`
			} `json:"result"`
		}
		if json.Unmarshal(out, &reply) != nil || reply.Result.Type != "agent_list" {
			return nil, errors.New("invalid Herdr agent list")
		}
		for _, agent := range reply.Result.Agents {
			if agent.Pane == pane {
				return &agent, nil
			}
		}
		return nil, nil
	}}, nil
}

func (s *Scheduler) applyHerdr(ctx context.Context, n herdrNotice) (bool, error) {
	if s.herdr == nil || n.Socket != s.herdr.socket {
		return false, errors.New("Herdr session mismatch")
	}
	s.mu.Lock()
	var match *Run
	for _, r := range s.runs {
		if r.State != "active" || r.Pane != n.Pane || !r.herdrManaged {
			continue
		}
		if match != nil {
			s.mu.Unlock()
			return false, nil
		}
		match = r
	}
	if match == nil {
		s.mu.Unlock()
		return false, nil
	}
	identity, baseline := match.Identity, match.herdrBaseline
	s.mu.Unlock()

	action := ""
	switch n.Name {
	case "pane.closed", "pane.exited":
		action = "abort"
	case "pane.agent_status_changed":
		switch {
		case n.Status == "working" && baseline == nil:
			action = "bind"
		case n.Status == "idle" || n.Status == "done":
			action = "end"
		default:
			return false, nil
		}
	}
	if action == "" {
		return false, nil
	}
	current, err := s.herdr.lookup(ctx, n.Pane)
	if err != nil {
		return false, err
	}
	if action == "abort" && current != nil {
		return false, nil
	}
	if action == "end" && !herdrCompleted(baseline, current) {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.runs[identity.Run]
	if r != match || r.State != "active" {
		return false, nil
	}
	if action == "bind" {
		if r.herdrBaseline == nil && current != nil && current.Status == "working" && current.Sequence != nil {
			s.bindHerdrBaseline(r, current.Sequence)
			s.dispatch()
			return true, nil
		}
		return false, nil
	}
	s.finish(r, action)
	s.dispatch()
	return true, nil
}

func herdrCallback() error {
	var payload struct {
		Data herdrNotice `json:"data"`
	}
	if err := json.Unmarshal([]byte(os.Getenv("HERDR_PLUGIN_EVENT_JSON")), &payload); err != nil {
		return fmt.Errorf("decode Herdr callback: %w", err)
	}
	n := payload.Data
	n.Name, n.Socket = os.Getenv("HERDR_PLUGIN_EVENT"), os.Getenv("HERDR_SOCKET_PATH")
	if !n.valid() {
		return errors.New("invalid Herdr callback")
	}
	body, err := json.Marshal(n)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	config, err := settings.Load(pluginConfigPath(), true)
	if err != nil {
		return err
	}
	listen := config.Herdr.Listen
	if listen == "" {
		listen = "127.0.0.1:8787"
	}
	address := "http://" + listen
	req, err := http.NewRequestWithContext(ctx, "POST", address+"/admin/herdr", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := noRedirect.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("scheduler callback: %s", res.Status)
	}
	var result struct {
		Applied bool `json:"applied"`
	}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
		return err
	}
	if !result.Applied {
		fmt.Fprintln(os.Stderr, "Herdr callback did not change a Run:", n.Name, n.Pane)
	}
	return nil
}

func pluginConfigPath() string {
	return filepath.Join(os.Getenv("HERDR_PLUGIN_CONFIG_DIR"), "setting.toml")
}

func (s *Scheduler) needsHerdrRegistration(id Identity) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.runs[id.Run]
	return r == nil || (r.Identity == id && r.State == "active" && r.herdrBaseline == nil)
}

func herdrCompleted(baseline *uint64, current *herdrAgent) bool {
	return baseline != nil && current != nil && current.Sequence != nil &&
		*current.Sequence > *baseline && (current.Status == "idle" || current.Status == "done")
}

// The adapter uses the same agent and native session for successive executions.
func sameHerdrExecutionStream(a, b *Run) bool {
	return a.Run != b.Run && a.Pane == b.Pane && a.Agent == b.Agent && a.Session == b.Session
}

func (s *Scheduler) hasNewerHerdrRun(r *Run) bool {
	for _, next := range s.runs {
		if sameHerdrExecutionStream(r, next) && next.herdrBaseline != nil &&
			*next.herdrBaseline > *r.herdrBaseline {
			return true
		}
	}
	return false
}

func (s *Scheduler) bindHerdrBaseline(r *Run, seq *uint64) {
	r.herdrBaseline = seq
	for _, previous := range s.runs {
		if previous.herdrSettled && previous.State == "active" &&
			sameHerdrExecutionStream(previous, r) && previous.herdrBaseline != nil &&
			*previous.herdrBaseline < *seq {
			s.finish(previous, "end")
		}
	}
}
