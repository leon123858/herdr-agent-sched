package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"agentsched/internal/settings"
)

var modes = []string{"fifo", "run_to_idle", "direct"}

type job struct {
	id                   string
	offset, rounds, tool int
}
type scenario struct {
	name       string
	jobs       []job
	dependency bool
}

var matrix = []scenario{
	{"overlap", []job{{"A", 0, 3, 20}, {"B", 3, 2, 8}, {"D", 8, 2, 8}}, false},
	{"dependency", []job{{"A", 0, 2, 0}, {"B", 3, 2, 8}, {"D", 6, 1, 0}, {"C", 0, 1, 0}}, true},
	{"long_tool", []job{{"A", 0, 2, 100}, {"B", 3, 1, 0}, {"D", 18, 1, 0}, {"E", 35, 1, 0}}, false},
}

type span struct {
	Request                             string
	Cache                               string `json:",omitempty"`
	ArrivalMS, ServiceStartMS, FinishMS float64
}
type runResult struct {
	Run                              string
	SubmitMS, FirstTokenMS, FinishMS float64
	Error                            string `json:",omitempty"`
}
type trial struct {
	Scenario, Mode             string
	Limit, Pair                int
	BatchMS, IdleMS, MeanRunMS float64
	Runs                       []runResult
	Gateway                    []span
	Errors                     []string `json:",omitempty"`
}
type report struct {
	Platform, Backend, Model, ThermalState string
	Hardware, OllamaVersion, Score         string
	CacheEntries                           int
	CacheMissPenaltyMS                     float64
	Trials                                 []trial
	Summary                                []summary
	MedianGainFIFO, MedianGainDirect       float64
	Passed                                 bool
}
type summary struct {
	Scenario, Mode                                                           string
	Limit, Failed                                                            int
	MedianBatchMS, P95FirstTokenMS, MaxFirstTokenMS, MedianIdleMS, MeanRunMS float64
	CacheHits, CacheMisses                                                   int
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func startScheduler(ctx context.Context, binary, upstream, policy string, limit int) (string, func(), error) {
	cmd := exec.CommandContext(ctx, binary, "serve", "--config=", "--listen", "127.0.0.1:0", "--upstream", upstream, "--policy", policy, "--concurrency", fmt.Sprint(limit), "--lease", "0")
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return "", nil, err
	}
	if err := cmd.Start(); err != nil {
		return "", nil, err
	}
	stop := func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }
	ready := make(chan string, 1)
	go func() {
		scan := bufio.NewScanner(stderr)
		for scan.Scan() {
			if _, addr, ok := strings.Cut(scan.Text(), "agentsched listening on "); ok {
				ready <- addr
			} else {
				fmt.Fprintln(os.Stderr, scan.Text())
			}
		}
		close(ready)
	}()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case addr := <-ready:
		if addr != "" {
			return "http://" + addr, stop, nil
		}
	case <-ctx.Done():
	case <-timer.C:
	}
	stop()
	return "", nil, errors.New("scheduler did not start")
}

func post(ctx context.Context, endpoint string, body any, headers map[string]string) (*http.Response, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return http.DefaultClient.Do(req)
}
func check(res *http.Response) error {
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("HTTP %d", res.StatusCode)
}
func event(ctx context.Context, base, action, id, target string) error {
	res, err := post(ctx, base+"/admin/events", map[string]string{"action": action, "agent": "agent-" + id, "session": "session-" + id, "run": id, "target": target}, nil)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	_, err = io.Copy(io.Discard, res.Body)
	if err != nil {
		return err
	}
	return check(res)
}
func stream(ctx context.Context, base, model, id string, round int, first func(time.Time)) error {
	reqID := fmt.Sprintf("%s%d", id, round)
	body := map[string]any{"model": model, "stream": true, "temperature": 0, "max_tokens": 48, "messages": []map[string]string{{"role": "user", "content": "Reply with one short sentence describing a Go channel. Case " + reqID}}}
	headers := map[string]string{"X-Agent-ID": "agent-" + id, "X-Session-ID": "session-" + id, "X-Run-ID": id, "X-Bench-Request": reqID}
	res, err := post(ctx, base+"/v1/chat/completions", body, headers)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if err := check(res); err != nil {
		return err
	}
	scan := bufio.NewScanner(res.Body)
	scan.Buffer(make([]byte, 4096), 1<<20)
	visible := false
	for scan.Scan() {
		line, ok := strings.CutPrefix(scan.Text(), "data:")
		if !ok {
			continue
		}
		line = strings.TrimSpace(line)
		if line == "[DONE]" {
			if !visible {
				return errors.New("stream produced no visible text")
			}
			return nil
		}
		var chunk struct {
			Choices []struct{ Delta struct{ Content string } }
		}
		if err := json.Unmarshal([]byte(line), &chunk); err != nil {
			return fmt.Errorf("invalid SSE JSON: %w", err)
		}
		for _, c := range chunk.Choices {
			if c.Delta.Content != "" && !visible {
				visible = true
				first(time.Now())
			}
		}
	}
	if err := scan.Err(); err != nil {
		return err
	}
	return errors.New("stream ended without [DONE]")
}

// prefixCache models shared, equally sized prompt prefixes. Entries are ordered
// from least to most recently used. The caller serializes access.
type prefixCache struct {
	limit   int
	entries []string
}

func (c *prefixCache) access(prefix string) bool {
	for i, entry := range c.entries {
		if entry == prefix {
			copy(c.entries[i:], c.entries[i+1:])
			c.entries[len(c.entries)-1] = prefix
			return true
		}
	}
	if len(c.entries) == c.limit {
		copy(c.entries, c.entries[1:])
		c.entries = c.entries[:len(c.entries)-1]
	}
	c.entries = append(c.entries, prefix)
	return false
}

func measure(ctx context.Context, binary string, sc scenario, mode string, limit, pair int, backend *url.URL, model string, cacheEntries int, missPenalty time.Duration) (trial, error) {
	result := trial{Scenario: sc.name, Mode: mode, Limit: limit, Pair: pair, Runs: make([]runResult, len(sc.jobs))}
	slots := make(chan struct{}, limit)
	cache := prefixCache{limit: cacheEntries}
	var origin time.Time
	firstArrival := make(chan struct{})
	var mu sync.Mutex
	var proxy *httputil.ReverseProxy
	if backend != nil {
		proxy = httputil.NewSingleHostReverseProxy(backend)
		proxy.FlushInterval = -1
	}
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		index := len(result.Gateway)
		result.Gateway = append(result.Gateway, span{Request: r.Header.Get("X-Bench-Request"), ArrivalMS: ms(time.Since(origin))})
		if result.Gateway[index].Request == "A1" && index == 0 {
			close(firstArrival)
		}
		mu.Unlock()
		select {
		case slots <- struct{}{}:
		case <-r.Context().Done():
			return
		}
		mu.Lock()
		result.Gateway[index].ServiceStartMS = ms(time.Since(origin))
		prefill := 4 * time.Millisecond
		if cacheEntries > 0 {
			request := result.Gateway[index].Request
			prefix := strings.TrimRight(request, "0123456789")
			if cache.access(prefix) {
				result.Gateway[index].Cache = "hit"
			} else {
				result.Gateway[index].Cache = "miss"
				prefill += missPenalty
			}
		}
		mu.Unlock()
		defer func() {
			mu.Lock()
			result.Gateway[index].FinishMS = ms(time.Since(origin))
			mu.Unlock()
			<-slots
		}()
		if proxy != nil {
			r.URL.Path = strings.TrimPrefix(r.URL.Path, "/v1")
			for _, h := range []string{"X-Agent-ID", "X-Session-ID", "X-Run-ID", "X-Bench-Request"} {
				r.Header.Del(h)
			}
			proxy.ServeHTTP(w, r)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		if pause(r.Context(), prefill) != nil {
			return
		}
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"mock\"}}]}\n\n")
		w.(http.Flusher).Flush()
		if pause(r.Context(), 8*time.Millisecond) != nil {
			return
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer gateway.Close()
	base := gateway.URL
	if mode != "direct" {
		var stop func()
		var err error
		base, stop, err = startScheduler(ctx, binary, gateway.URL+"/v1", mode, limit)
		if err != nil {
			return result, err
		}
		defer stop()
		for _, j := range sc.jobs {
			if err := event(ctx, base, "start", j.id, ""); err != nil {
				return result, err
			}
		}
	}
	tick := func(offset int) error {
		return pause(ctx, time.Until(origin.Add(time.Duration(offset)*time.Millisecond)))
	}
	startChild, childDone := make(chan struct{}), make(chan struct{})
	var childErr error
	execute := func(j job) (rr runResult) {
		rr.Run = j.id
		err := func() error {
			if sc.dependency && j.id == "C" {
				select {
				case <-startChild:
				case <-ctx.Done():
					return ctx.Err()
				}
			} else {
				if j.id != "A" {
					select {
					case <-firstArrival:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if err := tick(j.offset); err != nil {
					return err
				}
			}
			rr.SubmitMS = ms(time.Since(origin))
			visible := false
			for turn := 1; turn <= j.rounds; turn++ {
				if err := stream(ctx, base, model, j.id, turn, func(t time.Time) {
					if !visible {
						visible = true
						rr.FirstTokenMS = ms(t.Sub(origin)) - rr.SubmitMS
					}
				}); err != nil {
					return fmt.Errorf("round %d: %w", turn, err)
				}
				if turn == j.rounds {
					break
				}
				if sc.dependency && j.id == "A" {
					if mode != "direct" {
						if err := event(ctx, base, "wait", "A", "C"); err != nil {
							return err
						}
					}
					close(startChild)
					select {
					case <-childDone:
						if childErr != nil {
							return childErr
						}
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if err := pause(ctx, time.Duration(j.tool)*time.Millisecond); err != nil {
					return err
				}
			}
			if mode != "direct" {
				if err := event(ctx, base, "end", j.id, ""); err != nil {
					return err
				}
			}
			rr.FinishMS = ms(time.Since(origin))
			return nil
		}()
		if err != nil {
			rr.Error = err.Error()
			if mode != "direct" && ctx.Err() == nil {
				_ = event(ctx, base, "abort", j.id, "")
			}
		}
		if sc.dependency && j.id == "C" {
			childErr = err
			close(childDone)
		}
		return rr
	}
	var wg sync.WaitGroup
	origin = time.Now()
	for i, j := range sc.jobs {
		wg.Add(1)
		go func() { defer wg.Done(); result.Runs[i] = execute(j) }()
	}
	wg.Wait()
	// Closing the gateway also waits for the handler's final timestamp.
	gateway.Close()
	expected := map[string]bool{}
	for i, r := range result.Runs {
		if r.Error != "" {
			result.Errors = append(result.Errors, r.Run+": "+r.Error)
		}
		for turn := 1; turn <= sc.jobs[i].rounds; turn++ {
			expected[fmt.Sprintf("%s%d", r.Run, turn)] = true
		}
		result.BatchMS = max(result.BatchMS, r.FinishMS)
		if r.Error == "" {
			result.MeanRunMS += (r.FinishMS - r.SubmitMS) / float64(len(result.Runs))
		}
	}
	for _, s := range result.Gateway {
		if !expected[s.Request] {
			result.Errors = append(result.Errors, "unexpected or duplicate request "+s.Request)
		}
		delete(expected, s.Request)
	}
	for id := range expected {
		result.Errors = append(result.Errors, "missing request "+id)
	}
	sort.Strings(result.Errors)
	result.IdleMS = idle(result.BatchMS, result.Gateway)
	return result, nil
}

func idle(batch float64, spans []span) float64 {
	var cursor, total float64
	spans = append([]span(nil), spans...)
	sort.Slice(spans, func(i, j int) bool { return spans[i].ServiceStartMS < spans[j].ServiceStartMS })
	for _, s := range spans {
		if s.FinishMS <= s.ServiceStartMS {
			continue
		}
		total += max(0, s.ServiceStartMS-cursor)
		cursor = max(cursor, s.FinishMS)
	}
	return total + max(0, batch-cursor)
}
func percentile(values []float64, numerator, denominator int) float64 {
	if len(values) == 0 {
		return 0
	}
	sort.Float64s(values)
	return values[(len(values)*numerator+denominator-1)/denominator-1]
}

func summarize(r *report) {
	r.Passed = true
	score := func(t trial) float64 {
		if r.Score == "mean-run" {
			return t.MeanRunMS
		}
		return t.BatchMS
	}
	var gainsFIFO, gainsDirect []float64
	for _, sc := range matrix {
		for _, limit := range []int{1, 2} {
			group := map[string]map[int]trial{}
			p95 := map[string]float64{}
			for _, mode := range modes {
				group[mode] = map[int]trial{}
				row := summary{Scenario: sc.name, Mode: mode, Limit: limit}
				var batches, waits, idles []float64
				for _, t := range r.Trials {
					if t.Scenario != sc.name || t.Limit != limit || t.Mode != mode {
						continue
					}
					if len(t.Errors) > 0 {
						row.Failed++
						r.Passed = false
						continue
					}
					group[mode][t.Pair] = t
					batches = append(batches, t.BatchMS)
					row.MeanRunMS += t.MeanRunMS
					for _, span := range t.Gateway {
						switch span.Cache {
						case "hit":
							row.CacheHits++
						case "miss":
							row.CacheMisses++
						}
					}
					idles = append(idles, t.IdleMS)
					for _, run := range t.Runs {
						waits = append(waits, run.FirstTokenMS)
					}
				}
				if len(batches) > 0 {
					row.MeanRunMS /= float64(len(batches))
				}
				row.MedianBatchMS = percentile(batches, 1, 2)
				row.MedianIdleMS = percentile(idles, 1, 2)
				row.P95FirstTokenMS = percentile(waits, 95, 100)
				row.MaxFirstTokenMS = percentile(waits, 1, 1)
				p95[mode] = row.P95FirstTokenMS
				r.Summary = append(r.Summary, row)
			}
			if p95["run_to_idle"] > p95["fifo"]+max(250, p95["fifo"]*.25) {
				r.Passed = false
			}
			for pair, current := range group["run_to_idle"] {
				if base, ok := group["fifo"][pair]; ok {
					gainsFIFO = append(gainsFIFO, 100*(score(base)-score(current))/score(base))
				}
				if base, ok := group["direct"][pair]; ok {
					gainsDirect = append(gainsDirect, 100*(score(base)-score(current))/score(base))
				}
			}
		}
	}
	r.MedianGainFIFO = percentile(gainsFIFO, 1, 2)
	r.MedianGainDirect = percentile(gainsDirect, 1, 2)
	r.Passed = r.Passed && r.MedianGainFIFO >= 10
}

func run() error {
	score := flag.String("score", "batch", "primary metric: batch or mean-run")
	cacheEntries := flag.Int("cache-entries", 0, "mock shared LRU prefix slots (0 disables)")
	missPenalty := flag.Duration("cache-miss-penalty", 30*time.Millisecond, "extra mock prefill on a cache miss")
	requireClean := flag.Bool("require-clean", false, "exit nonzero for transport or workload failures")
	pairs := flag.Int("pairs", 30, "paired trials per workload and limit")
	output := flag.String("out", "uxbench.json", "report path")
	binary := flag.String("binary", "", "prebuilt agentsched binary (default: build current module)")
	configPath := flag.String("config", "", "optional TOML settings for a real Gateway")
	upstream := flag.String("upstream", "", "optional Ollama OpenAI base URL ending in /v1")
	model := flag.String("model", "mock", "Chat Completions model")
	thermal := flag.String("thermal", "warm", "warm or cold (unload Ollama model before each trial)")
	hardware := flag.String("hardware", "", "description of CPU, GPU and RAM")
	ollamaVersion := flag.String("ollama-version", "", "Ollama version")
	timeout := flag.Duration("timeout", 2*time.Minute, "timeout per trial")
	flag.Parse()
	if (*score != "batch" && *score != "mean-run") || *cacheEntries < 0 || *missPenalty < 0 {
		return errors.New("invalid score or mock cache parameters")
	}
	if *pairs < 1 || *timeout <= 0 || (*thermal != "warm" && *thermal != "cold") {
		return errors.New("invalid pairs, timeout or thermal state")
	}
	var config settings.Settings
	if *configPath != "" {
		var err error
		config, err = settings.Load(*configPath, false)
		if err != nil {
			return err
		}
	}
	if strings.TrimSpace(*upstream) == "" {
		*upstream = config.Upstream.BaseURL
	}
	var backend *url.URL
	if *upstream != "" {
		var err error
		backend, err = url.Parse(strings.TrimRight(strings.TrimSpace(*upstream), "/"))
		if err != nil || (backend.Scheme != "http" && backend.Scheme != "https") || backend.Host == "" || backend.Path != "/v1" || backend.User != nil || backend.RawQuery != "" || *model == "mock" {
			return errors.New("provide an HTTP(S) upstream ending in /v1 and an explicit model")
		}
	}
	if backend != nil && *cacheEntries > 0 {
		return errors.New("cache simulation is only available with the mock Gateway")
	}
	if *thermal == "cold" && (backend == nil || (backend.Hostname() != "127.0.0.1" && backend.Hostname() != "localhost" && backend.Hostname() != "::1")) {
		return errors.New("cold trials require a dedicated loopback Ollama instance")
	}
	if *binary == "" {
		temp, err := os.MkdirTemp("", "agentsched ux 測試 ")
		if err != nil {
			return err
		}
		defer os.RemoveAll(temp)
		*binary = filepath.Join(temp, "agentsched.exe")
		cmd := exec.Command("go", "build", "-o", *binary, ".")
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err != nil {
			return err
		}
	}
	r := report{Score: *score, CacheEntries: *cacheEntries, Platform: runtime.GOOS + "/" + runtime.GOARCH, Backend: "mock", Model: *model, ThermalState: *thermal, Hardware: *hardware, OllamaVersion: *ollamaVersion}
	if backend != nil {
		r.Backend = "ollama"
	}
	if *cacheEntries > 0 {
		r.CacheMissPenaltyMS = ms(*missPenalty)
	}
	for _, sc := range matrix {
		for _, limit := range []int{1, 2} {
			for pair := -1; pair < *pairs; pair++ {
				if pair < 0 && *thermal == "cold" {
					continue
				}
				for i := range modes {
					mode := modes[(i+pair+1)%len(modes)]
					ctx, cancel := context.WithTimeout(context.Background(), *timeout)
					if *thermal == "cold" {
						endpoint := *backend
						endpoint.Path = "/api/generate"
						res, err := post(ctx, endpoint.String(), map[string]any{"model": *model, "keep_alive": 0, "stream": false}, nil)
						if err == nil {
							_, err = io.Copy(io.Discard, res.Body)
							res.Body.Close()
							if err == nil {
								err = check(res)
							}
						}
						if err != nil {
							cancel()
							return fmt.Errorf("unload model: %w", err)
						}
					}
					t, err := measure(ctx, *binary, sc, mode, limit, pair, backend, *model, *cacheEntries, *missPenalty)
					cancel()
					if err != nil {
						return err
					}
					if pair >= 0 {
						r.Trials = append(r.Trials, t)
					}
					if pair < 0 && len(t.Errors) > 0 {
						return fmt.Errorf("warmup %s/%s: %v", sc.name, mode, t.Errors)
					}
				}
			}
			fmt.Fprintf(os.Stderr, "completed %s, concurrency %d\n", sc.name, limit)
		}
	}
	summarize(&r)
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(*output, append(data, '\n'), 0644); err != nil {
		return err
	}
	fmt.Println("scenario     limit mode         batch p50  mean Run  first p95  cache hit  failed")
	for _, s := range r.Summary {
		hitRate := "-"
		if total := s.CacheHits + s.CacheMisses; total > 0 {
			hitRate = fmt.Sprintf("%.1f%%", 100*float64(s.CacheHits)/float64(total))
		}
		fmt.Printf("%-12s %5d %-12s %8.1fms %8.1fms %8.1fms %10s %6d\n", s.Scenario, s.Limit, s.Mode, s.MedianBatchMS, s.MeanRunMS, s.P95FirstTokenMS, hitRate, s.Failed)
	}
	fmt.Printf("%s score, paired median gain: FIFO %+.1f%%, direct %+.1f%%. UX criteria passed: %t.\n", r.Score, r.MedianGainFIFO, r.MedianGainDirect, r.Passed)
	if *requireClean {
		for _, t := range r.Trials {
			if len(t.Errors) > 0 {
				return errors.New("one or more trials failed; see report")
			}
		}
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
