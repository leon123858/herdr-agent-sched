package main

import "testing"

func TestPrefixCacheRefreshesRecency(t *testing.T) {
	cache := prefixCache{limit: 2}
	for _, step := range []struct {
		prefix string
		hit    bool
	}{
		{"A", false}, {"B", false}, {"A", true}, {"C", false}, {"A", true}, {"B", false},
	} {
		if got := cache.access(step.prefix); got != step.hit {
			t.Fatalf("access %s: hit = %t, want %t", step.prefix, got, step.hit)
		}
	}
}

func TestSummarizeCanScoreMeanRunIndependentlyOfBatch(t *testing.T) {
	trials := []trial{
		{Scenario: "overlap", Limit: 1, Mode: "fifo", BatchMS: 100, MeanRunMS: 80},
		{Scenario: "overlap", Limit: 1, Mode: "run_to_idle", BatchMS: 120, MeanRunMS: 60,
			Gateway: []span{{Cache: "hit"}, {Cache: "miss"}}},
	}
	mean := report{Score: "mean-run", Trials: trials}
	summarize(&mean)
	if mean.MedianGainFIFO != 25 || !mean.Passed || mean.Summary[1].CacheHits != 1 || mean.Summary[1].CacheMisses != 1 {
		t.Fatalf("incorrect mean score or cache totals: %+v", mean)
	}
	batch := report{Score: "batch", Trials: trials}
	summarize(&batch)
	if batch.MedianGainFIFO != -20 || batch.Passed {
		t.Fatalf("incorrect batch score: %+v", batch)
	}
}
