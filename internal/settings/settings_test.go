package settings

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), DefaultPath)
	if cfg, err := Load(path, true); err != nil || cfg != (Settings{}) {
		t.Fatalf("missing default: %+v, %v", cfg, err)
	}
	if _, err := Load(path, false); err == nil {
		t.Fatal("explicit missing file accepted")
	}

	write := func(content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for input, want := range map[string]string{
		"":                           "",
		" ":                          "",
		" http://localhost:9000/v1 ": "http://localhost:9000/v1",
	} {
		write("[upstream]\nbase_url = " + strconv.Quote(input))
		cfg, err := Load(path, false)
		if err != nil || cfg.Upstream.BaseURL != want {
			t.Fatalf("unexpected configuration: %+v, %v", cfg, err)
		}
	}

	write("[upstream]\nbase_url = secret-on-invalid-line\n")
	if _, err := Load(path, false); err == nil || strings.Contains(err.Error(), "secret-on-invalid-line") {
		t.Fatalf("expected a redacted parse error, got %v", err)
	}
}
