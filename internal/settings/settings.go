package settings

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/pelletier/go-toml/v2"
)

const DefaultPath = "setting.toml"
const DefaultUpstream = "http://127.0.0.1:8000/v1"

type Upstream struct {
	BaseURL string `toml:"base_url"`
	Model   string `toml:"model"`
	APIKey  string `toml:"api_key"`
}

type Settings struct {
	Herdr struct {
		Listen      string `toml:"listen"`
		Concurrency *int   `toml:"concurrency"`
	} `toml:"herdr"`
	Upstream Upstream `toml:"upstream"`
}

func Load(path string, allowMissing bool) (Settings, error) {
	var config Settings
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) && allowMissing {
		return config, nil
	}
	if err != nil {
		return config, err
	}
	if err := toml.Unmarshal(data, &config); err != nil {
		var decode *toml.DecodeError
		if errors.As(err, &decode) {
			line, column := decode.Position()
			return Settings{}, fmt.Errorf("%s:%d:%d: invalid TOML settings", path, line, column)
		}
		return Settings{}, fmt.Errorf("%s: invalid TOML settings", path)
	}
	config.Upstream.BaseURL = strings.TrimSpace(config.Upstream.BaseURL)
	config.Upstream.Model = strings.TrimSpace(config.Upstream.Model)
	return config, nil
}
