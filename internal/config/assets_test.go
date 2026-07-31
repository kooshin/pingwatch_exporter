package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestRepositoryMonitoringAndAutomationAssetsParse(t *testing.T) {
	root := filepath.Join("..", "..")
	yamlPatterns := []string{
		filepath.Join(root, "examples", "prometheus", "*.yml"),
		filepath.Join(root, ".github", "workflows", "*.yml"),
		filepath.Join(root, ".goreleaser.yaml"),
	}
	for _, pattern := range yamlPatterns {
		files, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range files {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var document any
			if err := yaml.Unmarshal(data, &document); err != nil {
				t.Errorf("%s: invalid YAML: %v", path, err)
			}
		}
	}

	dashboards, err := filepath.Glob(filepath.Join(root, "examples", "grafana", "dashboards", "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range dashboards {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var document any
		if err := json.Unmarshal(data, &document); err != nil {
			t.Errorf("%s: invalid JSON: %v", path, err)
		}
	}
	if len(dashboards) != 4 {
		t.Fatalf("found %d Grafana dashboards, want 4", len(dashboards))
	}
	readme, err := os.ReadFile(filepath.Join(root, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{
		"4 つの",
		"PingWatch 全体監視",
		"PingWatch エンドポイント詳細",
		"PingWatch 条件別比較",
		"PingWatch インシデント分析",
	} {
		if !strings.Contains(string(readme), text) {
			t.Errorf("README does not mention %q", text)
		}
	}
}
