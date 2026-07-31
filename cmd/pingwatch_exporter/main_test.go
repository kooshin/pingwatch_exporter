package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"pingwatch_exporter/internal/config"
	"pingwatch_exporter/internal/model"
)

func TestRunVersion(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--version"}, &stdout, &stderr); code != 0 {
		t.Fatalf("run returned %d, stderr=%q", code, stderr.String())
	}
	if got := stdout.String(); !strings.Contains(got, "pingwatch_exporter") {
		t.Fatalf("version output %q does not contain binary name", got)
	}
}

func TestRunConfigOptionsRequireCheck(t *testing.T) {
	for _, option := range []string{"--config.resolve", "--config.check-sockets"} {
		t.Run(option, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run([]string{option}, &stdout, &stderr); code != 1 {
				t.Fatalf("run returned %d, want 1", code)
			}
			if !strings.Contains(stderr.String(), "require --config.check") {
				t.Fatalf("stderr %q does not explain required option", stderr.String())
			}
		})
	}
}

func TestRunRejectsInvalidLogOptions(t *testing.T) {
	for _, args := range [][]string{{"--log.level=verbose"}, {"--log.format=yaml"}} {
		t.Run(args[0], func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(args, &stdout, &stderr); code != 1 {
				t.Fatalf("run returned %d, want 1", code)
			}
		})
	}
}

func TestRunConfigCheckSuccess(t *testing.T) {
	configPath := writeTestConfig(t)
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--config.file=" + configPath, "--config.check"}, &stdout, &stderr); code != 0 {
		t.Fatalf("run returned %d, stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "configuration valid") {
		t.Fatalf("stderr %q does not contain validation summary", stderr.String())
	}
}

func TestRunConfigCheckJSON(t *testing.T) {
	configPath := writeTestConfig(t)
	var stdout, stderr bytes.Buffer
	args := []string{"--config.file=" + configPath, "--config.check", "--config.output=json"}
	if code := run(args, &stdout, &stderr); code != 0 {
		t.Fatalf("run returned %d, stderr=%q", code, stderr.String())
	}
	var diagnostic map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &diagnostic); err != nil {
		t.Fatalf("invalid JSON diagnostic: %v\n%s", err, stdout.String())
	}
	if diagnostic["valid"] != true || diagnostic["fingerprint"] == "" {
		t.Fatalf("unexpected diagnostic: %#v", diagnostic)
	}
	if got := int(diagnostic["enabled_targets"].(float64)); got != 1 {
		t.Fatalf("enabled_targets = %d, want 1", got)
	}
}

func TestRunResolveFailureReturnsTwo(t *testing.T) {
	original := loadConfig
	t.Cleanup(func() { loadConfig = original })
	loadConfig = func(context.Context, string, config.Options) (*config.Runtime, error) {
		return &config.Runtime{Unresolved: map[string]int{"routers": 1}}, nil
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--config.check", "--config.resolve"}, &stdout, &stderr); code != 2 {
		t.Fatalf("run returned %d, want 2", code)
	}
}

func TestRunSocketFailureReturnsTwo(t *testing.T) {
	configPath := writeTestConfig(t)
	original := checkSockets
	t.Cleanup(func() { checkSockets = original })
	checkSockets = func(config.Config, []model.Endpoint) error {
		return errors.New("socket unavailable")
	}
	var stdout, stderr bytes.Buffer
	args := []string{"--config.file=" + configPath, "--config.check", "--config.check-sockets"}
	if code := run(args, &stdout, &stderr); code != 2 {
		t.Fatalf("run returned %d, want 2; stderr=%q", code, stderr.String())
	}
}

func TestRunEnvironmentValidationFailureReturnsTwo(t *testing.T) {
	original := loadConfig
	t.Cleanup(func() { loadConfig = original })
	loadConfig = func(_ context.Context, _ string, options config.Options) (*config.Runtime, error) {
		if options.CheckEnvironment {
			return nil, errors.New("source address unavailable")
		}
		return &config.Runtime{Unresolved: map[string]int{}}, nil
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--config.check", "--config.check-sockets"}, &stdout, &stderr); code != 2 {
		t.Fatalf("run returned %d, want 2; stderr=%q", code, stderr.String())
	}
}

func writeTestConfig(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	csvPath := filepath.Join(dir, "targets.csv")
	if err := os.WriteFile(csvPath, []byte("enabled,hostname,target\ntrue,router,192.0.2.1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "config.yml")
	content := "version: 1\ngroups:\n  - name: routers\n    targets_file: targets.csv\n"
	if err := os.WriteFile(configPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return configPath
}
