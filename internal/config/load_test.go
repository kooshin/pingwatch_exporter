package config

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNormalizeTarget(t *testing.T) {
	tests := map[string]string{
		"Router.Example.COM.": "router.example.com",
		"192.0.2.001":         "",
		"2001:db8::1":         "2001:db8::1",
	}
	for input, want := range tests {
		got, _, _, err := normalizeTarget(input)
		if want == "" {
			if err == nil {
				t.Fatalf("normalizeTarget(%q) unexpectedly succeeded as %q", input, got)
			}
			continue
		}
		if err != nil || got != want {
			t.Fatalf("normalizeTarget(%q) = %q, %v; want %q", input, got, err, want)
		}
	}
}

func TestTargetCSVPrecedenceInputs(t *testing.T) {
	data := []byte("enabled,hostname,target,site\ntrue,router-a,192.0.2.1,\nfalse,old,192.0.2.2,legacy\n")
	rows, summary, err := parseTargetCSV(data, GroupConfig{Name: "test"}, 256)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || summary.Enabled != 1 || summary.Disabled != 1 {
		t.Fatalf("unexpected parse result: rows=%d summary=%+v", len(rows), summary)
	}
}

func TestTargetCSVRejectsReservedColumn(t *testing.T) {
	_, _, err := parseTargetCSV([]byte("enabled,hostname,target,group\ntrue,a,192.0.2.1,x\n"), GroupConfig{}, 256)
	if err == nil {
		t.Fatal("accepted reserved group column")
	}
}

func TestTargetStructuredFormats(t *testing.T) {
	tests := map[string]string{
		"targets.yaml": `
- hostname: router-a
  target: 192.0.2.1
  labels:
    site: ""
- enabled: false
  hostname: old
  target: router.example.com
  labels:
    role: legacy
`,
		"targets.yml": `
- hostname: router-a
  target: 192.0.2.1
`,
		"targets.json": `[
  {"hostname":"router-a","target":"192.0.2.1","labels":{"site":""}},
  {"enabled":false,"hostname":"old","target":"router.example.com","labels":{"role":"legacy"}}
]`,
	}
	for path, data := range tests {
		t.Run(path, func(t *testing.T) {
			rows, summary, err := parseTargetFile(path, []byte(data), GroupConfig{Name: "test"}, 256)
			if err != nil {
				t.Fatal(err)
			}
			wantRows := 2
			if path == "targets.yml" {
				wantRows = 1
			}
			if len(rows) != wantRows || summary.Enabled != 1 || summary.Disabled != wantRows-1 {
				t.Fatalf("unexpected parse result: rows=%+v summary=%+v", rows, summary)
			}
			if !rows[0].Enabled {
				t.Fatal("enabled did not default to true")
			}
		})
	}
}

func TestTargetStructuredRejectsInvalidDocuments(t *testing.T) {
	tests := []struct {
		name string
		path string
		data string
		want string
	}{
		{"yaml unknown field", "targets.yaml", "- hostname: a\n  target: 192.0.2.1\n  typo: x\n", "field typo not found"},
		{"yaml duplicate key", "targets.yaml", "- hostname: a\n  hostname: b\n  target: 192.0.2.1\n", "already defined"},
		{"yaml non-string label", "targets.yaml", "- hostname: a\n  target: 192.0.2.1\n  labels:\n    site: 1\n", "must be strings"},
		{"yaml null item", "targets.yaml", "- null\n", "null target"},
		{"json unknown field", "targets.json", `[{"hostname":"a","target":"192.0.2.1","typo":"x"}]`, "unknown field"},
		{"json duplicate key", "targets.json", `[{"hostname":"a","hostname":"b","target":"192.0.2.1"}]`, "duplicate key"},
		{"json non-string label", "targets.json", `[{"hostname":"a","target":"192.0.2.1","labels":{"site":1}}]`, "must be a string"},
		{"json null label", "targets.json", `[{"hostname":"a","target":"192.0.2.1","labels":{"site":null}}]`, "must be a string"},
		{"json null enabled", "targets.json", `[{"enabled":null,"hostname":"a","target":"192.0.2.1"}]`, "must be a boolean"},
		{"json null item", "targets.json", `[null]`, "null target"},
		{"json trailing value", "targets.json", `[] []`, "trailing value"},
		{"reserved label", "targets.yaml", "- hostname: a\n  target: 192.0.2.1\n  labels:\n    group: x\n", "reserved"},
		{"duplicate target", "targets.json", `[{"hostname":"a","target":"Router.Example."},{"hostname":"b","target":"router.example"}]`, "duplicate target"},
		{"unsupported extension", "targets.txt", "anything", "unsupported target file extension"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := parseTargetFile(test.path, []byte(test.data), GroupConfig{}, 256)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want substring %q", err, test.want)
			}
		})
	}
}

func TestTargetStructuredEmptyArray(t *testing.T) {
	for _, test := range []struct {
		path string
		data string
	}{{"targets.yaml", "[]\n"}, {"targets.json", "[]"}} {
		rows, summary, err := parseTargetFile(test.path, []byte(test.data), GroupConfig{}, 256)
		if err != nil || len(rows) != 0 || summary.Rows != 0 {
			t.Fatalf("%s: rows=%v summary=%+v err=%v", test.path, rows, summary, err)
		}
	}
}

func TestLoadStructuredTargetFiles(t *testing.T) {
	tests := map[string]string{
		"targets.YAML": "- hostname: router-a\n  target: 192.0.2.1\n",
		"targets.json": `[{"hostname":"router-a","target":"192.0.2.1"}]`,
	}
	for filename, targetData := range tests {
		t.Run(filename, func(t *testing.T) {
			dir := t.TempDir()
			targetPath := filepath.Join(dir, filename)
			if err := os.WriteFile(targetPath, []byte(targetData), 0o600); err != nil {
				t.Fatal(err)
			}
			configData := fmt.Sprintf("version: 1\ngroups:\n  - name: routers\n    targets_file: %s\n", filename)
			configPath := filepath.Join(dir, "pingwatch.yaml")
			if err := os.WriteFile(configPath, []byte(configData), 0o600); err != nil {
				t.Fatal(err)
			}
			runtimeConfig, err := Load(context.Background(), configPath, Options{})
			if err != nil {
				t.Fatal(err)
			}
			if len(runtimeConfig.Endpoints) != 1 || runtimeConfig.Rows.Enabled != 1 ||
				len(runtimeConfig.Files) != 1 || runtimeConfig.Files[0].Path != targetPath {
				t.Fatalf("unexpected runtime config: %+v", runtimeConfig)
			}
		})
	}
}
