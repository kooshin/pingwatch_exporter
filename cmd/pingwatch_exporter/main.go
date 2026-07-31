package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"

	"pingwatch_exporter/internal/app"
	"pingwatch_exporter/internal/config"
	"pingwatch_exporter/internal/probe"
)

var (
	version      = "dev"
	revision     = "unknown"
	loadConfig   = config.Load
	checkSockets = probe.CheckSockets
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("pingwatch_exporter", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var (
		configFile   = flags.String("config.file", "/etc/pingwatch_exporter/config.yml", "Path to the YAML configuration")
		configCheck  = flags.Bool("config.check", false, "Validate configuration and exit")
		resolve      = flags.Bool("config.resolve", false, "Resolve enabled FQDNs during config check")
		checkSocket  = flags.Bool("config.check-sockets", false, "Open required ICMP sockets during config check")
		configOutput = flags.String("config.output", "text", "Config check output: text or json")
		logLevel     = flags.String("log.level", "info", "Log level: debug, info, warn, error")
		logFormat    = flags.String("log.format", "json", "Log format: json or text")
		showVersion  = flags.Bool("version", false, "Print version and exit")
	)
	if err := flags.Parse(args); err != nil {
		return 1
	}
	if *showVersion {
		fmt.Fprintf(stdout, "pingwatch_exporter %s (%s)\n", version, revision)
		return 0
	}
	if (*resolve || *checkSocket) && !*configCheck {
		fmt.Fprintln(stderr, "--config.resolve and --config.check-sockets require --config.check")
		return 1
	}
	if *configOutput != "text" && *configOutput != "json" {
		fmt.Fprintln(stderr, "--config.output must be text or json")
		return 1
	}
	if *configOutput != "text" && !*configCheck {
		fmt.Fprintln(stderr, "--config.output requires --config.check")
		return 1
	}
	level, ok := parseLevel(*logLevel)
	if !ok {
		fmt.Fprintln(stderr, "--log.level must be debug, info, warn, or error")
		return 1
	}
	var handler slog.Handler
	options := &slog.HandlerOptions{Level: level}
	switch *logFormat {
	case "json":
		handler = slog.NewJSONHandler(stderr, options)
	case "text":
		handler = slog.NewTextHandler(stderr, options)
	default:
		fmt.Fprintln(stderr, "--log.format must be json or text")
		return 1
	}
	logger := slog.New(handler)
	if *configCheck {
		runtimeConfig, err := loadConfig(context.Background(), *configFile, config.Options{
			Resolve: *resolve,
		})
		if err != nil {
			logger.Error("configuration invalid", "error", err)
			return 1
		}
		if *resolve && unresolvedCount(runtimeConfig) > 0 {
			logger.Error("one or more enabled FQDNs have no usable address", "unresolved", unresolvedCount(runtimeConfig))
			return 2
		}
		if *checkSocket {
			runtimeConfig, err = loadConfig(context.Background(), *configFile, config.Options{
				Resolve: *resolve, CheckEnvironment: true,
			})
			if err != nil {
				logger.Error("environment validation failed", "error", err)
				return 2
			}
			if err := checkSockets(runtimeConfig.Config, runtimeConfig.Endpoints); err != nil {
				logger.Error("socket validation failed", "error", err)
				return 2
			}
		}
		if *configOutput == "json" {
			if err := writeConfigDiagnostic(stdout, runtimeConfig); err != nil {
				logger.Error("encode configuration diagnostic", "error", err)
				return 1
			}
			return 0
		}
		logger.Info("configuration valid",
			"yaml", runtimeConfig.Path,
			"rows", runtimeConfig.Rows.Enabled+runtimeConfig.Rows.Disabled,
			"enabled", runtimeConfig.Rows.Enabled,
			"disabled", runtimeConfig.Rows.Disabled,
			"ipv4_targets", runtimeConfig.Rows.IPv4,
			"ipv6_targets", runtimeConfig.Rows.IPv6,
			"fqdn_targets", runtimeConfig.Rows.FQDN,
			"endpoints", len(runtimeConfig.Endpoints),
			"unresolved", unresolvedCount(runtimeConfig))
		for _, file := range runtimeConfig.Files {
			logger.Info("target file valid",
				"group", file.Group,
				"path", file.Path,
				"rows", file.Rows,
				"enabled", file.Enabled,
				"disabled", file.Disabled,
				"custom_labels", file.CustomLabel)
		}
		return 0
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	application := app.New(*configFile, logger, version, revision)
	if err := application.Run(ctx); err != nil {
		logger.Error("pingwatch exporter stopped with error", "error", err)
		return app.ExitCode(err)
	}
	logger.Info("pingwatch exporter stopped")
	return 0
}

type configDiagnostic struct {
	Valid             bool                 `json:"valid"`
	Path              string               `json:"path"`
	Fingerprint       string               `json:"fingerprint"`
	Config            config.Config        `json:"normalized_config"`
	Rows              config.RowSummary    `json:"rows"`
	EnabledTargets    int                  `json:"enabled_targets"`
	ExpandedEndpoints int                  `json:"expanded_endpoints"`
	SocketKeys        []string             `json:"socket_keys"`
	Unresolved        []string             `json:"unresolved_fqdns"`
	Warnings          []string             `json:"warnings"`
	Files             []config.FileSummary `json:"target_files"`
}

func writeConfigDiagnostic(writer io.Writer, runtimeConfig *config.Runtime) error {
	socketSet := make(map[string]struct{})
	unresolved := make([]string, 0, len(runtimeConfig.UnresolvedTargets))
	for _, endpoint := range runtimeConfig.Endpoints {
		socketSet[endpoint.SocketKey()] = struct{}{}
	}
	for target := range runtimeConfig.UnresolvedTargets {
		unresolved = append(unresolved, strings.Replace(target, "\x00", "/", 1))
	}
	socketKeys := make([]string, 0, len(socketSet))
	for key := range socketSet {
		socketKeys = append(socketKeys, strings.ReplaceAll(key, "\x00", "/"))
	}
	sort.Strings(socketKeys)
	sort.Strings(unresolved)
	warnings := []string{}
	if len(unresolved) > 0 {
		warnings = append(warnings, "one or more enabled FQDNs have no usable address")
	}
	diagnostic := configDiagnostic{
		Valid: true, Path: runtimeConfig.Path, Fingerprint: runtimeConfig.Hash,
		Config: runtimeConfig.Config, Rows: runtimeConfig.Rows,
		EnabledTargets: runtimeConfig.Rows.Enabled, ExpandedEndpoints: len(runtimeConfig.Endpoints),
		SocketKeys: socketKeys, Unresolved: unresolved, Warnings: warnings, Files: runtimeConfig.Files,
	}
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")
	return encoder.Encode(diagnostic)
}

func parseLevel(value string) (slog.Level, bool) {
	switch strings.ToLower(value) {
	case "debug":
		return slog.LevelDebug, true
	case "info":
		return slog.LevelInfo, true
	case "warn":
		return slog.LevelWarn, true
	case "error":
		return slog.LevelError, true
	default:
		return slog.LevelInfo, false
	}
}

func unresolvedCount(runtimeConfig *config.Runtime) int {
	total := 0
	for _, count := range runtimeConfig.Unresolved {
		total += count
	}
	return total
}
