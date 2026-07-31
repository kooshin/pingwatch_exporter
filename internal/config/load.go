package config

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"

	"pingwatch_exporter/internal/model"
)

var labelNameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
var groupNameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

var reservedLabels = map[string]struct{}{
	"enabled": {}, "hostname": {}, "target": {}, "group": {}, "address": {},
	"family": {}, "result": {}, "reason": {}, "outcome": {}, "direction": {},
	"interface": {}, "source": {}, "job": {}, "instance": {}, "le": {},
	"quantile": {},
}

type Options struct {
	Resolve          bool
	CheckEnvironment bool
	Resolver         *net.Resolver
	// ResolveOnly limits DNS work to normalized "group\x00target" keys. A nil
	// map resolves every enabled FQDN.
	ResolveOnly map[string]struct{}
}

type Runtime struct {
	Config            Config
	Path              string
	Hash              string
	Endpoints         []model.Endpoint
	Targets           map[string]int
	Unresolved        map[string]int
	UnresolvedTargets map[string]struct{}
	DNSResults        map[string]int
	Files             []FileSummary
	Rows              RowSummary
}

type FileSummary struct {
	Group       string
	Path        string
	Rows        int
	Enabled     int
	Disabled    int
	CustomLabel []string
}

type RowSummary struct {
	Enabled  int
	Disabled int
	IPv4     int
	IPv6     int
	FQDN     int
}

type targetRow struct {
	Enabled  bool
	Hostname string
	Target   string
	IsFQDN   bool
	Address  netip.Addr
	Labels   map[string]string
	Line     int
}

func Load(ctx context.Context, path string, opts Options) (*Runtime, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	mainBytes, err := os.ReadFile(abs)
	if err != nil {
		return nil, err
	}
	cfg := Defaults()
	dec := yaml.NewDecoder(bytes.NewReader(mainBytes))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("%s: %w", abs, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("%s: multiple YAML documents are not allowed", abs)
		}
		return nil, fmt.Errorf("%s: %w", abs, err)
	}
	if err := validateConfig(&cfg); err != nil {
		return nil, err
	}
	if opts.CheckEnvironment {
		var sourceIPv4 netip.Addr
		if cfg.Source.IPv4 != "" {
			sourceIPv4 = netip.MustParseAddr(cfg.Source.IPv4)
		}
		if err := validateLocalSource(cfg.Source.Interface, sourceIPv4, model.IPv4); err != nil {
			return nil, fmt.Errorf("global IPv4 source: %w", err)
		}
		if cfg.ICMP.IPv6Enabled {
			var sourceIPv6 netip.Addr
			if cfg.Source.IPv6 != "" {
				sourceIPv6 = netip.MustParseAddr(cfg.Source.IPv6)
			}
			if err := validateLocalSource(cfg.Source.Interface, sourceIPv6, model.IPv6); err != nil {
				return nil, fmt.Errorf("global IPv6 source: %w", err)
			}
		}
	}

	runtime := &Runtime{
		Config:            cfg,
		Path:              abs,
		Targets:           make(map[string]int),
		Unresolved:        make(map[string]int),
		UnresolvedTargets: make(map[string]struct{}),
		DNSResults:        make(map[string]int),
	}
	hash := sha256.New()
	_, _ = hash.Write(mainBytes)
	base := filepath.Dir(abs)
	seenFiles := make(map[string]string)
	type dnsTask struct {
		group     GroupConfig
		effective effectiveGroupConfig
		row       targetRow
		path      string
	}
	var dnsTasks []dnsTask

	for _, group := range cfg.Groups {
		effective, err := effectiveGroup(cfg, group)
		if err != nil {
			return nil, fmt.Errorf("group %q: %w", group.Name, err)
		}
		targetPath := group.TargetsFile
		if !filepath.IsAbs(targetPath) {
			targetPath = filepath.Join(base, targetPath)
		}
		targetPath, err = filepath.Abs(filepath.Clean(targetPath))
		if err != nil {
			return nil, fmt.Errorf("group %q target file: %w", group.Name, err)
		}
		uniquePath := targetPath
		if resolved, resolveErr := filepath.EvalSymlinks(targetPath); resolveErr == nil {
			uniquePath = resolved
		}
		if prior, ok := seenFiles[uniquePath]; ok {
			return nil, fmt.Errorf("target file %s is shared by groups %q and %q", targetPath, prior, group.Name)
		}
		seenFiles[uniquePath] = group.Name
		info, err := os.Stat(targetPath)
		if err != nil {
			return nil, fmt.Errorf("group %q target file: %w", group.Name, err)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("group %q target file is not regular: %s", group.Name, targetPath)
		}
		if info.Size() > int64(cfg.Limits.MaxTargetFileSize) {
			return nil, fmt.Errorf("group %q target file exceeds limit: %d bytes", group.Name, info.Size())
		}
		content, err := os.ReadFile(targetPath)
		if err != nil {
			return nil, fmt.Errorf("group %q target file: %w", group.Name, err)
		}
		_, _ = hash.Write([]byte("\x00" + uniquePath + "\x00"))
		_, _ = hash.Write(content)
		rows, summary, err := parseTargetFile(targetPath, content, group, cfg.Limits.MaxLabelValueLength)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", targetPath, err)
		}
		summary.Group = group.Name
		summary.Path = targetPath
		runtime.Files = append(runtime.Files, summary)
		runtime.Rows.Enabled += summary.Enabled
		runtime.Rows.Disabled += summary.Disabled
		runtime.Targets[group.Name] += summary.Enabled

		for _, row := range rows {
			if !row.IsFQDN && !familyAllowed(effective.AddressFamily, row.Address, cfg.ICMP.IPv6Enabled) {
				return nil, fmt.Errorf("%s:%d: target family is disabled by group configuration", targetPath, row.Line)
			}
			if !row.Enabled {
				continue
			}
			switch {
			case row.IsFQDN:
				runtime.Rows.FQDN++
				dnsKey := group.Name + "\x00" + row.Target
				_, selected := opts.ResolveOnly[dnsKey]
				if !opts.Resolve || (opts.ResolveOnly != nil && !selected) {
					runtime.Unresolved[group.Name]++
					runtime.UnresolvedTargets[dnsKey] = struct{}{}
					continue
				}
				dnsTasks = append(dnsTasks, dnsTask{group: group, effective: effective, row: row, path: targetPath})
			default:
				if row.Address.Is4() {
					runtime.Rows.IPv4++
				} else {
					runtime.Rows.IPv6++
				}
				endpoint, endpointErr := makeEndpoint(group, effective, row, row.Address, cfg, opts.CheckEnvironment)
				if endpointErr != nil {
					return nil, fmt.Errorf("%s:%d: %w", targetPath, row.Line, endpointErr)
				}
				runtime.Endpoints = append(runtime.Endpoints, endpoint)
			}
		}
	}
	if len(dnsTasks) > 0 {
		type dnsResult struct {
			index       int
			endpoints   []model.Endpoint
			unresolved  bool
			lookupError bool
			err         error
		}
		results := make(chan dnsResult, len(dnsTasks))
		sem := make(chan struct{}, cfg.DNS.MaxConcurrent)
		var workers sync.WaitGroup
		for index, task := range dnsTasks {
			workers.Add(1)
			go func() {
				defer workers.Done()
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					results <- dnsResult{index: index, err: ctx.Err()}
					return
				}
				addresses, resolveErr := resolveTarget(ctx, opts.Resolver, task.row.Target, task.effective.AddressFamily, cfg)
				if resolveErr != nil || len(addresses) == 0 {
					results <- dnsResult{index: index, unresolved: true, lookupError: resolveErr != nil}
					return
				}
				out := make([]model.Endpoint, 0, len(addresses))
				for _, address := range addresses {
					endpoint, endpointErr := makeEndpoint(task.group, task.effective, task.row, address, cfg, opts.CheckEnvironment)
					if endpointErr != nil {
						results <- dnsResult{index: index, err: fmt.Errorf("%s:%d: %w", task.path, task.row.Line, endpointErr)}
						return
					}
					out = append(out, endpoint)
				}
				results <- dnsResult{index: index, endpoints: out}
			}()
		}
		go func() {
			workers.Wait()
			close(results)
		}()
		ordered := make([]dnsResult, len(dnsTasks))
		for result := range results {
			ordered[result.index] = result
		}
		for index, result := range ordered {
			if result.err != nil {
				return nil, result.err
			}
			task := dnsTasks[index]
			if result.unresolved {
				outcome := "no_usable_address"
				if result.lookupError {
					outcome = "error"
				}
				runtime.DNSResults[outcome]++
				runtime.Unresolved[task.group.Name]++
				runtime.UnresolvedTargets[task.group.Name+"\x00"+task.row.Target] = struct{}{}
				continue
			}
			runtime.DNSResults["success"]++
			runtime.Endpoints = append(runtime.Endpoints, result.endpoints...)
		}
	}
	if runtime.Rows.Enabled > cfg.Limits.MaxTargets {
		return nil, fmt.Errorf("enabled target count %d exceeds max_targets %d", runtime.Rows.Enabled, cfg.Limits.MaxTargets)
	}
	if len(runtime.Endpoints) > cfg.Limits.MaxEndpoints {
		return nil, fmt.Errorf("endpoint count %d exceeds max_endpoints %d", len(runtime.Endpoints), cfg.Limits.MaxEndpoints)
	}
	model.SortEndpoints(runtime.Endpoints)
	runtime.Hash = hex.EncodeToString(hash.Sum(nil))
	return runtime, nil
}

type effectiveGroupConfig struct {
	Timeout       time.Duration
	AddressFamily string
	Interface     string
	SourceIPv4    string
	SourceIPv6    string
}

func effectiveGroup(cfg Config, group GroupConfig) (effectiveGroupConfig, error) {
	out := effectiveGroupConfig{
		Timeout: cfg.Probe.Timeout.Duration, AddressFamily: cfg.Probe.AddressFamily,
		Interface: cfg.Source.Interface, SourceIPv4: cfg.Source.IPv4, SourceIPv6: cfg.Source.IPv6,
	}
	if group.Probe != nil {
		if group.Probe.Timeout != nil {
			out.Timeout = group.Probe.Timeout.Duration
		}
		if group.Probe.AddressFamily != nil {
			out.AddressFamily = *group.Probe.AddressFamily
		}
	}
	if group.Source != nil {
		if group.Source.Interface != nil {
			out.Interface = *group.Source.Interface
		}
		if group.Source.IPv4 != nil {
			out.SourceIPv4 = *group.Source.IPv4
		}
		if group.Source.IPv6 != nil {
			out.SourceIPv6 = *group.Source.IPv6
		}
	}
	if out.Timeout < 100*time.Millisecond || out.Timeout > 30*time.Second {
		return out, fmt.Errorf("timeout must be between 100ms and 30s")
	}
	if err := validateFamily(out.AddressFamily, cfg.ICMP.IPv6Enabled); err != nil {
		return out, err
	}
	if out.SourceIPv4 != "" {
		address, err := netip.ParseAddr(out.SourceIPv4)
		if err != nil || !address.Is4() {
			return out, fmt.Errorf("source IPv4 address %q is invalid", out.SourceIPv4)
		}
	}
	if out.SourceIPv6 != "" {
		address, err := netip.ParseAddr(out.SourceIPv6)
		if err != nil || !address.Is6() || address.IsLinkLocalUnicast() {
			return out, fmt.Errorf("source IPv6 address %q is invalid or link-local", out.SourceIPv6)
		}
		if !cfg.ICMP.IPv6Enabled {
			return out, fmt.Errorf("source IPv6 requires icmp.ipv6_enabled")
		}
	}
	return out, nil
}

func makeEndpoint(group GroupConfig, effective effectiveGroupConfig, row targetRow, address netip.Addr, cfg Config, checkEnv bool) (model.Endpoint, error) {
	family := model.IPv4
	sourceText := effective.SourceIPv4
	if address.Is6() {
		family = model.IPv6
		sourceText = effective.SourceIPv6
	}
	var source netip.Addr
	var err error
	if sourceText != "" {
		source, err = netip.ParseAddr(sourceText)
		if err != nil {
			return model.Endpoint{}, fmt.Errorf("invalid source address %q", sourceText)
		}
		if source.Is4() != address.Is4() {
			return model.Endpoint{}, fmt.Errorf("source and target address families differ")
		}
	}
	if checkEnv {
		if err := validateLocalSource(effective.Interface, source, family); err != nil {
			return model.Endpoint{}, err
		}
	}
	labels := make(map[string]string, len(group.Labels)+len(row.Labels))
	for key, value := range group.Labels {
		labels[key] = value
	}
	for key, value := range row.Labels {
		if value != "" {
			labels[key] = value
		} else if _, ok := group.Labels[key]; !ok {
			delete(labels, key)
		}
	}
	endpoint := model.Endpoint{
		Group: group.Name, Hostname: row.Hostname, Target: row.Target,
		Address: address, Family: family, Interface: effective.Interface,
		Source: source, Timeout: effective.Timeout, PayloadSize: cfg.Probe.PayloadSize,
		Labels: labels, ActivatedAt: time.Now().UTC(),
	}
	endpoint.ID = model.NewEndpointID(endpoint)
	endpoint.PhaseKey = model.NewPhaseKey(endpoint)
	return endpoint, nil
}

func resolveTarget(ctx context.Context, resolver *net.Resolver, target, family string, cfg Config) ([]netip.Addr, error) {
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	resolveCtx, cancel := context.WithTimeout(ctx, cfg.DNS.Timeout.Duration)
	defer cancel()
	addresses, err := resolver.LookupNetIP(resolveCtx, "ip", target)
	if err != nil {
		return nil, err
	}
	seen := make(map[netip.Addr]struct{})
	out := make([]netip.Addr, 0, len(addresses))
	for _, address := range addresses {
		address = address.Unmap()
		if address.Is6() && address.IsLinkLocalUnicast() {
			continue
		}
		if !familyAllowed(family, address, cfg.ICMP.IPv6Enabled) {
			continue
		}
		if _, ok := seen[address]; ok {
			continue
		}
		seen[address] = struct{}{}
		out = append(out, address)
	}
	slices.SortFunc(out, func(a, b netip.Addr) int { return a.Compare(b) })
	return out, nil
}

func familyAllowed(family string, address netip.Addr, ipv6Enabled bool) bool {
	switch family {
	case "ipv4":
		return address.Is4()
	case "ipv6":
		return ipv6Enabled && address.Is6()
	case "all":
		return address.Is4() || (ipv6Enabled && address.Is6())
	default:
		return false
	}
}

func validateConfig(cfg *Config) error {
	var errs []error
	if cfg.Version != 1 {
		errs = append(errs, fmt.Errorf("version must be 1"))
	}
	if cfg.Probe.Interval.Duration != time.Second {
		errs = append(errs, fmt.Errorf("probe.interval must be exactly 1s"))
	}
	if cfg.Probe.Timeout.Duration < 100*time.Millisecond || cfg.Probe.Timeout.Duration > 30*time.Second {
		errs = append(errs, fmt.Errorf("probe.timeout must be between 100ms and 30s"))
	}
	if cfg.Probe.PayloadSize < 24 || cfg.Probe.PayloadSize > 1200 {
		errs = append(errs, fmt.Errorf("probe.payload_size must be between 24 and 1200"))
	}
	if err := validateFamily(cfg.Probe.AddressFamily, cfg.ICMP.IPv6Enabled); err != nil {
		errs = append(errs, err)
	}
	if cfg.ICMP.SocketMode != "datagram" {
		errs = append(errs, fmt.Errorf("icmp.socket_mode must be datagram"))
	}
	_, serverPort, serverAddressErr := net.SplitHostPort(cfg.Server.Listen)
	serverPortNumber, serverPortErr := strconv.Atoi(serverPort)
	if serverAddressErr != nil || serverPortErr != nil || serverPortNumber < 1 || serverPortNumber > 65535 {
		errs = append(errs, fmt.Errorf("server.listen must be a valid host:port address"))
	}
	if cfg.Server.ReadHeaderTimeout.Duration <= 0 || cfg.Server.WriteTimeout.Duration <= 0 || cfg.Server.IdleTimeout.Duration <= 0 {
		errs = append(errs, fmt.Errorf("server read, write, and idle timeouts must be positive"))
	}
	if cfg.Scheduler.MaxSendLag.Duration < time.Millisecond || cfg.Scheduler.MaxSendLag.Duration > cfg.Probe.Interval.Duration {
		errs = append(errs, fmt.Errorf("scheduler.max_send_lag must be between 1ms and probe.interval"))
	}
	if cfg.Scheduler.SendQueueSize < 1 || cfg.Scheduler.SendQueueSize > 1_000_000 {
		errs = append(errs, fmt.Errorf("scheduler.send_queue_size is out of range"))
	}
	if cfg.Tracker.EventQueueSize < 1 || cfg.Tracker.EventQueueSize > 1_000_000 {
		errs = append(errs, fmt.Errorf("tracker.event_queue_size is out of range"))
	}
	if cfg.DNS.Refresh.Duration <= 0 || cfg.DNS.Retry.Duration <= 0 {
		errs = append(errs, fmt.Errorf("dns.refresh and dns.retry must be positive"))
	}
	if cfg.DNS.Timeout.Duration <= 0 || cfg.DNS.Timeout.Duration > cfg.DNS.Retry.Duration {
		errs = append(errs, fmt.Errorf("dns.timeout must be positive and no greater than dns.retry"))
	}
	if cfg.DNS.Stale.Duration < cfg.DNS.Refresh.Duration {
		errs = append(errs, fmt.Errorf("dns.stale must be no less than dns.refresh"))
	}
	if cfg.DNS.Multiple != "all" {
		errs = append(errs, fmt.Errorf("dns.multiple must be all"))
	}
	if _, err := parsePercent(cfg.DNS.Jitter); err != nil {
		errs = append(errs, fmt.Errorf("dns.jitter: %w", err))
	}
	if cfg.DNS.MaxConcurrent < 1 || cfg.DNS.MaxConcurrent > 10000 {
		errs = append(errs, fmt.Errorf("dns.max_concurrent must be between 1 and 10000"))
	}
	if cfg.Reload.Interval.Duration <= 0 {
		errs = append(errs, fmt.Errorf("reload.interval must be positive"))
	}
	if cfg.Server.ShutdownTimeout.Duration <= 0 || cfg.Server.ShutdownTimeout.Duration >= 30*time.Second {
		errs = append(errs, fmt.Errorf("server.shutdown_timeout must be positive and less than 30s"))
	}
	if cfg.Server.MaxConcurrentScrape < 1 || cfg.Server.MaxConcurrentScrape > 1000 {
		errs = append(errs, fmt.Errorf("server.max_concurrent_scrapes must be between 1 and 1000"))
	}
	if cfg.Limits.MaxTargets < 1 || cfg.Limits.MaxEndpoints < 1 || cfg.Limits.MaxGroups < 1 ||
		cfg.Limits.MaxTargetFileSize < 1 || cfg.Limits.MaxLabelValueLength < 1 {
		errs = append(errs, fmt.Errorf("all limits must be positive"))
	}
	if len(cfg.Groups) == 0 {
		errs = append(errs, fmt.Errorf("at least one group is required"))
	}
	if len(cfg.Groups) > cfg.Limits.MaxGroups {
		errs = append(errs, fmt.Errorf("group count exceeds max_groups"))
	}
	groupNames := make(map[string]struct{})
	for _, group := range cfg.Groups {
		if !groupNameRE.MatchString(group.Name) {
			errs = append(errs, fmt.Errorf("invalid group name %q", group.Name))
		}
		if len(group.Name) > cfg.Limits.MaxLabelValueLength {
			errs = append(errs, fmt.Errorf("group name %q exceeds label value limit", group.Name))
		}
		if _, ok := groupNames[group.Name]; ok {
			errs = append(errs, fmt.Errorf("duplicate group name %q", group.Name))
		}
		groupNames[group.Name] = struct{}{}
		if group.TargetsFile == "" {
			errs = append(errs, fmt.Errorf("group %q targets_file is required", group.Name))
		}
		for key, value := range group.Labels {
			if err := validateCustomLabel(key); err != nil {
				errs = append(errs, fmt.Errorf("group %q: %w", group.Name, err))
			}
			if len(value) > cfg.Limits.MaxLabelValueLength {
				errs = append(errs, fmt.Errorf("group %q label %q exceeds value limit", group.Name, key))
			}
			if !utf8.ValidString(value) {
				errs = append(errs, fmt.Errorf("group %q label %q is not valid UTF-8", group.Name, key))
			}
		}
	}
	if !cfg.ICMP.IPv6Enabled && cfg.Source.IPv6 != "" {
		errs = append(errs, fmt.Errorf("source.ipv6 requires icmp.ipv6_enabled"))
	}
	return errors.Join(errs...)
}

func validateFamily(family string, ipv6Enabled bool) error {
	switch family {
	case "ipv4", "all":
		return nil
	case "ipv6":
		if !ipv6Enabled {
			return fmt.Errorf("address_family ipv6 requires icmp.ipv6_enabled")
		}
		return nil
	default:
		return fmt.Errorf("address_family must be ipv4, ipv6, or all")
	}
}

func parsePercent(value string) (float64, error) {
	if !strings.HasSuffix(value, "%") {
		return 0, fmt.Errorf("must use a %% suffix")
	}
	v, err := strconv.ParseFloat(strings.TrimSuffix(value, "%"), 64)
	if err != nil || v < 0 || v > 50 {
		return 0, fmt.Errorf("must be between 0%% and 50%%")
	}
	return v / 100, nil
}

func parseTargetCSV(data []byte, group GroupConfig, maxLabelBytes int) ([]targetRow, FileSummary, error) {
	normalized, err := normalizeCSV(data)
	if err != nil {
		return nil, FileSummary{}, err
	}
	reader := csv.NewReader(bytes.NewReader(normalized))
	reader.FieldsPerRecord = -1
	reader.ReuseRecord = false
	header, err := reader.Read()
	if err != nil {
		return nil, FileSummary{}, fmt.Errorf("read header: %w", err)
	}
	if len(header) == 0 {
		return nil, FileSummary{}, fmt.Errorf("empty header")
	}
	header[0] = strings.TrimPrefix(header[0], "\ufeff")
	index := make(map[string]int, len(header))
	var custom []string
	for i, name := range header {
		if name == "" || strings.TrimSpace(name) != name {
			return nil, FileSummary{}, fmt.Errorf("invalid header %q", name)
		}
		if _, ok := index[name]; ok {
			return nil, FileSummary{}, fmt.Errorf("duplicate header %q", name)
		}
		index[name] = i
		switch name {
		case "enabled", "hostname", "target":
		default:
			if err := validateCustomLabel(name); err != nil {
				return nil, FileSummary{}, err
			}
			custom = append(custom, name)
		}
	}
	for _, required := range []string{"enabled", "hostname", "target"} {
		if _, ok := index[required]; !ok {
			return nil, FileSummary{}, fmt.Errorf("missing required header %q", required)
		}
	}
	rows := make([]targetRow, 0)
	seenTargets := make(map[string]int)
	custom = slices.Clone(custom)
	slices.Sort(custom)
	summary := FileSummary{CustomLabel: custom}
	line := 1
	for {
		record, readErr := reader.Read()
		if readErr == io.EOF {
			break
		}
		line++
		if readErr != nil {
			return nil, summary, fmt.Errorf("row %d: %w", line, readErr)
		}
		if len(record) != len(header) {
			return nil, summary, fmt.Errorf("row %d: got %d fields, want %d", line, len(record), len(header))
		}
		row := targetRow{Line: line, Labels: make(map[string]string)}
		enabledText := strings.Trim(record[index["enabled"]], " \t")
		switch strings.ToLower(enabledText) {
		case "true":
			row.Enabled = true
			summary.Enabled++
		case "false":
			summary.Disabled++
		default:
			return nil, summary, fmt.Errorf("row %d: enabled must be true or false", line)
		}
		row.Hostname = strings.Trim(record[index["hostname"]], " \t")
		if !utf8.ValidString(row.Hostname) {
			return nil, summary, fmt.Errorf("row %d: hostname is not valid UTF-8", line)
		}
		if row.Hostname == "" {
			return nil, summary, fmt.Errorf("row %d: hostname is required", line)
		}
		if len(row.Hostname) > maxLabelBytes {
			return nil, summary, fmt.Errorf("row %d: hostname exceeds label value limit", line)
		}
		targetText := strings.Trim(record[index["target"]], " \t")
		if !utf8.ValidString(targetText) {
			return nil, summary, fmt.Errorf("row %d: target is not valid UTF-8", line)
		}
		normalizedTarget, address, isFQDN, normErr := normalizeTarget(targetText)
		if normErr != nil {
			return nil, summary, fmt.Errorf("row %d: %w", line, normErr)
		}
		if previous, ok := seenTargets[normalizedTarget]; ok {
			return nil, summary, fmt.Errorf("row %d: duplicate target %q (first at row %d)", line, normalizedTarget, previous)
		}
		seenTargets[normalizedTarget] = line
		row.Target, row.Address, row.IsFQDN = normalizedTarget, address, isFQDN
		for _, name := range custom {
			value := record[index[name]]
			if !utf8.ValidString(value) {
				return nil, summary, fmt.Errorf("row %d: label %q is not valid UTF-8", line, name)
			}
			if len(value) > maxLabelBytes {
				return nil, summary, fmt.Errorf("row %d: label %q exceeds value limit", line, name)
			}
			row.Labels[name] = value
		}
		rows = append(rows, row)
	}
	summary.Rows = len(rows)
	return rows, summary, nil
}

type structuredTargetRow struct {
	Enabled  *bool             `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	Hostname string            `yaml:"hostname" json:"hostname"`
	Target   string            `yaml:"target" json:"target"`
	Labels   map[string]string `yaml:"labels,omitempty" json:"labels,omitempty"`
}

func parseTargetFile(path string, data []byte, group GroupConfig, maxLabelBytes int) ([]targetRow, FileSummary, error) {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".csv":
		return parseTargetCSV(data, group, maxLabelBytes)
	case ".yaml", ".yml":
		if !utf8.Valid(data) {
			return nil, FileSummary{}, fmt.Errorf("decode YAML targets: input is not valid UTF-8")
		}
		if err := validateYAMLTargetTypes(data); err != nil {
			return nil, FileSummary{}, fmt.Errorf("decode YAML targets: %w", err)
		}
		var document []*structuredTargetRow
		decoder := yaml.NewDecoder(bytes.NewReader(data))
		decoder.KnownFields(true)
		if err := decoder.Decode(&document); err != nil {
			return nil, FileSummary{}, fmt.Errorf("decode YAML targets: %w", err)
		}
		var extra any
		if err := decoder.Decode(&extra); err != io.EOF {
			if err == nil {
				return nil, FileSummary{}, fmt.Errorf("multiple YAML documents are not allowed")
			}
			return nil, FileSummary{}, fmt.Errorf("decode YAML targets: %w", err)
		}
		return validateStructuredTargets(document, group, maxLabelBytes)
	case ".json":
		if !utf8.Valid(data) {
			return nil, FileSummary{}, fmt.Errorf("decode JSON targets: input is not valid UTF-8")
		}
		if err := rejectDuplicateJSONKeys(data); err != nil {
			return nil, FileSummary{}, fmt.Errorf("decode JSON targets: %w", err)
		}
		if err := validateJSONTargetTypes(data); err != nil {
			return nil, FileSummary{}, fmt.Errorf("decode JSON targets: %w", err)
		}
		var document []*structuredTargetRow
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&document); err != nil {
			return nil, FileSummary{}, fmt.Errorf("decode JSON targets: %w", err)
		}
		var extra any
		if err := decoder.Decode(&extra); err != io.EOF {
			if err == nil {
				return nil, FileSummary{}, fmt.Errorf("decode JSON targets: trailing value is not allowed")
			}
			return nil, FileSummary{}, fmt.Errorf("decode JSON targets: %w", err)
		}
		return validateStructuredTargets(document, group, maxLabelBytes)
	default:
		return nil, FileSummary{}, fmt.Errorf("unsupported target file extension %q (supported: .csv, .yaml, .yml, .json)", filepath.Ext(path))
	}
}

func validateJSONTargetTypes(data []byte) error {
	var items []json.RawMessage
	if err := json.Unmarshal(data, &items); err != nil {
		return err
	}
	if items == nil && strings.TrimSpace(string(data)) != "[]" {
		return fmt.Errorf("document root must be an array")
	}
	for i, item := range items {
		if bytes.Equal(bytes.TrimSpace(item), []byte("null")) {
			continue
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(item, &fields); err != nil {
			return fmt.Errorf("item %d must be an object", i+1)
		}
		for name, value := range fields {
			switch name {
			case "enabled":
				var enabled bool
				if bytes.Equal(bytes.TrimSpace(value), []byte("null")) || json.Unmarshal(value, &enabled) != nil {
					return fmt.Errorf("item %d: enabled must be a boolean", i+1)
				}
			case "hostname", "target":
				var text string
				if bytes.Equal(bytes.TrimSpace(value), []byte("null")) || json.Unmarshal(value, &text) != nil {
					return fmt.Errorf("item %d: %s must be a string", i+1, name)
				}
			case "labels":
				if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
					continue
				}
				var labels map[string]json.RawMessage
				if err := json.Unmarshal(value, &labels); err != nil {
					return fmt.Errorf("item %d: labels must be an object", i+1)
				}
				for labelName, labelValue := range labels {
					var text string
					if bytes.Equal(bytes.TrimSpace(labelValue), []byte("null")) || json.Unmarshal(labelValue, &text) != nil {
						return fmt.Errorf("item %d: label %q value must be a string", i+1, labelName)
					}
				}
			}
		}
	}
	return nil
}

func validateYAMLTargetTypes(data []byte) error {
	var root yaml.Node
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(&root); err != nil {
		return err
	}
	if len(root.Content) != 1 || root.Content[0].Kind != yaml.SequenceNode {
		return fmt.Errorf("document root must be an array")
	}
	for i, item := range root.Content[0].Content {
		if item.Tag == "!!null" {
			continue
		}
		if item.Kind != yaml.MappingNode {
			return fmt.Errorf("item %d must be an object", i+1)
		}
		for j := 0; j < len(item.Content); j += 2 {
			key, value := item.Content[j], item.Content[j+1]
			if key.Tag != "!!str" {
				return fmt.Errorf("item %d: field name must be a string", i+1)
			}
			switch key.Value {
			case "enabled":
				if value.Tag != "!!bool" {
					return fmt.Errorf("item %d: enabled must be a boolean", i+1)
				}
			case "hostname", "target":
				if value.Tag != "!!str" {
					return fmt.Errorf("item %d: %s must be a string", i+1, key.Value)
				}
			case "labels":
				if value.Tag == "!!null" {
					continue
				}
				if value.Kind != yaml.MappingNode {
					return fmt.Errorf("item %d: labels must be an object", i+1)
				}
				for k := 0; k < len(value.Content); k += 2 {
					labelName, labelValue := value.Content[k], value.Content[k+1]
					if labelName.Tag != "!!str" || labelValue.Tag != "!!str" {
						return fmt.Errorf("item %d: label names and values must be strings", i+1)
					}
				}
			}
		}
	}
	return nil
}

func validateStructuredTargets(document []*structuredTargetRow, group GroupConfig, maxLabelBytes int) ([]targetRow, FileSummary, error) {
	rows := make([]targetRow, 0, len(document))
	summary := FileSummary{}
	seenTargets := make(map[string]int)
	customLabels := make(map[string]struct{})
	for i, input := range document {
		item := i + 1
		if input == nil {
			return nil, summary, fmt.Errorf("item %d: null target is not allowed", item)
		}
		enabled := true
		if input.Enabled != nil {
			enabled = *input.Enabled
		}
		row := targetRow{
			Enabled: enabled, Hostname: strings.Trim(input.Hostname, " \t"),
			Labels: make(map[string]string), Line: item,
		}
		if !utf8.ValidString(row.Hostname) {
			return nil, summary, fmt.Errorf("item %d: hostname is not valid UTF-8", item)
		}
		if row.Hostname == "" {
			return nil, summary, fmt.Errorf("item %d: hostname is required", item)
		}
		if len(row.Hostname) > maxLabelBytes {
			return nil, summary, fmt.Errorf("item %d: hostname exceeds label value limit", item)
		}
		targetText := strings.Trim(input.Target, " \t")
		if !utf8.ValidString(targetText) {
			return nil, summary, fmt.Errorf("item %d: target is not valid UTF-8", item)
		}
		normalizedTarget, address, isFQDN, err := normalizeTarget(targetText)
		if err != nil {
			return nil, summary, fmt.Errorf("item %d: %w", item, err)
		}
		if previous, ok := seenTargets[normalizedTarget]; ok {
			return nil, summary, fmt.Errorf("item %d: duplicate target %q (first at item %d)", item, normalizedTarget, previous)
		}
		seenTargets[normalizedTarget] = item
		row.Target, row.Address, row.IsFQDN = normalizedTarget, address, isFQDN
		for name, value := range input.Labels {
			if err := validateCustomLabel(name); err != nil {
				return nil, summary, fmt.Errorf("item %d: %w", item, err)
			}
			if !utf8.ValidString(value) {
				return nil, summary, fmt.Errorf("item %d: label %q is not valid UTF-8", item, name)
			}
			if len(value) > maxLabelBytes {
				return nil, summary, fmt.Errorf("item %d: label %q exceeds value limit", item, name)
			}
			row.Labels[name] = value
			customLabels[name] = struct{}{}
		}
		if enabled {
			summary.Enabled++
		} else {
			summary.Disabled++
		}
		rows = append(rows, row)
	}
	summary.Rows = len(rows)
	summary.CustomLabel = make([]string, 0, len(customLabels))
	for name := range customLabels {
		summary.CustomLabel = append(summary.CustomLabel, name)
	}
	slices.Sort(summary.CustomLabel)
	return rows, summary, nil
}

func rejectDuplicateJSONKeys(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	var walk func() error
	walk = func() error {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		delim, ok := token.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := make(map[string]struct{})
			for decoder.More() {
				keyToken, keyErr := decoder.Token()
				if keyErr != nil {
					return keyErr
				}
				key, ok := keyToken.(string)
				if !ok {
					return fmt.Errorf("object key is not a string")
				}
				if _, exists := seen[key]; exists {
					return fmt.Errorf("duplicate key %q", key)
				}
				seen[key] = struct{}{}
				if err := walk(); err != nil {
					return err
				}
			}
		case '[':
			for decoder.More() {
				if err := walk(); err != nil {
					return err
				}
			}
		}
		_, err = decoder.Token()
		return err
	}
	if err := walk(); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err == nil {
			return fmt.Errorf("trailing value is not allowed")
		}
		return err
	}
	return nil
}

func normalizeCSV(data []byte) ([]byte, error) {
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 64*1024), 2*1024*1024)
	var out bytes.Buffer
	line := 0
	for scanner.Scan() {
		line++
		raw := scanner.Text()
		inQuotes := false
		for i := 0; i < len(raw); i++ {
			if raw[i] != '"' {
				continue
			}
			if inQuotes && i+1 < len(raw) && raw[i+1] == '"' {
				i++
				continue
			}
			inQuotes = !inQuotes
		}
		if inQuotes {
			return nil, fmt.Errorf("row %d: multiline quoted fields are not allowed", line)
		}
		trimmed := strings.TrimLeft(raw, " \t")
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		out.WriteString(raw)
		out.WriteByte('\n')
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func normalizeTarget(value string) (string, netip.Addr, bool, error) {
	if value == "" {
		return "", netip.Addr{}, false, fmt.Errorf("target is required")
	}
	if strings.Contains(value, "%") {
		return "", netip.Addr{}, false, fmt.Errorf("IP zone identifiers are not supported")
	}
	if address, err := netip.ParseAddr(value); err == nil {
		if address.Is4In6() {
			return "", netip.Addr{}, false, fmt.Errorf("IPv4-mapped IPv6 is not supported")
		}
		if address.Is6() && address.IsLinkLocalUnicast() {
			return "", netip.Addr{}, false, fmt.Errorf("IPv6 link-local targets are not supported")
		}
		return address.String(), address, false, nil
	}
	if strings.Count(value, ".") == 3 && strings.IndexFunc(value, func(r rune) bool {
		return (r < '0' || r > '9') && r != '.'
	}) == -1 {
		return "", netip.Addr{}, false, fmt.Errorf("invalid IPv4 address %q", value)
	}
	name := strings.ToLower(value)
	if strings.HasSuffix(name, ".") {
		name = strings.TrimSuffix(name, ".")
	}
	if len(name) == 0 || len(name) > 253 || strings.Contains(name, "*") || strings.Contains(name, "_") {
		return "", netip.Addr{}, false, fmt.Errorf("invalid FQDN %q", value)
	}
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", netip.Addr{}, false, fmt.Errorf("invalid FQDN %q", value)
		}
		for _, c := range label {
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-') {
				return "", netip.Addr{}, false, fmt.Errorf("invalid FQDN %q", value)
			}
		}
	}
	return name, netip.Addr{}, true, nil
}

func validateCustomLabel(name string) error {
	if !labelNameRE.MatchString(name) || strings.HasPrefix(name, "__") {
		return fmt.Errorf("invalid custom label %q", name)
	}
	if _, ok := reservedLabels[name]; ok {
		return fmt.Errorf("reserved custom label %q", name)
	}
	return nil
}
