package main

import (
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	mathrand "math/rand"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultMaxInFlight    = 4096
	requestTimeout        = 60 * time.Second
	defaultCleanupTimeout = 60 * time.Second
	cleanupMaxAttempts    = 16
	cleanupInitialDelay   = 100 * time.Millisecond
	cleanupMaxDelay       = 2 * time.Second
	maxErrorBodyBytes     = 64 << 10
)

var (
	errOracleSize     = errors.New("payload size mismatch")
	errOracleChecksum = errors.New("payload checksum mismatch")
)

type tenantConfig struct {
	ID              string `json:"id"`
	Bucket          string `json:"bucket"`
	Token           string `json:"token"`
	Authorization   string `json:"authorization"`
	APIKey          string `json:"api_key"`
	Host            string `json:"host"`
	XForwardedHost  string `json:"x_forwarded_host"`
	objectComponent string
}

func (t tenantConfig) authorizationHeader() string {
	value := strings.TrimSpace(t.Authorization)
	if value != "" {
		return value
	}
	value = strings.TrimSpace(t.Token)
	if strings.HasPrefix(strings.ToLower(value), "bearer ") {
		return value
	}
	return "Bearer " + value
}

func (t tenantConfig) forwardedHost() string {
	if value := strings.TrimSpace(t.XForwardedHost); value != "" {
		return value
	}
	return strings.TrimSpace(t.Host)
}

type loadConfig struct {
	Endpoints             []string
	Tenants               []tenantConfig
	Duration              time.Duration
	RPS                   float64
	HotTenantFraction     float64
	HotKeyFraction        float64
	PayloadSizes          []int64
	ReportInterval        time.Duration
	OutputPath            string
	EventsPath            string
	BurstEvery            time.Duration
	BurstDuration         time.Duration
	BurstRPS              float64
	AllowErrors           bool
	MaxErrorRate          float64
	MaxDropRate           float64
	Seed                  int64
	RunID                 string
	MaxInFlight           int
	RequestTimeout        time.Duration
	CleanupTimeout        time.Duration
	cleanupPolicyOverride *cleanupRetryPolicy // Short, bounded policies for isolated tests.
	configuredTenantIDs   []string
}

type publicConfig struct {
	Endpoints                []string `json:"endpoints"`
	Tenants                  []string `json:"tenants"`
	Duration                 string   `json:"duration"`
	RPS                      float64  `json:"rps"`
	HotTenantFraction        float64  `json:"hotTenantFraction"`
	HotKeyFraction           float64  `json:"hotKeyFraction"`
	PayloadSizes             []int64  `json:"payloadSizes"`
	ReportInterval           string   `json:"reportInterval"`
	BurstEvery               string   `json:"burstEvery,omitempty"`
	BurstDuration            string   `json:"burstDuration,omitempty"`
	BurstRPS                 float64  `json:"burstRps,omitempty"`
	AllowErrors              bool     `json:"allowErrors"`
	MaxErrorRate             float64  `json:"maxErrorRate"`
	MaxDropRate              float64  `json:"maxDropRate"`
	Seed                     int64    `json:"seed"`
	MaxInFlight              int      `json:"maxInFlight"`
	CleanupTimeout           string   `json:"cleanupTimeout"`
	CleanupMaxAttempts       int      `json:"cleanupMaxAttempts"`
	CleanupRetryInitialDelay string   `json:"cleanupRetryInitialDelay"`
	CleanupRetryMaxDelay     string   `json:"cleanupRetryMaxDelay"`
}

func (c loadConfig) public() publicConfig {
	cleanup := c.cleanupPolicy()
	return publicConfig{
		Endpoints:                append([]string(nil), c.Endpoints...),
		Tenants:                  append([]string(nil), c.configuredTenantIDs...),
		Duration:                 c.Duration.String(),
		RPS:                      c.RPS,
		HotTenantFraction:        c.HotTenantFraction,
		HotKeyFraction:           c.HotKeyFraction,
		PayloadSizes:             append([]int64(nil), c.PayloadSizes...),
		ReportInterval:           c.ReportInterval.String(),
		BurstEvery:               durationString(c.BurstEvery),
		BurstDuration:            durationString(c.BurstDuration),
		BurstRPS:                 c.BurstRPS,
		AllowErrors:              c.AllowErrors,
		MaxErrorRate:             c.MaxErrorRate,
		MaxDropRate:              c.MaxDropRate,
		Seed:                     c.Seed,
		MaxInFlight:              c.MaxInFlight,
		CleanupTimeout:           cleanup.timeout.String(),
		CleanupMaxAttempts:       cleanup.maxAttempts,
		CleanupRetryInitialDelay: cleanup.initialDelay.String(),
		CleanupRetryMaxDelay:     cleanup.maxDelay.String(),
	}
}

func durationString(value time.Duration) string {
	if value <= 0 {
		return ""
	}
	return value.String()
}

func main() {
	os.Exit(realMain(os.Args[1:]))
}

func realMain(args []string) int {
	cfg, err := parseCLI(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "storage-load:", err)
		return 2
	}

	events, err := openEventSink(cfg.EventsPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "storage-load: open events:", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	summary, runErr := runLoad(ctx, cfg, events)
	stop()
	closeErr := events.Close()
	if closeErr != nil && runErr == nil {
		runErr = fmt.Errorf("close events: %w", closeErr)
	}
	if runErr != nil && summary.Status != "INTERRUPTED" {
		summary.Status = "FAIL"
		summary.RunError = runErr.Error()
	}
	if err := writeSummary(cfg.OutputPath, summary); err != nil {
		fmt.Fprintln(os.Stderr, "storage-load: write summary:", err)
		return 1
	}
	if runErr != nil {
		fmt.Fprintln(os.Stderr, "storage-load:", runErr)
		return 1
	}
	if summary.Status == "FAIL" || summary.Status == "INTERRUPTED" {
		return 1
	}
	return 0
}

func parseCLI(args []string) (loadConfig, error) {
	var cfg loadConfig
	var endpointsRaw, tenantsRaw, payloadSizesRaw string
	fs := flag.NewFlagSet("storage-load", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&endpointsRaw, "endpoints", "", "comma-separated Storage REST base URLs")
	fs.StringVar(&tenantsRaw, "tenants", "", "tenant JSON, @file, or JSON file path; each item needs bucket, token/authorization, and optional id/host")
	fs.DurationVar(&cfg.Duration, "duration", time.Minute, "load generation duration")
	fs.DurationVar(&cfg.CleanupTimeout, "cleanup-timeout", defaultCleanupTimeout, "total DELETE recovery budget, greater than zero and at most 60s")
	fs.Float64Var(&cfg.RPS, "rps", 1, "open-loop transactions per second")
	fs.Float64Var(&cfg.HotTenantFraction, "hot-tenant-fraction", 0, "fraction sent to the first tenant; zero selects tenants uniformly")
	fs.Float64Var(&cfg.HotKeyFraction, "hot-key-fraction", 0, "fraction using one serialized hot key per tenant")
	fs.StringVar(&payloadSizesRaw, "payload-sizes", "4096", "comma-separated byte sizes, optionally using KiB/MiB/GiB suffixes")
	fs.DurationVar(&cfg.ReportInterval, "report-interval", 10*time.Second, "periodic JSONL report interval")
	fs.StringVar(&cfg.OutputPath, "output", "storage-load-summary.json", "final summary JSON path, or - for stdout")
	fs.StringVar(&cfg.EventsPath, "events", "storage-load-events.jsonl", "periodic JSONL event path, or - for stdout")
	fs.DurationVar(&cfg.BurstEvery, "burst-every", 0, "start a burst at this interval; zero disables bursts")
	fs.DurationVar(&cfg.BurstDuration, "burst-duration", 0, "duration of each burst")
	fs.Float64Var(&cfg.BurstRPS, "burst-rps", 0, "transactions per second during a burst")
	fs.BoolVar(&cfg.AllowErrors, "allow-errors", false, "shorthand allowing error/drop rates up to 1 unless explicit budgets are set; checksum mismatches still fail")
	fs.Float64Var(&cfg.MaxErrorRate, "max-error-rate", 0, "maximum failed/completed transaction ratio")
	fs.Float64Var(&cfg.MaxDropRate, "max-drop-rate", 0, "maximum dropped/planned arrival ratio")
	fs.Int64Var(&cfg.Seed, "seed", 0, "selection PRNG seed; zero generates and reports one")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	if fs.NArg() != 0 {
		return cfg, fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}

	var err error
	cfg.Endpoints, err = parseEndpoints(endpointsRaw)
	if err != nil {
		return cfg, err
	}
	cfg.Tenants, err = loadTenants(tenantsRaw)
	if err != nil {
		return cfg, err
	}
	cfg.PayloadSizes, err = parsePayloadSizes(payloadSizesRaw)
	if err != nil {
		return cfg, err
	}
	if cfg.Duration <= 0 {
		return cfg, fmt.Errorf("duration must be positive")
	}
	if cfg.CleanupTimeout <= 0 || cfg.CleanupTimeout > defaultCleanupTimeout {
		return cfg, fmt.Errorf("cleanup-timeout must be positive and no greater than 60s")
	}
	if !validRate(cfg.RPS) {
		return cfg, fmt.Errorf("rps must be finite, positive, and no greater than 1e9")
	}
	if cfg.ReportInterval <= 0 {
		return cfg, fmt.Errorf("report-interval must be positive")
	}
	if !validFraction(cfg.HotTenantFraction) {
		return cfg, fmt.Errorf("hot-tenant-fraction must be between 0 and 1")
	}
	if !validFraction(cfg.HotKeyFraction) {
		return cfg, fmt.Errorf("hot-key-fraction must be between 0 and 1")
	}
	explicitFlags := map[string]bool{}
	fs.Visit(func(value *flag.Flag) { explicitFlags[value.Name] = true })
	if cfg.AllowErrors {
		if !explicitFlags["max-error-rate"] {
			cfg.MaxErrorRate = 1
		}
		if !explicitFlags["max-drop-rate"] {
			cfg.MaxDropRate = 1
		}
	}
	if !validFraction(cfg.MaxErrorRate) {
		return cfg, fmt.Errorf("max-error-rate must be between 0 and 1")
	}
	if !validFraction(cfg.MaxDropRate) {
		return cfg, fmt.Errorf("max-drop-rate must be between 0 and 1")
	}
	burstConfigured := cfg.BurstEvery != 0 || cfg.BurstDuration != 0 || cfg.BurstRPS != 0
	if burstConfigured {
		if cfg.BurstEvery <= 0 || cfg.BurstDuration <= 0 || !validRate(cfg.BurstRPS) {
			return cfg, fmt.Errorf("burst-every, burst-duration, and burst-rps must all be positive when bursts are enabled")
		}
		if cfg.BurstDuration >= cfg.BurstEvery {
			return cfg, fmt.Errorf("burst-duration must be shorter than burst-every")
		}
		if cfg.BurstRPS <= cfg.RPS {
			return cfg, fmt.Errorf("burst-rps must be greater than the base rps")
		}
	}
	if strings.TrimSpace(cfg.OutputPath) == "" || strings.TrimSpace(cfg.EventsPath) == "" {
		return cfg, fmt.Errorf("output and events paths must not be empty")
	}
	if cfg.OutputPath == "-" && cfg.EventsPath == "-" {
		return cfg, fmt.Errorf("output and events cannot both use stdout")
	}
	if cfg.OutputPath != "-" && cfg.EventsPath != "-" {
		outputPath, outputErr := filepath.Abs(cfg.OutputPath)
		eventsPath, eventsErr := filepath.Abs(cfg.EventsPath)
		if outputErr == nil && eventsErr == nil && outputPath == eventsPath {
			return cfg, fmt.Errorf("output and events must use different paths")
		}
	}
	if cfg.Seed == 0 {
		cfg.Seed, err = randomSeed()
		if err != nil {
			return cfg, fmt.Errorf("generate seed: %w", err)
		}
	}
	cfg.RunID, err = newRunID()
	if err != nil {
		return cfg, fmt.Errorf("generate run ID: %w", err)
	}
	cfg.MaxInFlight = defaultMaxInFlight
	cfg.RequestTimeout = requestTimeout
	cfg.configuredTenantIDs = make([]string, len(cfg.Tenants))
	for index := range cfg.Tenants {
		cfg.configuredTenantIDs[index] = cfg.Tenants[index].ID
	}
	return cfg, nil
}

func validRate(value float64) bool {
	return value > 0 && value <= 1e9 && !math.IsInf(value, 0) && !math.IsNaN(value)
}

func validFraction(value float64) bool {
	return value >= 0 && value <= 1 && !math.IsInf(value, 0) && !math.IsNaN(value)
}

func parseEndpoints(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	result := make([]string, 0, len(parts))
	seen := map[string]struct{}{}
	for _, part := range parts {
		value := strings.TrimRight(strings.TrimSpace(part), "/")
		if value == "" {
			continue
		}
		parsed, err := url.Parse(value)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return nil, fmt.Errorf("invalid endpoint %q", value)
		}
		if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
			return nil, fmt.Errorf("endpoint %q must not contain user info, query, or fragment", value)
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("at least one endpoint is required")
	}
	return result, nil
}

func loadTenants(input string) ([]tenantConfig, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return nil, fmt.Errorf("tenants is required")
	}
	raw := []byte(input)
	path := input
	if strings.HasPrefix(input, "@") {
		path = strings.TrimPrefix(input, "@")
	}
	if strings.HasPrefix(input, "@") || (!strings.HasPrefix(input, "[") && !strings.HasPrefix(input, "{")) {
		contents, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read tenants %q: %w", path, err)
		}
		raw = contents
	}
	var tenants []tenantConfig
	if err := json.Unmarshal(raw, &tenants); err != nil {
		return nil, fmt.Errorf("decode tenants JSON: %w", err)
	}
	if len(tenants) == 0 {
		return nil, fmt.Errorf("at least one tenant is required")
	}
	seen := map[string]struct{}{}
	for index := range tenants {
		tenant := &tenants[index]
		tenant.ID = strings.TrimSpace(tenant.ID)
		tenant.Bucket = strings.TrimSpace(tenant.Bucket)
		tenant.Token = strings.TrimSpace(tenant.Token)
		tenant.Authorization = strings.TrimSpace(tenant.Authorization)
		tenant.APIKey = strings.TrimSpace(tenant.APIKey)
		tenant.Host = strings.TrimSpace(tenant.Host)
		tenant.XForwardedHost = strings.TrimSpace(tenant.XForwardedHost)
		if tenant.ID == "" {
			tenant.ID = tenant.forwardedHost()
		}
		if tenant.ID == "" {
			tenant.ID = tenant.Bucket
		}
		if tenant.ID == "" || tenant.Bucket == "" {
			return nil, fmt.Errorf("tenant %d requires id/host and bucket", index)
		}
		if tenant.Token == "" && tenant.Authorization == "" {
			return nil, fmt.Errorf("tenant %q requires token or authorization", tenant.ID)
		}
		if _, exists := seen[tenant.ID]; exists {
			return nil, fmt.Errorf("duplicate tenant id %q", tenant.ID)
		}
		seen[tenant.ID] = struct{}{}
		digest := sha256.Sum256([]byte(tenant.ID))
		tenant.objectComponent = hex.EncodeToString(digest[:6])
	}
	return tenants, nil
}

func parsePayloadSizes(raw string) ([]int64, error) {
	parts := strings.Split(raw, ",")
	result := make([]int64, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("payload-sizes contains an empty value")
		}
		value, err := parseByteSize(part)
		if err != nil {
			return nil, fmt.Errorf("payload size %q: %w", part, err)
		}
		if value <= 0 {
			return nil, fmt.Errorf("payload size %q must be positive", part)
		}
		result = append(result, value)
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("at least one payload size is required")
	}
	return result, nil
}

func parseByteSize(raw string) (int64, error) {
	value := strings.TrimSpace(strings.ToUpper(raw))
	multiplier := int64(1)
	for _, suffix := range []struct {
		name       string
		multiplier int64
	}{
		{"GIB", 1 << 30}, {"GB", 1_000_000_000},
		{"MIB", 1 << 20}, {"MB", 1_000_000},
		{"KIB", 1 << 10}, {"KB", 1_000},
		{"B", 1},
	} {
		if strings.HasSuffix(value, suffix.name) {
			value = strings.TrimSpace(strings.TrimSuffix(value, suffix.name))
			multiplier = suffix.multiplier
			break
		}
	}
	number, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, err
	}
	if number <= 0 || number > math.MaxInt64/multiplier {
		return 0, fmt.Errorf("size is out of range")
	}
	return number * multiplier, nil
}

func randomSeed() (int64, error) {
	var raw [8]byte
	if _, err := cryptorand.Read(raw[:]); err != nil {
		return 0, err
	}
	var value uint64
	for _, octet := range raw {
		value = value<<8 | uint64(octet)
	}
	value &= math.MaxInt64
	if value == 0 {
		value = 1
	}
	return int64(value), nil
}

func newRunID() (string, error) {
	var suffix [4]byte
	if _, err := cryptorand.Read(suffix[:]); err != nil {
		return "", err
	}
	return "load-" + time.Now().UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(suffix[:]), nil
}

type payloadOracle struct {
	pattern [sha256.Size]byte
	size    int64
}

func newPayloadOracle(identity string, size int64) payloadOracle {
	return payloadOracle{pattern: sha256.Sum256([]byte(identity)), size: size}
}

func (o payloadOracle) Reader() io.Reader {
	return &patternReader{pattern: o.pattern, remaining: o.size}
}

func (o payloadOracle) expectedSHA256() ([sha256.Size]byte, error) {
	hasher := sha256.New()
	if _, err := io.CopyBuffer(hasher, o.Reader(), make([]byte, 32<<10)); err != nil {
		return [sha256.Size]byte{}, err
	}
	var result [sha256.Size]byte
	copy(result[:], hasher.Sum(nil))
	return result, nil
}

func (o payloadOracle) Verify(reader io.Reader, expected [sha256.Size]byte) (int64, error) {
	hasher := sha256.New()
	read, err := io.CopyBuffer(hasher, io.LimitReader(reader, o.size+1), make([]byte, 32<<10))
	if err != nil {
		return read, err
	}
	if read != o.size {
		return read, fmt.Errorf("%w: got %d bytes, want %d", errOracleSize, read, o.size)
	}
	if !equalDigest(hasher.Sum(nil), expected[:]) {
		return read, errOracleChecksum
	}
	return read, nil
}

func equalDigest(left, right []byte) bool {
	if len(left) != len(right) {
		return false
	}
	var difference byte
	for index := range left {
		difference |= left[index] ^ right[index]
	}
	return difference == 0
}

type patternReader struct {
	pattern   [sha256.Size]byte
	offset    int64
	remaining int64
}

func (r *patternReader) Read(buffer []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	if int64(len(buffer)) > r.remaining {
		buffer = buffer[:r.remaining]
	}
	written := 0
	for written < len(buffer) {
		patternOffset := int((r.offset + int64(written)) % int64(len(r.pattern)))
		written += copy(buffer[written:], r.pattern[patternOffset:])
	}
	r.offset += int64(written)
	r.remaining -= int64(written)
	return written, nil
}

type countingReader struct {
	reader io.Reader
	count  int64
}

func (r *countingReader) Read(buffer []byte) (int, error) {
	read, err := r.reader.Read(buffer)
	r.count += int64(read)
	return read, err
}

type tenantSelector struct {
	tenants     []tenantConfig
	hotFraction float64
	random      *mathrand.Rand
}

func newTenantSelector(tenants []tenantConfig, hotFraction float64, random *mathrand.Rand) *tenantSelector {
	return &tenantSelector{tenants: tenants, hotFraction: hotFraction, random: random}
}

func (s *tenantSelector) Select() tenantConfig {
	if len(s.tenants) == 1 {
		return s.tenants[0]
	}
	if s.hotFraction == 0 {
		return s.tenants[s.random.Intn(len(s.tenants))]
	}
	if s.random.Float64() < s.hotFraction {
		return s.tenants[0]
	}
	return s.tenants[1+s.random.Intn(len(s.tenants)-1)]
}

type percentileHistogram struct {
	bounds []time.Duration
	counts []uint64
	total  uint64
	max    time.Duration
}

func defaultPercentileHistogram() *percentileHistogram {
	return newPercentileHistogram(defaultLatencyBounds())
}

func newPercentileHistogram(bounds []time.Duration) *percentileHistogram {
	copyOfBounds := append([]time.Duration(nil), bounds...)
	sort.Slice(copyOfBounds, func(left, right int) bool { return copyOfBounds[left] < copyOfBounds[right] })
	return &percentileHistogram{bounds: copyOfBounds, counts: make([]uint64, len(copyOfBounds)+1)}
}

func defaultLatencyBounds() []time.Duration {
	bounds := make([]time.Duration, 0, 700)
	for value := 50 * time.Microsecond; value < 5*time.Minute; {
		bounds = append(bounds, value)
		next := time.Duration(math.Ceil(float64(value) * 1.025))
		if next <= value {
			next = value + time.Microsecond
		}
		value = next
	}
	bounds = append(bounds, 5*time.Minute)
	return bounds
}

func (h *percentileHistogram) Observe(value time.Duration) {
	index := sort.Search(len(h.bounds), func(index int) bool { return h.bounds[index] >= value })
	h.counts[index]++
	h.total++
	if value > h.max {
		h.max = value
	}
}

func (h *percentileHistogram) Percentile(quantile float64) time.Duration {
	if h.total == 0 {
		return 0
	}
	target := uint64(math.Ceil(quantile * float64(h.total)))
	if target == 0 {
		target = 1
	}
	var cumulative uint64
	for index, count := range h.counts {
		cumulative += count
		if cumulative >= target {
			if index >= len(h.bounds) {
				return h.max
			}
			return h.bounds[index]
		}
	}
	return h.max
}

type latencySummary struct {
	Count uint64  `json:"count"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
}

func (h *percentileHistogram) Summary() latencySummary {
	return latencySummary{
		Count: h.total,
		P50:   milliseconds(h.Percentile(0.50)),
		P95:   milliseconds(h.Percentile(0.95)),
		P99:   milliseconds(h.Percentile(0.99)),
		Max:   milliseconds(h.max),
	}
}

func milliseconds(value time.Duration) float64 {
	return float64(value) / float64(time.Millisecond)
}

type metricSet struct {
	Issued             uint64
	Completed          uint64
	Dropped            uint64
	Succeeded          uint64
	Failed             uint64
	Errors             uint64
	ChecksumMismatches uint64
	CleanupFailures    uint64
	CleanupAttempts    uint64
	CleanupRetries     uint64
	CleanupRecoveries  uint64
	DiagnosticsDropped uint64
	UploadedBytes      uint64
	DownloadedBytes    uint64
	HTTPStatus         map[string]uint64
	ErrorCounts        map[string]uint64
	Latency            *percentileHistogram
}

func newMetricSet() *metricSet {
	return &metricSet{
		HTTPStatus:  map[string]uint64{},
		ErrorCounts: map[string]uint64{},
		Latency:     defaultPercentileHistogram(),
	}
}

type metricSnapshot struct {
	Issued             uint64                    `json:"issued"`
	Completed          uint64                    `json:"completed"`
	Dropped            uint64                    `json:"dropped"`
	InFlight           uint64                    `json:"inFlight"`
	Succeeded          uint64                    `json:"succeeded"`
	Failed             uint64                    `json:"failed"`
	Errors             uint64                    `json:"errors"`
	ErrorRate          float64                   `json:"errorRate"`
	DropRate           float64                   `json:"dropRate"`
	ChecksumMismatches uint64                    `json:"checksumMismatches"`
	CleanupFailures    uint64                    `json:"cleanupFailures"`
	CleanupAttempts    uint64                    `json:"cleanupAttempts"`
	CleanupRetries     uint64                    `json:"cleanupRetries"`
	CleanupRecoveries  uint64                    `json:"cleanupRecoveries"`
	DiagnosticsDropped uint64                    `json:"diagnosticsDropped"`
	UploadedBytes      uint64                    `json:"uploadedBytes"`
	DownloadedBytes    uint64                    `json:"downloadedBytes"`
	HTTPStatus         map[string]uint64         `json:"httpStatus"`
	ErrorCounts        map[string]uint64         `json:"errorCounts"`
	LatencyMS          latencySummary            `json:"latencyMs"`
	Tenants            map[string]tenantSnapshot `json:"tenants,omitempty"`
}

type tenantSnapshot struct {
	Issued             uint64            `json:"issued"`
	Completed          uint64            `json:"completed"`
	Dropped            uint64            `json:"dropped"`
	InFlight           uint64            `json:"inFlight"`
	Succeeded          uint64            `json:"succeeded"`
	Failed             uint64            `json:"failed"`
	Errors             uint64            `json:"errors"`
	ErrorRate          float64           `json:"errorRate"`
	DropRate           float64           `json:"dropRate"`
	ChecksumMismatches uint64            `json:"checksumMismatches"`
	CleanupFailures    uint64            `json:"cleanupFailures"`
	CleanupAttempts    uint64            `json:"cleanupAttempts"`
	CleanupRetries     uint64            `json:"cleanupRetries"`
	CleanupRecoveries  uint64            `json:"cleanupRecoveries"`
	DiagnosticsDropped uint64            `json:"diagnosticsDropped"`
	UploadedBytes      uint64            `json:"uploadedBytes"`
	DownloadedBytes    uint64            `json:"downloadedBytes"`
	HTTPStatus         map[string]uint64 `json:"httpStatus"`
	ErrorCounts        map[string]uint64 `json:"errorCounts"`
	LatencyMS          latencySummary    `json:"latencyMs"`
}

type collector struct {
	mu          sync.Mutex
	overall     *metricSet
	tenants     map[string]*metricSet
	diagnostics []failureDiagnostic
}

func newCollector(tenants []tenantConfig) *collector {
	result := &collector{overall: newMetricSet(), tenants: map[string]*metricSet{}}
	for _, tenant := range tenants {
		result.tenants[tenant.ID] = newMetricSet()
	}
	return result
}

func (c *collector) RecordIssued(tenantID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.overall.Issued++
	c.tenants[tenantID].Issued++
}

func (c *collector) RecordDropped(tenantID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.overall.Dropped++
	c.tenants[tenantID].Dropped++
}

func (c *collector) RecordResult(result transactionResult) {
	c.mu.Lock()
	defer c.mu.Unlock()
	retained := min(len(result.Diagnostics), maxFailureDiagnostics-len(c.diagnostics))
	dropped := len(result.Diagnostics) - retained
	for _, target := range []*metricSet{c.overall, c.tenants[result.TenantID]} {
		target.Completed++
		if result.Success {
			target.Succeeded++
		} else {
			target.Failed++
		}
		target.UploadedBytes += uint64(maxInt64(result.UploadedBytes, 0))
		target.DownloadedBytes += uint64(maxInt64(result.DownloadedBytes, 0))
		if result.ChecksumMismatch {
			target.ChecksumMismatches++
		}
		if result.CleanupFailure {
			target.CleanupFailures++
		}
		target.CleanupAttempts += result.CleanupAttempts
		target.CleanupRetries += result.CleanupRetries
		if result.CleanupRecovered {
			target.CleanupRecoveries++
		}
		target.DiagnosticsDropped += uint64(dropped)
		for _, status := range result.HTTPStatus {
			target.HTTPStatus[status]++
		}
		for _, key := range result.Errors {
			target.Errors++
			target.ErrorCounts[key]++
		}
		target.Latency.Observe(result.Latency)
	}
	c.diagnostics = append(c.diagnostics, result.Diagnostics[:retained]...)
}

func (c *collector) Diagnostics() []failureDiagnostic {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]failureDiagnostic(nil), c.diagnostics...)
}

func maxInt64(left, right int64) int64 {
	if left > right {
		return left
	}
	return right
}

func (c *collector) Snapshot() metricSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := snapshotMetricSet(c.overall)
	result.Tenants = make(map[string]tenantSnapshot, len(c.tenants))
	for id, metrics := range c.tenants {
		snapshot := snapshotMetricSet(metrics)
		result.Tenants[id] = tenantSnapshot{
			Issued: snapshot.Issued, Completed: snapshot.Completed, Dropped: snapshot.Dropped,
			InFlight: snapshot.InFlight, Succeeded: snapshot.Succeeded, Failed: snapshot.Failed,
			Errors: snapshot.Errors, ErrorRate: snapshot.ErrorRate, DropRate: snapshot.DropRate,
			ChecksumMismatches: snapshot.ChecksumMismatches, CleanupFailures: snapshot.CleanupFailures,
			CleanupAttempts: snapshot.CleanupAttempts, CleanupRetries: snapshot.CleanupRetries,
			CleanupRecoveries: snapshot.CleanupRecoveries, DiagnosticsDropped: snapshot.DiagnosticsDropped,
			UploadedBytes: snapshot.UploadedBytes, DownloadedBytes: snapshot.DownloadedBytes,
			HTTPStatus: snapshot.HTTPStatus, ErrorCounts: snapshot.ErrorCounts, LatencyMS: snapshot.LatencyMS,
		}
	}
	return result
}

func snapshotMetricSet(metrics *metricSet) metricSnapshot {
	inFlight := uint64(0)
	if metrics.Issued > metrics.Completed {
		inFlight = metrics.Issued - metrics.Completed
	}
	errorRate := ratio(metrics.Failed, metrics.Completed)
	dropRate := ratio(metrics.Dropped, metrics.Issued+metrics.Dropped)
	return metricSnapshot{
		Issued: metrics.Issued, Completed: metrics.Completed, Dropped: metrics.Dropped,
		InFlight: inFlight, Succeeded: metrics.Succeeded, Failed: metrics.Failed,
		Errors: metrics.Errors, ErrorRate: errorRate, DropRate: dropRate,
		ChecksumMismatches: metrics.ChecksumMismatches, CleanupFailures: metrics.CleanupFailures,
		CleanupAttempts: metrics.CleanupAttempts, CleanupRetries: metrics.CleanupRetries,
		CleanupRecoveries: metrics.CleanupRecoveries, DiagnosticsDropped: metrics.DiagnosticsDropped,
		UploadedBytes: metrics.UploadedBytes, DownloadedBytes: metrics.DownloadedBytes,
		HTTPStatus: copyCounts(metrics.HTTPStatus), ErrorCounts: copyCounts(metrics.ErrorCounts),
		LatencyMS: metrics.Latency.Summary(),
	}
}

func ratio(numerator, denominator uint64) float64 {
	if denominator == 0 {
		return 0
	}
	return float64(numerator) / float64(denominator)
}

func copyCounts(source map[string]uint64) map[string]uint64 {
	result := make(map[string]uint64, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

type transactionResult struct {
	TenantID         string
	Success          bool
	ChecksumMismatch bool
	CleanupFailure   bool
	CleanupAttempts  uint64
	CleanupRetries   uint64
	CleanupRecovered bool
	Latency          time.Duration
	UploadedBytes    int64
	DownloadedBytes  int64
	HTTPStatus       []string
	Errors           []string
	Diagnostics      []failureDiagnostic
}

// failureDiagnostic is intentionally bounded and records failed attempts plus
// their cleanup recovery outcome. Aggregate counters are useful for a gate,
// but without the request identity and response body a single intermittent
// 4xx/5xx cannot be reproduced or attributed to the service that handled it.
type failureDiagnostic struct {
	ObservedAt time.Time `json:"observedAt"`
	Attempt    int       `json:"attempt,omitempty"`
	Outcome    string    `json:"outcome,omitempty"`
	ErrorClass string    `json:"errorClass,omitempty"`
	Operation  string    `json:"operation"`
	TenantID   string    `json:"tenantId"`
	Endpoint   string    `json:"endpoint"`
	Object     string    `json:"object"`
	Status     int       `json:"status"`
	Body       string    `json:"body,omitempty"`
	Truncated  bool      `json:"bodyTruncated,omitempty"`
}

func (r *transactionResult) addStatus(operation string, status int) {
	if status > 0 {
		r.HTTPStatus = append(r.HTTPStatus, strings.ToLower(operation)+":"+strconv.Itoa(status))
	}
}

func (r *transactionResult) addError(key string) {
	r.Errors = append(r.Errors, key)
}

func (r *transactionResult) addDiagnostic(operation string, tenant tenantConfig, endpoint, objectName string, status int, body string, truncated bool) {
	if status >= 200 && status < 300 {
		return
	}
	r.Diagnostics = append(r.Diagnostics, failureDiagnostic{
		ObservedAt: time.Now().UTC(),
		Operation:  operation,
		TenantID:   tenant.ID,
		Endpoint:   endpoint,
		Object:     objectName,
		Status:     status,
		Body:       body,
		Truncated:  truncated,
	})
}

type loadRunner struct {
	config      loadConfig
	client      *http.Client
	collector   *collector
	hotKeyLocks map[string]chan struct{}
}

const maxFailureDiagnostics = 100

func newLoadRunner(cfg loadConfig) *loadRunner {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = cfg.MaxInFlight
	transport.MaxIdleConnsPerHost = cfg.MaxInFlight
	transport.IdleConnTimeout = 90 * time.Second
	locks := make(map[string]chan struct{}, len(cfg.Tenants))
	for _, tenant := range cfg.Tenants {
		lock := make(chan struct{}, 1)
		lock <- struct{}{}
		locks[tenant.ID] = lock
	}
	return &loadRunner{
		config: cfg,
		client: &http.Client{
			Transport: transport,
			Timeout:   cfg.RequestTimeout,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		collector:   newCollector(cfg.Tenants),
		hotKeyLocks: locks,
	}
}

type eventRecord struct {
	Type           string    `json:"type"`
	Timestamp      time.Time `json:"timestamp"`
	ElapsedSeconds float64   `json:"elapsedSeconds"`
	ActiveRPS      float64   `json:"activeRps"`
	metricSnapshot
}

type finalSummary struct {
	Status                string              `json:"status"`
	RunID                 string              `json:"runId"`
	StartedAt             time.Time           `json:"startedAt"`
	FinishedAt            time.Time           `json:"finishedAt"`
	ElapsedSeconds        float64             `json:"elapsedSeconds"`
	ScheduledTransactions uint64              `json:"scheduledTransactions"`
	TargetTransactions    float64             `json:"targetTransactions"`
	ScheduleRatio         float64             `json:"scheduleRatio"`
	AchievedTPS           float64             `json:"achievedTPS"`
	Interrupted           bool                `json:"interrupted"`
	RunError              string              `json:"runError,omitempty"`
	Configuration         publicConfig        `json:"configuration"`
	FailureDiagnostics    []failureDiagnostic `json:"failureDiagnostics,omitempty"`
	metricSnapshot
}

type eventSink struct {
	encoder *json.Encoder
	file    *os.File
	close   bool
	mu      sync.Mutex
}

func openEventSink(path string) (*eventSink, error) {
	file, closeFile, err := openOutput(path, true)
	if err != nil {
		return nil, err
	}
	return &eventSink{encoder: json.NewEncoder(file), file: file, close: closeFile}, nil
}

func (s *eventSink) Write(value any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.encoder.Encode(value)
}

func (s *eventSink) Close() error {
	if s == nil || !s.close {
		return nil
	}
	return s.file.Close()
}

func openOutput(path string, truncate bool) (*os.File, bool, error) {
	if path == "-" || path == "/dev/stdout" {
		return os.Stdout, false, nil
	}
	if path == "/dev/stderr" {
		return os.Stderr, false, nil
	}
	if directory := filepath.Dir(path); directory != "." {
		if err := os.MkdirAll(directory, 0o750); err != nil {
			return nil, false, err
		}
	}
	flags := os.O_WRONLY | os.O_CREATE
	if truncate {
		flags |= os.O_TRUNC
	}
	file, err := os.OpenFile(path, flags, 0o600)
	return file, true, err
}

func writeSummary(path string, summary finalSummary) error {
	file, closeFile, err := openOutput(path, true)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	encodeErr := encoder.Encode(summary)
	if closeFile {
		if closeErr := file.Close(); encodeErr == nil {
			encodeErr = closeErr
		}
	}
	return encodeErr
}

func runLoad(parent context.Context, cfg loadConfig, events *eventSink) (finalSummary, error) {
	// Keep the monotonic component for scheduling and elapsed-time accounting.
	// Converting to UTC here would strip it and let a wall-clock adjustment
	// shorten (or lengthen) a long acceptance run.
	start := time.Now()
	runner := newLoadRunner(cfg)
	runContext, cancel := context.WithCancel(parent)
	defer cancel()

	reporterStop := make(chan struct{})
	reporterDone := make(chan struct{})
	reporterError := make(chan error, 1)
	go func() {
		defer close(reporterDone)
		ticker := time.NewTicker(cfg.ReportInterval)
		defer ticker.Stop()
		for {
			select {
			case now := <-ticker.C:
				elapsed := now.Sub(start)
				record := eventRecord{
					Type: "interval", Timestamp: now.UTC(), ElapsedSeconds: elapsed.Seconds(),
					ActiveRPS: rateAt(cfg, elapsed), metricSnapshot: runner.collector.Snapshot(),
				}
				if err := events.Write(record); err != nil {
					select {
					case reporterError <- fmt.Errorf("write events: %w", err):
					default:
					}
					cancel()
					return
				}
			case <-reporterStop:
				return
			}
		}
	}()

	random := mathrand.New(mathrand.NewSource(cfg.Seed))
	selector := newTenantSelector(cfg.Tenants, cfg.HotTenantFraction, random)
	semaphore := make(chan struct{}, cfg.MaxInFlight)
	var workers sync.WaitGroup
	deadline := start.Add(cfg.Duration)
	nextArrival := start
	var sequence uint64

scheduler:
	for nextArrival.Before(deadline) {
		wait := time.Until(nextArrival)
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-runContext.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				break scheduler
			}
		}
		if runContext.Err() != nil {
			break
		}

		tenant := selector.Select()
		currentSequence := sequence
		sequence++
		hotKey := cfg.HotKeyFraction > 0 && random.Float64() < cfg.HotKeyFraction
		endpoint := cfg.Endpoints[currentSequence%uint64(len(cfg.Endpoints))]
		payloadSize := cfg.PayloadSizes[currentSequence%uint64(len(cfg.PayloadSizes))]
		select {
		case semaphore <- struct{}{}:
			runner.collector.RecordIssued(tenant.ID)
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer func() { <-semaphore }()
				result := runner.Execute(runContext, endpoint, tenant, currentSequence, payloadSize, hotKey)
				runner.collector.RecordResult(result)
			}()
		default:
			runner.collector.RecordDropped(tenant.ID)
		}

		interval := arrivalInterval(rateAt(cfg, nextArrival.Sub(start)))
		if interval <= 0 {
			break
		}
		nextArrival = nextArrival.Add(interval)
	}
	// The issue window is half-open [start, deadline). After the final planned
	// arrival, remain active until the deadline so elapsed-time evidence cannot
	// be shorter than the configured test duration merely because the last
	// request completed quickly.
	if remaining := time.Until(deadline); remaining > 0 && runContext.Err() == nil {
		timer := time.NewTimer(remaining)
		select {
		case <-timer.C:
		case <-runContext.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
	}

	workers.Wait()
	close(reporterStop)
	<-reporterDone
	finished := time.Now()
	snapshot := runner.collector.Snapshot()
	interrupted := parent.Err() != nil
	status := evaluateStatus(snapshot, interrupted, cfg)
	elapsedSeconds := finished.Sub(start).Seconds()
	targetTransactions := plannedTransactions(cfg)
	summary := finalSummary{
		Status: status, RunID: cfg.RunID, StartedAt: start.UTC(), FinishedAt: finished.UTC(),
		ElapsedSeconds: elapsedSeconds, ScheduledTransactions: sequence,
		TargetTransactions: targetTransactions, ScheduleRatio: ratioFloat(float64(sequence), targetTransactions),
		AchievedTPS: ratioFloat(float64(snapshot.Completed), elapsedSeconds), Interrupted: interrupted,
		Configuration: cfg.public(), FailureDiagnostics: runner.collector.Diagnostics(), metricSnapshot: snapshot,
	}
	finalEvent := eventRecord{
		Type: "final", Timestamp: finished.UTC(), ElapsedSeconds: summary.ElapsedSeconds,
		ActiveRPS: 0, metricSnapshot: snapshot,
	}
	if err := events.Write(finalEvent); err != nil {
		return summary, fmt.Errorf("write final event: %w", err)
	}
	select {
	case err := <-reporterError:
		return summary, err
	default:
	}
	return summary, nil
}

func evaluateStatus(snapshot metricSnapshot, interrupted bool, cfg loadConfig) string {
	if interrupted {
		return "INTERRUPTED"
	}
	if snapshot.ChecksumMismatches > 0 || snapshot.Issued == 0 || snapshot.Completed != snapshot.Issued {
		return "FAIL"
	}
	if snapshot.ErrorRate > cfg.MaxErrorRate || snapshot.DropRate > cfg.MaxDropRate {
		return "FAIL"
	}
	if snapshot.Errors > 0 || snapshot.Dropped > 0 {
		return "PASS_WITH_ERRORS"
	}
	return "PASS"
}

func rateAt(cfg loadConfig, elapsed time.Duration) float64 {
	if cfg.BurstEvery <= 0 || elapsed < cfg.BurstEvery {
		return cfg.RPS
	}
	sinceFirst := elapsed - cfg.BurstEvery
	if sinceFirst%cfg.BurstEvery < cfg.BurstDuration {
		return cfg.BurstRPS
	}
	return cfg.RPS
}

// plannedTransactions integrates the configured open-loop rate over the issue
// window. It is intentionally independent from the scheduler loop so final
// evidence can detect a load generator that exits early while still draining
// all work it happened to issue.
func plannedTransactions(cfg loadConfig) float64 {
	durationSeconds := cfg.Duration.Seconds()
	if cfg.BurstEvery <= 0 {
		return cfg.RPS * durationSeconds
	}
	var burstSeconds float64
	for start := cfg.BurstEvery; start < cfg.Duration; start += cfg.BurstEvery {
		remaining := cfg.Duration - start
		current := cfg.BurstDuration
		if remaining < current {
			current = remaining
		}
		burstSeconds += current.Seconds()
	}
	return cfg.RPS*(durationSeconds-burstSeconds) + cfg.BurstRPS*burstSeconds
}

func ratioFloat(numerator, denominator float64) float64 {
	if denominator <= 0 {
		return 0
	}
	return numerator / denominator
}

func arrivalInterval(rate float64) time.Duration {
	if !validRate(rate) {
		return 0
	}
	// Round upward so repeated sub-second intervals cannot accumulate a
	// negative truncation error and schedule one extra transaction at the
	// exclusive duration boundary (for example 30 rps for 3 seconds).
	interval := time.Duration(math.Ceil(float64(time.Second) / rate))
	if interval < time.Nanosecond {
		return time.Nanosecond
	}
	return interval
}

func (r *loadRunner) Execute(ctx context.Context, endpoint string, tenant tenantConfig, sequence uint64, payloadSize int64, hotKey bool) (result transactionResult) {
	started := time.Now()
	result = transactionResult{TenantID: tenant.ID}
	defer func() { result.Latency = time.Since(started) }()

	if hotKey {
		lock := r.hotKeyLocks[tenant.ID]
		select {
		case <-ctx.Done():
			result.addError("hot_key_wait_canceled")
			return result
		case <-lock:
			defer func() { lock <- struct{}{} }()
		}
	}

	objectName := fmt.Sprintf("storage-load/%s/%s/object-%020d.bin", r.config.RunID, tenant.objectComponent, sequence)
	if hotKey {
		objectName = fmt.Sprintf("storage-load/%s/%s/hot.bin", r.config.RunID, tenant.objectComponent)
	}
	putSucceeded := false
	verified := false
	defer func() {
		cleanupSucceeded := r.cleanupObject(ctx, endpoint, tenant, objectName, putSucceeded, verified, &result)
		result.CleanupFailure = !cleanupSucceeded
		result.Success = putSucceeded && verified && !result.ChecksumMismatch && len(result.Errors) == 0 && cleanupSucceeded
	}()

	oracle := newPayloadOracle(r.config.RunID+"\x00"+tenant.ID+"\x00"+objectName+"\x00"+strconv.FormatInt(payloadSize, 10), payloadSize)
	expected, err := oracle.expectedSHA256()
	if err != nil {
		result.addError("oracle_hash")
		return result
	}

	putStatus, uploaded, putErr, putBody, putTruncated := r.put(ctx, endpoint, tenant, objectName, oracle)
	result.UploadedBytes += uploaded
	result.addStatus("put", putStatus)
	result.addDiagnostic("put", tenant, endpoint, objectName, putStatus, putBody, putTruncated)
	putSucceeded = putErr == nil && isSuccess(putStatus)
	if putErr != nil {
		result.addError("put_transport")
	} else if !isSuccess(putStatus) {
		result.addError("put_status")
	}

	if putSucceeded {
		getStatus, downloaded, getErr, getBody, getTruncated := r.getAndVerify(ctx, endpoint, tenant, objectName, oracle, expected)
		result.DownloadedBytes += downloaded
		result.addStatus("get", getStatus)
		result.addDiagnostic("get", tenant, endpoint, objectName, getStatus, getBody, getTruncated)
		switch {
		case errors.Is(getErr, errOracleChecksum), errors.Is(getErr, errOracleSize):
			result.ChecksumMismatch = true
		case getErr != nil && getStatus == 0:
			result.addError("get_transport")
		case getErr != nil:
			result.addError("get_body")
		case !isSuccess(getStatus):
			result.addError("get_status")
		default:
			verified = true
		}
	}
	return result
}

type cleanupRetryPolicy struct {
	timeout      time.Duration
	maxAttempts  int
	initialDelay time.Duration
	maxDelay     time.Duration
}

func (c loadConfig) cleanupPolicy() cleanupRetryPolicy {
	policy := cleanupRetryPolicy{defaultCleanupTimeout, cleanupMaxAttempts, cleanupInitialDelay, cleanupMaxDelay}
	if c.CleanupTimeout > 0 {
		policy.timeout = c.CleanupTimeout
	}
	if c.cleanupPolicyOverride != nil {
		policy = *c.cleanupPolicyOverride
	}
	policy.timeout = min(max(policy.timeout, time.Nanosecond), defaultCleanupTimeout)
	policy.maxAttempts = min(max(policy.maxAttempts, 1), cleanupMaxAttempts)
	policy.maxDelay = min(max(policy.maxDelay, time.Nanosecond), cleanupMaxDelay)
	policy.initialDelay = min(max(policy.initialDelay, time.Nanosecond), policy.maxDelay)
	return policy
}

// Cleanup is idempotent for this transaction's object key. Only transient
// DELETE failures are retried; PUT and GET are never replayed. A detached,
// shared deadline bounds all attempts and backoff even after interruption.
func (r *loadRunner) cleanupObject(parent context.Context, endpoint string, tenant tenantConfig, objectName string, putSucceeded, verified bool, result *transactionResult) bool {
	policy := r.config.cleanupPolicy()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), policy.timeout)
	defer cancel()
	delay := policy.initialDelay
	hadRetryableFailure := false
	lastError := "cleanup_delete_deadline"
	for attempt := 1; attempt <= policy.maxAttempts; attempt++ {
		if ctx.Err() != nil {
			break
		}
		result.CleanupAttempts++
		if attempt > 1 {
			result.CleanupRetries++
		}
		status, err, body, truncated := r.delete(ctx, endpoint, tenant, objectName)
		result.addStatus("delete", status)
		// A missing object on the FIRST DELETE after a successful PUT remains
		// a failure. Only a previously verified GET plus an ambiguous/retryable
		// DELETE permits treating later absence as converged cleanup.
		absent := err == nil && isMissingCleanupObject(status, body, truncated)
		succeeded := err == nil && (isSuccess(status) ||
			(absent && (!putSucceeded || (verified && hadRetryableFailure))))
		retryable := retryableCleanupDelete(status, err)
		if err != nil || !isSuccess(status) || attempt > 1 {
			outcome := "permanent_failure"
			if succeeded {
				outcome = "converged"
			} else if retryable {
				outcome = "retryable_failure"
			}
			result.Diagnostics = append(result.Diagnostics, failureDiagnostic{
				ObservedAt: time.Now().UTC(), Attempt: attempt, Outcome: outcome,
				ErrorClass: cleanupErrorClass(err), Operation: "delete", TenantID: tenant.ID,
				Endpoint: endpoint, Object: objectName, Status: status, Body: body, Truncated: truncated,
			})
		}
		if succeeded {
			result.CleanupRecovered = attempt > 1
			return true
		}
		lastError = "cleanup_delete_status"
		if err != nil {
			lastError = "cleanup_delete_transport"
		}
		if !retryable || attempt == policy.maxAttempts || ctx.Err() != nil {
			break
		}
		hadRetryableFailure = true
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		delay = min(delay*2, policy.maxDelay)
	}
	result.addError(lastError)
	return false
}

func retryableCleanupDelete(status int, err error) bool {
	// A known authentication/validation response is terminal even when its
	// body read also failed. Never turn HTTP 400 AccessDenied into a retry.
	if status != 0 && !isSuccess(status) {
		return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests ||
			(status >= http.StatusInternalServerError && status <= 599)
	}
	return err != nil
}

func cleanupErrorClass(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "transport"
	}
}

// A failed PUT may leave no object. Native-compatible REST reports that as
// HTTP 400 with a structured 404/NoSuchKey envelope rather than HTTP 404.
// Recognize only that exact semantic pair. The caller must still distinguish
// a failed PUT or ambiguous cleanup from data unexpectedly missing after PUT.
func isMissingCleanupObject(status int, body string, truncated bool) bool {
	if status == http.StatusNotFound {
		return true
	}
	if status != http.StatusBadRequest || truncated {
		return false
	}
	var response struct {
		StatusCode string `json:"statusCode"`
		Code       string `json:"code"`
	}
	return json.Unmarshal([]byte(body), &response) == nil &&
		response.StatusCode == "404" && response.Code == "NoSuchKey"
}

func (r *loadRunner) put(ctx context.Context, endpoint string, tenant tenantConfig, objectName string, oracle payloadOracle) (int, int64, error, string, bool) {
	counter := &countingReader{reader: oracle.Reader()}
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, objectURL(endpoint, false, tenant.Bucket, objectName), counter)
	if err != nil {
		return 0, 0, err, "", false
	}
	request.ContentLength = oracle.size
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("x-upsert", "true")
	setTenantHeaders(request, tenant)
	response, err := r.client.Do(request)
	if err != nil {
		return 0, counter.count, err, "", false
	}
	defer response.Body.Close()
	if isSuccess(response.StatusCode) {
		_, copyErr := io.Copy(io.Discard, response.Body)
		return response.StatusCode, counter.count, copyErr, "", false
	}
	body, truncated, readErr := readFailureBody(response.Body)
	return response.StatusCode, counter.count, readErr, body, truncated
}

func (r *loadRunner) getAndVerify(ctx context.Context, endpoint string, tenant tenantConfig, objectName string, oracle payloadOracle, expected [sha256.Size]byte) (int, int64, error, string, bool) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, objectURL(endpoint, true, tenant.Bucket, objectName), nil)
	if err != nil {
		return 0, 0, err, "", false
	}
	setTenantHeaders(request, tenant)
	response, err := r.client.Do(request)
	if err != nil {
		return 0, 0, err, "", false
	}
	defer response.Body.Close()
	if !isSuccess(response.StatusCode) {
		body, truncated, readErr := readFailureBody(response.Body)
		return response.StatusCode, 0, readErr, body, truncated
	}
	read, verifyErr := oracle.Verify(response.Body, expected)
	return response.StatusCode, read, verifyErr, "", false
}

func (r *loadRunner) delete(ctx context.Context, endpoint string, tenant tenantConfig, objectName string) (int, error, string, bool) {
	request, err := http.NewRequestWithContext(ctx, http.MethodDelete, objectURL(endpoint, false, tenant.Bucket, objectName), nil)
	if err != nil {
		return 0, err, "", false
	}
	setTenantHeaders(request, tenant)
	response, err := r.client.Do(request)
	if err != nil {
		return 0, err, "", false
	}
	defer response.Body.Close()
	if isSuccess(response.StatusCode) {
		_, copyErr := io.Copy(io.Discard, response.Body)
		return response.StatusCode, copyErr, "", false
	}
	body, truncated, readErr := readFailureBody(response.Body)
	return response.StatusCode, readErr, body, truncated
}

func readFailureBody(body io.Reader) (string, bool, error) {
	data, err := io.ReadAll(io.LimitReader(body, maxErrorBodyBytes+1))
	truncated := len(data) > maxErrorBodyBytes
	if truncated {
		data = data[:maxErrorBodyBytes]
	}
	return string(data), truncated, err
}

func objectURL(endpoint string, authenticated bool, bucket, objectName string) string {
	prefix := "/object/"
	if authenticated {
		prefix = "/object/authenticated/"
	}
	return endpoint + prefix + url.PathEscape(bucket) + "/" + escapeObjectName(objectName)
}

func escapeObjectName(name string) string {
	segments := strings.Split(name, "/")
	for index := range segments {
		segments[index] = url.PathEscape(segments[index])
	}
	return strings.Join(segments, "/")
}

func setTenantHeaders(request *http.Request, tenant tenantConfig) {
	request.Header.Set("Authorization", tenant.authorizationHeader())
	if tenant.APIKey != "" {
		request.Header.Set("apikey", tenant.APIKey)
	}
	if host := tenant.forwardedHost(); host != "" {
		request.Header.Set("X-Forwarded-Host", host)
	}
	request.Header.Set("User-Agent", "go-storage-load/1")
}

func isSuccess(status int) bool {
	return status >= 200 && status < 300
}
