package main

import (
	"bytes"
	"container/heap"
	"context"
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	reportSchemaVersion = 1
	datasetSeed         = int64(20261009)
	queryTopK           = 10
	defaultP5Threshold  = 0.80
	maxPutVectors       = 500
	// The public Vector endpoint has a 20 MiB body limit. Keep one MiB of
	// headroom for envelope and number-encoding variation.
	maxPutBodyBytes  = 19 << 20
	maxResponseBytes = 1 << 20
)

type config struct {
	BaseURL       string
	Token         string
	TokenFile     string
	ForwardedHost string
	N             int
	Dimension     int
	Queries       int
	Threshold     float64
	P5Threshold   float64
	Output        string
	DatabaseURL   string
	TenantID      string
}

type report struct {
	SchemaVersion    int            `json:"schema_version"`
	StartedAt        time.Time      `json:"started_at"`
	FinishedAt       time.Time      `json:"finished_at"`
	BaseURL          string         `json:"base_url"`
	ForwardedHost    string         `json:"forwarded_host,omitempty"`
	Seed             int64          `json:"seed"`
	N                int            `json:"n"`
	Dimension        int            `json:"dimension"`
	Queries          int            `json:"queries"`
	TopK             int            `json:"top_k"`
	Threshold        float64        `json:"threshold"`
	P5Threshold      float64        `json:"per_query_recall_p5_threshold"`
	Bucket           string         `json:"bucket"`
	Index            string         `json:"index"`
	PutBatches       int            `json:"put_batches"`
	PutDurationMS    float64        `json:"put_duration_ms"`
	RecallAt10       float64        `json:"recall_at_10"`
	Completeness     float64        `json:"completeness"`
	PerQueryRecallP5 float64        `json:"per_query_recall_p5"`
	QueryLatencyMS   latencySummary `json:"query_latency_ms"`
	HNSWPlanVerified bool           `json:"hnsw_plan_verified"`
	HNSWIndex        string         `json:"hnsw_index,omitempty"`
	HNSWScansBefore  int64          `json:"hnsw_index_scans_before"`
	HNSWScansAfter   int64          `json:"hnsw_index_scans_after"`
	HNSWScanDelta    int64          `json:"hnsw_index_scan_delta"`
	DistancesChecked int            `json:"distances_checked"`
	DistanceOrdered  bool           `json:"distance_order_verified"`
	MaxDistanceError float64        `json:"max_distance_abs_error"`
	Passed           bool           `json:"passed"`
	Cleanup          cleanupReport  `json:"cleanup"`
	Error            string         `json:"error,omitempty"`
}

type latencySummary struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
}

type cleanupReport struct {
	DeleteIndex  string   `json:"delete_index"`
	DeleteBucket string   `json:"delete_bucket"`
	Errors       []string `json:"errors,omitempty"`
}

type vectorRecord struct {
	Key    string
	Values []float64
	Norm   float64
}

type vectorInput struct {
	Key  string     `json:"key"`
	Data vectorData `json:"data"`
}

type vectorData struct {
	Float32 []float64 `json:"float32"`
}

type putVectorsRequest struct {
	VectorBucketName string        `json:"vectorBucketName"`
	IndexName        string        `json:"indexName"`
	Vectors          []vectorInput `json:"vectors"`
}

type queryVectorsRequest struct {
	VectorBucketName string     `json:"vectorBucketName"`
	IndexName        string     `json:"indexName"`
	QueryVector      vectorData `json:"queryVector"`
	TopK             int        `json:"topK"`
	ReturnDistance   bool       `json:"returnDistance"`
}

type queryVectorsResponse struct {
	DistanceMetric string              `json:"distanceMetric"`
	Vectors        []queryVectorResult `json:"vectors"`
}

type queryVectorResult struct {
	Key      string   `json:"key"`
	Distance *float64 `json:"distance,omitempty"`
}

type vectorClient struct {
	baseURL       string
	token         string
	forwardedHost string
	http          *http.Client
}

type apiError struct {
	Operation  string
	StatusCode int
	Body       string
}

func (e *apiError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("%s returned HTTP %d", e.Operation, e.StatusCode)
	}
	return fmt.Sprintf("%s returned HTTP %d: %s", e.Operation, e.StatusCode, e.Body)
}

func main() {
	os.Exit(realMain(os.Args[1:], os.Stdout, os.Stderr))
}

func realMain(args []string, stdout, stderr io.Writer) int {
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		return 2
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	result, runErr := run(ctx, cfg)
	if runErr != nil {
		result.Error = runErr.Error()
		result.Passed = false
	}
	if err := writeReport(cfg.Output, stdout, result); err != nil {
		fmt.Fprintf(stderr, "write report: %v\n", err)
		return 2
	}
	if runErr != nil {
		fmt.Fprintf(stderr, "storage-vector-recall: %v\n", runErr)
		return 1
	}
	return 0
}

func parseFlags(args []string, stderr io.Writer) (config, error) {
	var cfg config
	flags := flag.NewFlagSet("storage-vector-recall", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&cfg.BaseURL, "base-url", "", "Storage API base URL (required)")
	flags.StringVar(&cfg.Token, "token", "", "service-role bearer token (required)")
	flags.StringVar(&cfg.TokenFile, "token-file", "", "0600 regular file containing the service-role bearer token")
	flags.StringVar(&cfg.ForwardedHost, "forwarded-host", "", "optional X-Forwarded-Host tenant route")
	flags.IntVar(&cfg.N, "n", 5000, "number of vectors")
	flags.IntVar(&cfg.Dimension, "d", 128, "vector dimension")
	flags.IntVar(&cfg.Queries, "q", 200, "number of measured queries")
	flags.Float64Var(&cfg.Threshold, "threshold", 0.95, "minimum aggregate recall@10")
	flags.Float64Var(&cfg.P5Threshold, "p5-threshold", defaultP5Threshold, "minimum per-query recall@10 p5")
	flags.StringVar(&cfg.Output, "output", "-", "JSON output path, or - for stdout")
	flags.StringVar(&cfg.DatabaseURL, "database-url", "", "optional pgvector physical database URL used to require an HNSW query plan")
	flags.StringVar(&cfg.TenantID, "tenant-id", "", "physical pgvector tenant id; required with --database-url")
	if err := flags.Parse(args); err != nil {
		return config{}, err
	}
	if flags.NArg() != 0 {
		return config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	if strings.TrimSpace(cfg.BaseURL) == "" {
		return config{}, errors.New("--base-url is required")
	}
	tokenProvided := strings.TrimSpace(cfg.Token) != ""
	tokenFileProvided := strings.TrimSpace(cfg.TokenFile) != ""
	if tokenProvided == tokenFileProvided {
		return config{}, errors.New("exactly one of --token or --token-file is required")
	}
	if tokenFileProvided {
		token, err := readTokenFile(cfg.TokenFile)
		if err != nil {
			return config{}, fmt.Errorf("--token-file: %w", err)
		}
		cfg.Token = token
	}
	if cfg.N < queryTopK {
		return config{}, fmt.Errorf("--n must be at least %d", queryTopK)
	}
	if cfg.Dimension < 1 || cfg.Dimension > 4096 {
		return config{}, errors.New("--d must be between 1 and 4096")
	}
	if cfg.Queries < 1 {
		return config{}, errors.New("--q must be positive")
	}
	if math.IsNaN(cfg.Threshold) || cfg.Threshold < 0 || cfg.Threshold > 1 {
		return config{}, errors.New("--threshold must be between 0 and 1")
	}
	if math.IsNaN(cfg.P5Threshold) || cfg.P5Threshold < 0 || cfg.P5Threshold > 1 {
		return config{}, errors.New("--p5-threshold must be between 0 and 1")
	}
	if strings.TrimSpace(cfg.Output) == "" {
		return config{}, errors.New("--output must not be empty")
	}
	if strings.TrimSpace(cfg.DatabaseURL) != "" && strings.TrimSpace(cfg.TenantID) == "" {
		return config{}, errors.New("--tenant-id is required with --database-url")
	}
	return cfg, nil
}

func readTokenFile(path string) (string, error) {
	path = strings.TrimSpace(path)
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("must name a regular file")
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("permissions must not grant group or other access (found %04o)", info.Mode().Perm())
	}
	if info.Size() <= 0 || info.Size() > 64<<10 {
		return "", errors.New("size must be between 1 byte and 64 KiB")
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(content))
	if token == "" {
		return "", errors.New("file contains an empty token")
	}
	if strings.ContainsRune(token, '\x00') {
		return "", errors.New("file contains a NUL byte")
	}
	return token, nil
}

func run(ctx context.Context, cfg config) (result report, retErr error) {
	client, err := newVectorClient(cfg)
	if err != nil {
		return report{}, err
	}
	resourceSuffix, err := randomSuffix()
	if err != nil {
		return report{}, fmt.Errorf("generate resource name: %w", err)
	}
	bucket := "recall-" + resourceSuffix
	index := "idx-" + resourceSuffix
	result = report{
		SchemaVersion: reportSchemaVersion,
		StartedAt:     time.Now().UTC(),
		BaseURL:       client.baseURL,
		ForwardedHost: cfg.ForwardedHost,
		Seed:          datasetSeed,
		N:             cfg.N,
		Dimension:     cfg.Dimension,
		Queries:       cfg.Queries,
		TopK:          queryTopK,
		Threshold:     cfg.Threshold,
		P5Threshold:   cfg.P5Threshold,
		Bucket:        bucket,
		Index:         index,
		Cleanup: cleanupReport{
			DeleteIndex:  "not_needed",
			DeleteBucket: "not_needed",
		},
	}

	bucketMayExist := false
	indexMayExist := false
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		var cleanupErr error
		if indexMayExist {
			err := client.post(cleanupCtx, "/vector/DeleteIndex", map[string]any{
				"vectorBucketName": bucket,
				"indexName":        index,
			}, nil)
			result.Cleanup.DeleteIndex = cleanupOutcome(err)
			if err != nil && !isNotFound(err) {
				message := "delete index: " + err.Error()
				result.Cleanup.Errors = append(result.Cleanup.Errors, message)
				cleanupErr = errors.Join(cleanupErr, errors.New(message))
			}
		}
		if bucketMayExist {
			err := client.post(cleanupCtx, "/vector/DeleteVectorBucket", map[string]any{
				"vectorBucketName": bucket,
			}, nil)
			result.Cleanup.DeleteBucket = cleanupOutcome(err)
			if err != nil && !isNotFound(err) {
				message := "delete bucket: " + err.Error()
				result.Cleanup.Errors = append(result.Cleanup.Errors, message)
				cleanupErr = errors.Join(cleanupErr, errors.New(message))
			}
		}
		if cleanupErr != nil {
			result.Passed = false
			retErr = errors.Join(retErr, cleanupErr)
		}
		result.FinishedAt = time.Now().UTC()
	}()

	createBucketErr := client.post(ctx, "/vector/CreateVectorBucket", map[string]any{
		"vectorBucketName": bucket,
	}, nil)
	bucketMayExist = operationMayHaveCommitted(createBucketErr)
	if createBucketErr != nil {
		return result, fmt.Errorf("create vector bucket: %w", createBucketErr)
	}

	createIndexErr := client.post(ctx, "/vector/CreateIndex", map[string]any{
		"vectorBucketName": bucket,
		"indexName":        index,
		"dataType":         "float32",
		"dimension":        cfg.Dimension,
		"distanceMetric":   "cosine",
	}, nil)
	indexMayExist = operationMayHaveCommitted(createIndexErr)
	if createIndexErr != nil {
		return result, fmt.Errorf("create vector index: %w", createIndexErr)
	}

	vectors, queries := generateDataset(cfg.N, cfg.Dimension, cfg.Queries, datasetSeed)
	vectorsByKey := make(map[string]vectorRecord, len(vectors))
	for _, vector := range vectors {
		vectorsByKey[vector.Key] = vector
	}
	putStarted := time.Now()
	putBatches, err := putDataset(ctx, client, bucket, index, vectors)
	result.PutDurationMS = durationMS(time.Since(putStarted))
	result.PutBatches = putBatches
	if err != nil {
		return result, err
	}
	if strings.TrimSpace(cfg.DatabaseURL) != "" {
		verified, indexName, err := verifyHNSWPlan(ctx, cfg.DatabaseURL, cfg.TenantID, bucket, index, queries[0])
		result.HNSWPlanVerified = verified
		result.HNSWIndex = indexName
		if err != nil {
			return result, fmt.Errorf("verify HNSW query plan: %w", err)
		}
		if !verified {
			return result, errors.New("nearest-neighbor query plan did not use the generated HNSW index")
		}
		result.HNSWScansBefore, err = readHNSWIndexScans(ctx, cfg.DatabaseURL, indexName)
		if err != nil {
			return result, fmt.Errorf("read initial HNSW index scan count: %w", err)
		}
	}

	latencies := make([]float64, 0, len(queries))
	queryRecalls := make([]float64, 0, len(queries))
	totalHits := 0
	totalExpected := 0
	totalReturned := 0
	result.DistanceOrdered = true
	for queryIndex, query := range queries {
		var response queryVectorsResponse
		started := time.Now()
		err := client.post(ctx, "/vector/QueryVectors", queryVectorsRequest{
			VectorBucketName: bucket,
			IndexName:        index,
			QueryVector:      vectorData{Float32: query},
			TopK:             queryTopK,
			ReturnDistance:   true,
		}, &response)
		latencies = append(latencies, durationMS(time.Since(started)))
		if err != nil {
			return result, fmt.Errorf("query %d: %w", queryIndex, err)
		}
		if response.DistanceMetric != "cosine" {
			return result, fmt.Errorf("query %d returned distanceMetric %q, want cosine", queryIndex, response.DistanceMetric)
		}
		if len(response.Vectors) != queryTopK {
			return result, fmt.Errorf("query %d returned %d vectors, want exactly %d", queryIndex, len(response.Vectors), queryTopK)
		}

		exact := exactTopK(query, vectors, queryTopK)
		exactSet := make(map[string]struct{}, len(exact))
		for _, key := range exact {
			exactSet[key] = struct{}{}
		}
		seen := make(map[string]struct{}, len(response.Vectors))
		hits := 0
		previousDistance := -math.MaxFloat64
		previousKey := ""
		for _, item := range response.Vectors {
			if _, duplicate := seen[item.Key]; duplicate {
				return result, fmt.Errorf("query %d returned duplicate key %q", queryIndex, item.Key)
			}
			seen[item.Key] = struct{}{}
			vector, found := vectorsByKey[item.Key]
			if !found {
				return result, fmt.Errorf("query %d returned unknown key %q", queryIndex, item.Key)
			}
			if item.Distance == nil || math.IsNaN(*item.Distance) || math.IsInf(*item.Distance, 0) {
				return result, fmt.Errorf("query %d key %q returned a missing or non-finite distance", queryIndex, item.Key)
			}
			if *item.Distance+1e-12 < previousDistance {
				result.DistanceOrdered = false
				return result, fmt.Errorf(
					"query %d distances are not sorted ascending: %q=%.17g before %q=%.17g",
					queryIndex, previousKey, previousDistance, item.Key, *item.Distance,
				)
			}
			if previousKey != "" && *item.Distance == previousDistance && item.Key < previousKey {
				result.DistanceOrdered = false
				return result, fmt.Errorf(
					"query %d equal-distance keys are not sorted ascending: %q before %q at %.17g",
					queryIndex, previousKey, item.Key, *item.Distance,
				)
			}
			previousDistance = *item.Distance
			previousKey = item.Key
			expectedDistance := cosineDistance(query, vector)
			distanceError := math.Abs(*item.Distance - expectedDistance)
			if distanceError > result.MaxDistanceError {
				result.MaxDistanceError = distanceError
			}
			if distanceError > 0.005 {
				return result, fmt.Errorf("query %d key %q distance error %.6f exceeds 0.005", queryIndex, item.Key, distanceError)
			}
			result.DistancesChecked++
			if _, found := exactSet[item.Key]; found {
				hits++
			}
		}
		denominator := len(exact)
		queryRecall := 1.0
		if denominator > 0 {
			queryRecall = float64(hits) / float64(denominator)
		}
		queryRecalls = append(queryRecalls, queryRecall)
		totalHits += hits
		totalExpected += denominator
		totalReturned += min(len(seen), denominator)
	}
	if strings.TrimSpace(cfg.DatabaseURL) != "" {
		minimum := result.HNSWScansBefore + int64(cfg.Queries)
		result.HNSWScansAfter, err = waitForHNSWIndexScans(ctx, cfg.DatabaseURL, result.HNSWIndex, minimum, 15*time.Second)
		if err != nil {
			return result, fmt.Errorf("verify API HNSW index scans: %w", err)
		}
		result.HNSWScanDelta = result.HNSWScansAfter - result.HNSWScansBefore
		if result.HNSWScanDelta < int64(cfg.Queries) {
			return result, fmt.Errorf("HNSW index scan delta %d is below query count %d", result.HNSWScanDelta, cfg.Queries)
		}
	}

	if totalExpected == 0 {
		return result, errors.New("exact oracle returned no expected neighbors")
	}
	result.RecallAt10 = float64(totalHits) / float64(totalExpected)
	result.Completeness = float64(totalReturned) / float64(totalExpected)
	result.PerQueryRecallP5 = percentile(queryRecalls, 0.05)
	result.QueryLatencyMS = latencySummary{
		P50: percentile(latencies, 0.50),
		P95: percentile(latencies, 0.95),
		P99: percentile(latencies, 0.99),
	}
	recallErr := validateRecallThresholds(result.RecallAt10, result.PerQueryRecallP5, cfg.Threshold, cfg.P5Threshold)
	result.Passed = recallErr == nil && result.Completeness == 1 &&
		result.DistanceOrdered && result.DistancesChecked == cfg.Queries*queryTopK &&
		result.MaxDistanceError <= 0.005
	if recallErr != nil {
		return result, recallErr
	}
	if !result.Passed {
		return result, errors.New("vector completeness or distance validation did not pass")
	}
	return result, nil
}

func validateRecallThresholds(aggregate, p5, aggregateThreshold, p5Threshold float64) error {
	if aggregate < aggregateThreshold {
		return fmt.Errorf("recall@10 %.6f is below threshold %.6f", aggregate, aggregateThreshold)
	}
	if p5 < p5Threshold {
		return fmt.Errorf("per-query recall@10 p5 %.6f is below threshold %.6f", p5, p5Threshold)
	}
	return nil
}

func verifyHNSWPlan(ctx context.Context, databaseURL, tenantID, bucket, index string, query []float64) (bool, string, error) {
	conn, err := pgx.Connect(ctx, strings.TrimSpace(databaseURL))
	if err != nil {
		return false, "", err
	}
	defer conn.Close(context.Background())
	digest := sha256.Sum256([]byte("pgvector__" + bucket + "\x00" + tenantID + "-" + index))
	tableName := "vector_" + hex.EncodeToString(digest[:12])
	indexName := tableName + "_hnsw"
	table := pgx.Identifier{"storage_vectors", tableName}.Sanitize()
	if _, err := conn.Exec(ctx, "analyze "+table); err != nil {
		return false, indexName, err
	}
	values := make([]string, len(query))
	for i, value := range query {
		values[i] = strconv.FormatFloat(value, 'g', -1, 64)
	}
	var plan []byte
	explain := "explain (format json) select key from " + table +
		" order by embedding <=> $1::public.halfvec limit 10"
	if err := conn.QueryRow(ctx, explain, "["+strings.Join(values, ",")+"]").Scan(&plan); err != nil {
		return false, indexName, err
	}
	usesIndex := bytes.Contains(plan, []byte(`"Index Name": "`+indexName+`"`)) &&
		bytes.Contains(plan, []byte(`"Node Type": "Index Scan"`))
	return usesIndex, indexName, nil
}

func readHNSWIndexScans(ctx context.Context, databaseURL, indexName string) (int64, error) {
	conn, err := pgx.Connect(ctx, strings.TrimSpace(databaseURL))
	if err != nil {
		return 0, err
	}
	defer conn.Close(context.Background())
	var scans int64
	if err := conn.QueryRow(ctx, `select idx_scan from pg_stat_user_indexes
		where schemaname='storage_vectors' and indexrelname=$1`, indexName).Scan(&scans); err != nil {
		return 0, err
	}
	return scans, nil
}

func waitForHNSWIndexScans(
	ctx context.Context,
	databaseURL, indexName string,
	minimum int64,
	timeout time.Duration,
) (int64, error) {
	deadline := time.Now().Add(timeout)
	var last int64
	for {
		var err error
		last, err = readHNSWIndexScans(ctx, databaseURL, indexName)
		if err != nil {
			return last, err
		}
		if last >= minimum {
			return last, nil
		}
		if !time.Now().Before(deadline) {
			return last, fmt.Errorf("index %s reached %d scans, want at least %d", indexName, last, minimum)
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return last, ctx.Err()
		case <-timer.C:
		}
	}
}

func cosineDistance(query []float64, vector vectorRecord) float64 {
	queryNorm := vectorNorm(query)
	if queryNorm == 0 || vector.Norm == 0 || len(query) != len(vector.Values) {
		return math.Inf(1)
	}
	var dot float64
	for index, value := range query {
		dot += value * vector.Values[index]
	}
	return 1 - dot/(queryNorm*vector.Norm)
}

func newVectorClient(cfg config) (*vectorClient, error) {
	raw := strings.TrimSpace(cfg.BaseURL)
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse --base-url: %w", err)
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.Fragment != "" || parsed.RawQuery != "" {
		return nil, errors.New("--base-url must be an absolute http(s) URL without query or fragment")
	}
	token := strings.TrimSpace(cfg.Token)
	if !strings.HasPrefix(strings.ToLower(token), "bearer ") {
		token = "Bearer " + token
	}
	return &vectorClient{
		baseURL:       strings.TrimRight(parsed.String(), "/"),
		token:         token,
		forwardedHost: strings.TrimSpace(cfg.ForwardedHost),
		http:          &http.Client{Timeout: 2 * time.Minute},
	}, nil
}

func (c *vectorClient) post(ctx context.Context, route string, input, output any) error {
	payload, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("encode %s request: %w", route, err)
	}
	return c.postPayload(ctx, route, payload, output)
}

func (c *vectorClient) postPayload(ctx context.Context, route string, payload []byte, output any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+route, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create %s request: %w", route, err)
	}
	request.Header.Set("Authorization", c.token)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	if c.forwardedHost != "" {
		request.Header.Set("X-Forwarded-Host", c.forwardedHost)
	}
	response, err := c.http.Do(request)
	if err != nil {
		return fmt.Errorf("POST %s: %w", route, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read %s response: %w", route, err)
	}
	if len(body) > maxResponseBytes {
		return fmt.Errorf("%s response exceeds %d bytes", route, maxResponseBytes)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return &apiError{Operation: route, StatusCode: response.StatusCode, Body: strings.TrimSpace(string(body))}
	}
	if output == nil {
		return nil
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return fmt.Errorf("%s returned an empty response", route)
	}
	if err := json.Unmarshal(body, output); err != nil {
		return fmt.Errorf("decode %s response: %w", route, err)
	}
	return nil
}

func putDataset(ctx context.Context, client *vectorClient, bucket, index string, vectors []vectorRecord) (int, error) {
	batches := 0
	for start := 0; start < len(vectors); {
		end := min(start+maxPutVectors, len(vectors))
		var payload []byte
		for {
			items := make([]vectorInput, end-start)
			for i := start; i < end; i++ {
				items[i-start] = vectorInput{Key: vectors[i].Key, Data: vectorData{Float32: vectors[i].Values}}
			}
			var err error
			payload, err = json.Marshal(putVectorsRequest{
				VectorBucketName: bucket,
				IndexName:        index,
				Vectors:          items,
			})
			if err != nil {
				return batches, fmt.Errorf("encode PutVectors batch: %w", err)
			}
			if len(payload) <= maxPutBodyBytes {
				break
			}
			if end-start == 1 {
				return batches, fmt.Errorf("one vector produces a %d-byte PutVectors request, above the %d-byte safety limit", len(payload), maxPutBodyBytes)
			}
			end = start + (end-start)/2
		}
		if err := client.postPayload(ctx, "/vector/PutVectors", payload, nil); err != nil {
			return batches, fmt.Errorf("put vectors [%d,%d): %w", start, end, err)
		}
		batches++
		start = end
	}
	return batches, nil
}

func generateDataset(n, dimension, queryCount int, seed int64) ([]vectorRecord, [][]float64) {
	rng := rand.New(rand.NewSource(seed))
	vectors := make([]vectorRecord, n)
	for i := range vectors {
		values := randomUnitVector(rng, dimension)
		vectors[i] = vectorRecord{
			Key:    fmt.Sprintf("v-%08d", i),
			Values: values,
			Norm:   vectorNorm(values),
		}
	}
	queries := make([][]float64, queryCount)
	noiseScale := 0.05 / math.Sqrt(float64(dimension))
	for i := range queries {
		source := vectors[rng.Intn(len(vectors))].Values
		query := make([]float64, dimension)
		for j := range query {
			query[j] = source[j] + noiseScale*rng.NormFloat64()
		}
		normalize(query)
		queries[i] = query
	}
	return vectors, queries
}

func randomUnitVector(rng *rand.Rand, dimension int) []float64 {
	values := make([]float64, dimension)
	for i := range values {
		values[i] = rng.NormFloat64()
	}
	normalize(values)
	return values
}

func normalize(values []float64) {
	norm := vectorNorm(values)
	if norm == 0 {
		if len(values) > 0 {
			values[0] = 1
		}
		return
	}
	for i := range values {
		values[i] /= norm
	}
}

func vectorNorm(values []float64) float64 {
	var sum float64
	for _, value := range values {
		sum += value * value
	}
	return math.Sqrt(sum)
}

type neighbor struct {
	key      string
	distance float64
}

// neighborMaxHeap keeps the worst retained candidate at the root.
type neighborMaxHeap []neighbor

func (h neighborMaxHeap) Len() int { return len(h) }
func (h neighborMaxHeap) Less(i, j int) bool {
	if h[i].distance == h[j].distance {
		return h[i].key > h[j].key
	}
	return h[i].distance > h[j].distance
}
func (h neighborMaxHeap) Swap(i, j int)   { h[i], h[j] = h[j], h[i] }
func (h *neighborMaxHeap) Push(value any) { *h = append(*h, value.(neighbor)) }
func (h *neighborMaxHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

func exactTopK(query []float64, vectors []vectorRecord, k int) []string {
	if k <= 0 || len(query) == 0 || len(vectors) == 0 {
		return nil
	}
	queryNorm := vectorNorm(query)
	if queryNorm == 0 {
		return nil
	}
	if k > len(vectors) {
		k = len(vectors)
	}
	best := make(neighborMaxHeap, 0, k)
	heap.Init(&best)
	for _, vector := range vectors {
		if len(vector.Values) != len(query) || vector.Norm == 0 {
			continue
		}
		var dot float64
		for i, value := range vector.Values {
			dot += query[i] * value
		}
		candidate := neighbor{key: vector.Key, distance: 1 - dot/(queryNorm*vector.Norm)}
		if best.Len() < k {
			heap.Push(&best, candidate)
			continue
		}
		if neighborBetter(candidate, best[0]) {
			best[0] = candidate
			heap.Fix(&best, 0)
		}
	}
	sort.Slice(best, func(i, j int) bool { return neighborBetter(best[i], best[j]) })
	keys := make([]string, len(best))
	for i := range best {
		keys[i] = best[i].key
	}
	return keys
}

func neighborBetter(left, right neighbor) bool {
	if left.distance == right.distance {
		return left.key < right.key
	}
	return left.distance < right.distance
}

// percentile returns an observed value using the nearest-rank definition.
func percentile(values []float64, probability float64) float64 {
	if len(values) == 0 {
		return 0
	}
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	if probability <= 0 {
		return ordered[0]
	}
	if probability >= 1 {
		return ordered[len(ordered)-1]
	}
	rank := int(math.Ceil(probability*float64(len(ordered)))) - 1
	if rank < 0 {
		rank = 0
	}
	if rank >= len(ordered) {
		rank = len(ordered) - 1
	}
	return ordered[rank]
}

func operationMayHaveCommitted(err error) bool {
	if err == nil {
		return true
	}
	var responseErr *apiError
	if errors.As(err, &responseErr) && responseErr.StatusCode >= 400 && responseErr.StatusCode < 500 {
		return false
	}
	return true
}

func cleanupOutcome(err error) string {
	if err == nil {
		return "deleted"
	}
	if isNotFound(err) {
		return "not_found"
	}
	return "failed"
}

func isNotFound(err error) bool {
	var responseErr *apiError
	return errors.As(err, &responseErr) && responseErr.StatusCode == http.StatusNotFound
}

func randomSuffix() (string, error) {
	value := make([]byte, 12)
	if _, err := crand.Read(value); err != nil {
		return "", err
	}
	return hex.EncodeToString(value), nil
}

func durationMS(value time.Duration) float64 {
	return float64(value) / float64(time.Millisecond)
}

func writeReport(output string, stdout io.Writer, result report) error {
	payload, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	payload = append(payload, '\n')
	if output == "-" {
		_, err = stdout.Write(payload)
		return err
	}
	return os.WriteFile(output, payload, 0o644)
}
