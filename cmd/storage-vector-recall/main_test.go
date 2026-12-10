package main

import (
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestParseFlagsReadsPrivateTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service-token")
	if err := os.WriteFile(path, []byte("token-from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := parseFlags([]string{"--base-url", "http://127.0.0.1:5000", "--token-file", path}, io.Discard)
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if cfg.Token != "token-from-file" {
		t.Fatalf("token = %q", cfg.Token)
	}
	if cfg.P5Threshold != defaultP5Threshold {
		t.Fatalf("p5 threshold = %v, want %v", cfg.P5Threshold, defaultP5Threshold)
	}
}

func TestParseFlagsRejectsTokenSourceAmbiguityAndPublicFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service-token")
	if err := os.WriteFile(path, []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "neither", args: []string{"--base-url", "http://127.0.0.1:5000"}, want: "exactly one"},
		{name: "both", args: []string{"--base-url", "http://127.0.0.1:5000", "--token", "secret", "--token-file", path}, want: "exactly one"},
		{name: "public file", args: []string{"--base-url", "http://127.0.0.1:5000", "--token-file", path}, want: "permissions"},
		{name: "invalid p5 threshold", args: []string{"--base-url", "http://127.0.0.1:5000", "--token", "secret", "--p5-threshold", "1.1"}, want: "--p5-threshold"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseFlags(test.args, io.Discard)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want substring %q", err, test.want)
			}
		})
	}
}

func TestValidateRecallThresholdsIncludesPerQueryTail(t *testing.T) {
	tests := []struct {
		name      string
		aggregate float64
		p5        float64
		want      string
	}{
		{name: "pass", aggregate: 0.95, p5: 0.80},
		{name: "aggregate failure", aggregate: 0.949, p5: 1, want: "recall@10"},
		{name: "p5 failure despite passing aggregate", aggregate: 0.99, p5: 0.70, want: "per-query recall@10 p5"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateRecallThresholds(test.aggregate, test.p5, 0.95, 0.80)
			if test.want == "" && err != nil {
				t.Fatalf("validateRecallThresholds() error = %v", err)
			}
			if test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
				t.Fatalf("validateRecallThresholds() error = %v, want substring %q", err, test.want)
			}
		})
	}
}

func TestExactTopKCosineAndStableTieBreak(t *testing.T) {
	vectors := []vectorRecord{
		{Key: "z", Values: []float64{1, 0}, Norm: 1},
		{Key: "a", Values: []float64{1, 0}, Norm: 1},
		{Key: "near", Values: []float64{0.8, 0.2}, Norm: math.Sqrt(0.68)},
		{Key: "far", Values: []float64{0, 1}, Norm: 1},
	}
	got := exactTopK([]float64{1, 0}, vectors, 3)
	want := []string{"a", "z", "near"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("exactTopK() = %v, want %v", got, want)
	}
}

func TestPercentileNearestRank(t *testing.T) {
	values := []float64{5, 1, 4, 2, 3}
	tests := []struct {
		name        string
		probability float64
		want        float64
	}{
		{name: "minimum", probability: 0, want: 1},
		{name: "p05", probability: 0.05, want: 1},
		{name: "p50", probability: 0.50, want: 3},
		{name: "p95", probability: 0.95, want: 5},
		{name: "maximum", probability: 1, want: 5},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := percentile(values, test.probability); got != test.want {
				t.Fatalf("percentile(%v, %v) = %v, want %v", values, test.probability, got, test.want)
			}
		})
	}
	if got := percentile(nil, 0.50); got != 0 {
		t.Fatalf("percentile(nil, 0.50) = %v, want 0", got)
	}
}
