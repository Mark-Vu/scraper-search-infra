package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds all runtime configuration sourced from environment variables.
// Defaults are tuned for a single-machine prototype demo.
type Config struct {
	APIAddr             string
	RedisAddr           string
	CacheTTL            time.Duration
	StaleAfter          time.Duration
	JobDedupeTTL        time.Duration
	MaxRetries          int
	BaseBackoff         time.Duration
	MaxBackoff          time.Duration
	RetailerConcurrency map[string]int
	RetailerRPS         map[string]int
	BreakerWindow       time.Duration
	BreakerMinSamples   int
	BreakerFailureRate  float64
	BreakerCooldown     time.Duration
	WorkerPollTimeout   time.Duration
	APIWaitForFresh     time.Duration
}

func Load() Config {
	return Config{
		APIAddr:      getEnv("API_ADDR", ":8080"),
		RedisAddr:    getEnv("REDIS_ADDR", "127.0.0.1:6379"),
		CacheTTL:     getDuration("CACHE_TTL", 10*time.Minute),
		StaleAfter:   getDuration("STALE_AFTER", 2*time.Minute),
		JobDedupeTTL: getDuration("JOB_DEDUPE_TTL", 30*time.Second),
		MaxRetries:   getInt("MAX_RETRIES", 3),
		BaseBackoff:  getDuration("BASE_BACKOFF", 500*time.Millisecond),
		MaxBackoff:   getDuration("MAX_BACKOFF", 10*time.Second),
		// Per-retailer concurrency caps. Different retailers have different
		// scraping cost / fragility; we isolate them to prevent one bad
		// retailer from monopolizing workers.
		RetailerConcurrency: map[string]int{
			"fastmart":  4,
			"slowfresh": 2,
			"flakybox":  1,
		},
		RetailerRPS: map[string]int{
			"fastmart":  10,
			"slowfresh": 4,
			"flakybox":  2,
		},
		BreakerWindow:      getDuration("BREAKER_WINDOW", 30*time.Second),
		BreakerMinSamples:  getInt("BREAKER_MIN_SAMPLES", 5),
		BreakerFailureRate: getFloat("BREAKER_FAILURE_RATE", 0.6),
		BreakerCooldown:    getDuration("BREAKER_COOLDOWN", 20*time.Second),
		WorkerPollTimeout:  getDuration("WORKER_POLL_TIMEOUT", 2*time.Second),
		APIWaitForFresh:    getDuration("API_WAIT_FOR_FRESH", 800*time.Millisecond),
	}
}

func Retailers(c Config) []string {
	out := make([]string, 0, len(c.RetailerConcurrency))
	for name := range c.RetailerConcurrency {
		out = append(out, name)
	}
	return out
}

func getEnv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func getInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func getFloat(k string, def float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func getDuration(k string, def time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
