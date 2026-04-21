package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Entry is the cached payload for a (retailer, query) pair.
type Entry struct {
	Retailer  string         `json:"retailer"`
	Query     string         `json:"query"`
	Products  []Product      `json:"products"`
	FetchedAt time.Time      `json:"fetched_at"`
	Source    string         `json:"source"` // "fresh" | "stale" | "preload"
	Meta      map[string]any `json:"meta,omitempty"`
}

type Product struct {
	ID    string  `json:"id"`
	Name  string  `json:"name"`
	Price float64 `json:"price"`
}

// Status describes whether a cache entry is fresh, stale, or missing.
type Status int

const (
	Missing Status = iota
	Fresh
	Stale
)

// Cache wraps Redis with TTL semantics and a freshness window separate
// from absolute expiry. Entries within StaleAfter are "fresh"; older
// entries are still served (degraded) but trigger a refresh.
type Cache struct {
	rdb        *redis.Client
	ttl        time.Duration
	staleAfter time.Duration
}

func New(rdb *redis.Client, ttl, staleAfter time.Duration) *Cache {
	return &Cache{rdb: rdb, ttl: ttl, staleAfter: staleAfter}
}

func Key(retailer, query string) string {
	return "cache:" + retailer + ":" + NormalizeQuery(query)
}

func NormalizeQuery(q string) string {
	return strings.ToLower(strings.TrimSpace(q))
}

func (c *Cache) Get(ctx context.Context, retailer, query string) (*Entry, Status, error) {
	raw, err := c.rdb.Get(ctx, Key(retailer, query)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, Missing, nil
	}
	if err != nil {
		return nil, Missing, fmt.Errorf("cache get: %w", err)
	}
	var e Entry
	if err := json.Unmarshal(raw, &e); err != nil {
		return nil, Missing, fmt.Errorf("cache decode: %w", err)
	}
	if time.Since(e.FetchedAt) > c.staleAfter {
		return &e, Stale, nil
	}
	return &e, Fresh, nil
}

func (c *Cache) Set(ctx context.Context, e *Entry) error {
	raw, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return c.rdb.Set(ctx, Key(e.Retailer, e.Query), raw, c.ttl).Err()
}

// Notify publishes a refresh-completed event so blocked API requests can
// wake up the moment fresh data arrives. Channel format: "refresh:<key>".
func (c *Cache) Notify(ctx context.Context, retailer, query string) error {
	return c.rdb.Publish(ctx, "refresh:"+Key(retailer, query), "ok").Err()
}

func (c *Cache) Subscribe(ctx context.Context, retailer, query string) *redis.PubSub {
	return c.rdb.Subscribe(ctx, "refresh:"+Key(retailer, query))
}
