package scraper

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"time"

	"github.com/proxtest/prox/internal/cache"
)

// Profile describes how a mock retailer behaves so the prototype shows
// realistic differences in latency, reliability, and cost.
type Profile struct {
	Name        string
	Latency     time.Duration
	Jitter      time.Duration
	FailureRate float64
}

// Scraper is a mock that simulates calling a retailer site / API.
type Scraper struct {
	profiles map[string]Profile
	rng      *rand.Rand
}

func New() *Scraper {
	return &Scraper{
		profiles: map[string]Profile{
			"fastmart":  {Name: "fastmart", Latency: 150 * time.Millisecond, Jitter: 100 * time.Millisecond, FailureRate: 0.05},
			"slowfresh": {Name: "slowfresh", Latency: 600 * time.Millisecond, Jitter: 300 * time.Millisecond, FailureRate: 0.10},
			"flakybox":  {Name: "flakybox", Latency: 250 * time.Millisecond, Jitter: 200 * time.Millisecond, FailureRate: 0.45},
		},
		rng: rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (s *Scraper) Retailers() []string {
	out := make([]string, 0, len(s.profiles))
	for k := range s.profiles {
		out = append(out, k)
	}
	return out
}

// Fetch simulates a scrape. Honors ctx cancellation. Returns a small
// deterministic-ish product list per (retailer, query) so the demo shows
// stable results across requests.
func (s *Scraper) Fetch(ctx context.Context, retailer, query string) ([]cache.Product, error) {
	p, ok := s.profiles[retailer]
	if !ok {
		return nil, fmt.Errorf("unknown retailer %q", retailer)
	}
	delay := p.Latency
	if p.Jitter > 0 {
		delay += time.Duration(s.rng.Int63n(int64(p.Jitter)))
	}
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if s.rng.Float64() < p.FailureRate {
		return nil, errors.New("simulated retailer failure")
	}
	return synthProducts(retailer, query), nil
}

func synthProducts(retailer, query string) []cache.Product {
	h := fnv.New64a()
	_, _ = h.Write([]byte(retailer + "|" + query))
	seed := h.Sum64()
	out := make([]cache.Product, 0, 3)
	for i := 0; i < 3; i++ {
		s := seed ^ uint64(i+1)*0x9E3779B97F4A7C15
		price := float64(int(s%900)+100) / 100.0
		out = append(out, cache.Product{
			ID:    fmt.Sprintf("%s-%x-%d", retailer, s%0xffff, i),
			Name:  fmt.Sprintf("%s %s #%d", retailer, query, i+1),
			Price: price,
		})
	}
	return out
}
