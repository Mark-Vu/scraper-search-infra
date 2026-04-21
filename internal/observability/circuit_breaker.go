package observability

import (
	"sync"
	"time"
)

// State of a circuit breaker.
type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	}
	return "unknown"
}

// Breaker is a tiny per-key (per-retailer) circuit breaker. It tracks
// outcomes inside a sliding window; once the failure rate crosses the
// configured threshold it opens, blocking further work until cooldown.
type Breaker struct {
	window      time.Duration
	minSamples  int
	failureRate float64
	cooldown    time.Duration

	mu       sync.Mutex
	events   []event // recent outcomes
	state    State
	openedAt time.Time
}

type event struct {
	t  time.Time
	ok bool
}

func NewBreaker(window time.Duration, minSamples int, failureRate float64, cooldown time.Duration) *Breaker {
	return &Breaker{
		window:      window,
		minSamples:  minSamples,
		failureRate: failureRate,
		cooldown:    cooldown,
		state:       StateClosed,
	}
}

// Allow reports whether work should be attempted for this breaker now.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == StateOpen && time.Since(b.openedAt) >= b.cooldown {
		b.state = StateHalfOpen
	}
	return b.state != StateOpen
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Record reports an outcome; updates state if thresholds are crossed.
func (b *Breaker) Record(ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	b.events = append(b.events, event{t: now, ok: ok})
	cutoff := now.Add(-b.window)
	i := 0
	for ; i < len(b.events); i++ {
		if b.events[i].t.After(cutoff) {
			break
		}
	}
	b.events = b.events[i:]

	if b.state == StateHalfOpen {
		if ok {
			b.state = StateClosed
			b.events = nil
		} else {
			b.state = StateOpen
			b.openedAt = now
		}
		return
	}

	if len(b.events) < b.minSamples {
		return
	}
	failures := 0
	for _, e := range b.events {
		if !e.ok {
			failures++
		}
	}
	rate := float64(failures) / float64(len(b.events))
	if rate >= b.failureRate {
		b.state = StateOpen
		b.openedAt = now
	}
}

// Registry holds breakers keyed by retailer (or any string).
type Registry struct {
	mu       sync.Mutex
	breakers map[string]*Breaker
	mk       func() *Breaker
}

func NewRegistry(mk func() *Breaker) *Registry {
	return &Registry{breakers: map[string]*Breaker{}, mk: mk}
}

func (r *Registry) Get(key string) *Breaker {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.breakers[key]
	if !ok {
		b = r.mk()
		r.breakers[key] = b
	}
	return b
}

func (r *Registry) Snapshot() map[string]State {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]State, len(r.breakers))
	for k, b := range r.breakers {
		out[k] = b.State()
	}
	return out
}
