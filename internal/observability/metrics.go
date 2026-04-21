package observability

import (
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"
)

// Metrics is a tiny in-process Prometheus-text exporter. Avoiding the
// prometheus client lib keeps the prototype dependency-light and easy to
// audit; in production we would use prometheus/client_golang.
type Metrics struct {
	mu         sync.Mutex
	counters   map[string]float64 // key: "name|k=v,k=v"
	gauges     map[string]float64
	histograms map[string]*histogram
}

type histogram struct {
	buckets []float64
	counts  []uint64
	sum     float64
	count   uint64
}

func NewMetrics() *Metrics {
	return &Metrics{
		counters:   map[string]float64{},
		gauges:     map[string]float64{},
		histograms: map[string]*histogram{},
	}
}

func key(name string, labels map[string]string) string {
	if len(labels) == 0 {
		return name + "|"
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := name + "|"
	for i, k := range keys {
		if i > 0 {
			out += ","
		}
		out += k + "=" + labels[k]
	}
	return out
}

func (m *Metrics) Inc(name string, labels map[string]string) {
	m.Add(name, labels, 1)
}

func (m *Metrics) Add(name string, labels map[string]string, v float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.counters[key(name, labels)] += v
}

func (m *Metrics) SetGauge(name string, labels map[string]string, v float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gauges[key(name, labels)] = v
}

func (m *Metrics) Observe(name string, labels map[string]string, v float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key(name, labels)
	h, ok := m.histograms[k]
	if !ok {
		h = &histogram{
			buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
			counts:  make([]uint64, 8),
		}
		m.histograms[k] = h
	}
	for i, b := range h.buckets {
		if v <= b {
			h.counts[i]++
		}
	}
	h.sum += v
	h.count++
}

// ObserveSince is a convenience for timing a code block.
func (m *Metrics) ObserveSince(name string, labels map[string]string, start time.Time) {
	m.Observe(name, labels, time.Since(start).Seconds())
}

// Handler returns an http.Handler that serves Prometheus text.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		writeMap(w, "counter", m.counters)
		writeMap(w, "gauge", m.gauges)
		for k, h := range m.histograms {
			name, labels := splitKey(k)
			for i, b := range h.buckets {
				lbls := mergeLabels(labels, map[string]string{"le": fmt.Sprintf("%v", b)})
				fmt.Fprintf(w, "%s_bucket%s %d\n", name, renderLabels(lbls), h.counts[i])
			}
			fmt.Fprintf(w, "%s_bucket%s %d\n", name, renderLabels(mergeLabels(labels, map[string]string{"le": "+Inf"})), h.count)
			fmt.Fprintf(w, "%s_sum%s %v\n", name, renderLabels(labels), h.sum)
			fmt.Fprintf(w, "%s_count%s %d\n", name, renderLabels(labels), h.count)
		}
	})
}

func writeMap(w http.ResponseWriter, _ string, m map[string]float64) {
	for k, v := range m {
		name, labels := splitKey(k)
		fmt.Fprintf(w, "%s%s %v\n", name, renderLabels(labels), v)
	}
}

func splitKey(k string) (string, map[string]string) {
	for i := 0; i < len(k); i++ {
		if k[i] == '|' {
			name := k[:i]
			rest := k[i+1:]
			labels := map[string]string{}
			if rest == "" {
				return name, labels
			}
			start := 0
			for j := 0; j <= len(rest); j++ {
				if j == len(rest) || rest[j] == ',' {
					pair := rest[start:j]
					for x := 0; x < len(pair); x++ {
						if pair[x] == '=' {
							labels[pair[:x]] = pair[x+1:]
							break
						}
					}
					start = j + 1
				}
			}
			return name, labels
		}
	}
	return k, nil
}

func renderLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := "{"
	for i, k := range keys {
		if i > 0 {
			out += ","
		}
		out += fmt.Sprintf("%s=%q", k, labels[k])
	}
	return out + "}"
}

func mergeLabels(a, b map[string]string) map[string]string {
	out := make(map[string]string, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}
