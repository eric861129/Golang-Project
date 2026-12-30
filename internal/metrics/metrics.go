// Package metrics exposes the state of the relay to Prometheus.
package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/postgres"
)

const namespace = "hookrelay"

// Metrics holds all instruments. It uses its own registry instead of the
// global one, so several can exist side by side in tests.
type Metrics struct {
	registry *prometheus.Registry

	attempts        *prometheus.CounterVec
	attemptDuration prometheus.Histogram
	deferred        *prometheus.CounterVec
	dead            prometheus.Counter
	requests        *prometheus.HistogramVec
}

// New returns registered metrics.
func New() *Metrics {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	factory := promauto.With(registry)
	return &Metrics{
		registry: registry,
		attempts: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "delivery_attempts_total",
			Help: "Delivery requests by outcome.",
		}, []string{"outcome"}),
		attemptDuration: factory.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Name: "delivery_attempt_duration_seconds",
			Help:    "Duration of delivery requests.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
		}),
		deferred: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "deliveries_deferred_total",
			Help: "Deliveries returned to the queue without an attempt, by reason.",
		}, []string{"reason"}),
		dead: factory.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "deliveries_dead_total",
			Help: "Deliveries that were given up.",
		}),
		requests: factory.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "http_request_duration_seconds",
			Help:    "Duration of API requests by route and status code.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route", "code"}),
	}
}

// AttemptFinished implements dispatch.Observer.
func (m *Metrics) AttemptFinished(kind domain.OutcomeKind, duration time.Duration) {
	m.attempts.WithLabelValues(string(kind)).Inc()
	m.attemptDuration.Observe(duration.Seconds())
}

// DeliveryDeferred implements dispatch.Observer.
func (m *Metrics) DeliveryDeferred(reason string) { m.deferred.WithLabelValues(reason).Inc() }

// DeliveryDied implements dispatch.Observer.
func (m *Metrics) DeliveryDied() { m.dead.Inc() }

// RequestFinished implements httpapi.Observer. route must be a pattern, not
// a path: a label value per path would grow without bound.
func (m *Metrics) RequestFinished(route string, code int, duration time.Duration) {
	m.requests.WithLabelValues(route, strconv.Itoa(code)).Observe(duration.Seconds())
}

// WatchCircuits reports the number of open circuits at each scrape.
func (m *Metrics) WatchCircuits(open func() int) {
	promauto.With(m.registry).NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace, Name: "circuits_open",
		Help: "Endpoints cut off by the circuit breaker of this instance.",
	}, func() float64 { return float64(open()) })
}

// WatchQueue reads the backlog from the database at each scrape.
func (m *Metrics) WatchQueue(stats func(context.Context) (postgres.QueueStats, error), log *slog.Logger) {
	m.registry.MustRegister(&queueCollector{
		stats: stats,
		log:   log,
		backlog: prometheus.NewDesc(namespace+"_queue_deliveries",
			"Unfinished deliveries by status.", []string{"status"}, nil),
		oldest: prometheus.NewDesc(namespace+"_queue_oldest_due_seconds",
			"How long the oldest due delivery has been waiting. The best single alert signal.", nil, nil),
	})
}

// Handler serves the metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

type queueCollector struct {
	stats           func(context.Context) (postgres.QueueStats, error)
	log             *slog.Logger
	backlog, oldest *prometheus.Desc
}

func (c *queueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.backlog
	ch <- c.oldest
}

func (c *queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stats, err := c.stats(ctx)
	if err != nil {
		// Leave the series out. A zero would look like an empty queue.
		c.log.Warn("cannot read queue stats", "error", err)
		return
	}
	ch <- prometheus.MustNewConstMetric(c.backlog, prometheus.GaugeValue, float64(stats.Pending), string(domain.StatusPending))
	ch <- prometheus.MustNewConstMetric(c.backlog, prometheus.GaugeValue, float64(stats.Delivering), string(domain.StatusDelivering))
	ch <- prometheus.MustNewConstMetric(c.oldest, prometheus.GaugeValue, stats.OldestDue.Seconds())
}
