package lru

import "time"

// Option configures New. Later options override earlier ones.
type Option func(*options)

type options struct {
	ttl, interval time.Duration
	now           func() time.Time
	callback      any
}

// WithTTL sets the default lifetime. Nonpositive durations disable expiry.
func WithTTL(d time.Duration) Option { return func(o *options) { o.ttl = d } }

// WithClock supplies a concurrency-safe, non-reentrant clock for expiry decisions.
func WithClock(now func() time.Time) Option { return func(o *options) { o.now = now } }

// WithOnEvict installs a synchronous callback with the cache's exact key and
// value types. Calls may overlap and may reenter the cache. Panics propagate.
func WithOnEvict[K comparable, V any](fn func(K, V, Reason)) Option {
	return func(o *options) { o.callback = fn }
}

// WithJanitor enables periodic expiry for a positive interval. Call Close when done.
func WithJanitor(interval time.Duration) Option { return func(o *options) { o.interval = interval } }
