// Package lru provides a bounded, concurrent least-recently-used cache.
package lru

import (
	"sync"
	"time"
)

type entry[K comparable, V any] struct {
	key        K
	value      V
	deadline   time.Time
	prev, next *entry[K, V]
}

func (e *entry[K, V]) expired(now time.Time) bool {
	return !e.deadline.IsZero() && !now.Before(e.deadline)
}

// Cache is safe for concurrent use. Construct it with New and never copy it.
type Cache[K comparable, V any] struct {
	mu         sync.Mutex
	items      map[K]*entry[K, V]
	root       entry[K, V] // circular sentinel; next is most recent
	capacity   int
	ttl        time.Duration
	now        func() time.Time
	callback   func(K, V, Reason)
	stats      Stats
	stop, done chan struct{}
	notifying  bool
}

// New panics for nonpositive capacity or a callback of the wrong type.
func New[K comparable, V any](capacity int, opts ...Option) *Cache[K, V] {
	if capacity <= 0 {
		panic("lru: capacity must be positive")
	}
	o := options{now: time.Now}
	for _, opt := range opts {
		opt(&o)
	}
	c := &Cache[K, V]{items: make(map[K]*entry[K, V], capacity), capacity: capacity, ttl: o.ttl, now: o.now}
	c.root.prev, c.root.next = &c.root, &c.root
	if o.callback != nil {
		var ok bool
		c.callback, ok = o.callback.(func(K, V, Reason))
		if !ok {
			panic("lru: callback types must match cache key and value")
		}
	}
	if o.interval > 0 {
		c.stop, c.done = make(chan struct{}), make(chan struct{})
		go c.run(o.interval)
	}
	return c
}

func (e *entry[K, V]) unlink() {
	e.prev.next, e.next.prev = e.next, e.prev
}

func (c *Cache[K, V]) prepend(e *entry[K, V]) {
	e.prev, e.next = &c.root, c.root.next
	e.next.prev, c.root.next = e, e
}

func (c *Cache[K, V]) touch(e *entry[K, V]) {
	if e != c.root.next {
		e.unlink()
		c.prepend(e)
	}
}

func (c *Cache[K, V]) remove(e *entry[K, V], reason Reason) {
	delete(c.items, e.key)
	e.unlink()
	switch reason {
	case ReasonEvicted:
		c.stats.Evictions++
	case ReasonExpired:
		c.stats.Expirations++
	}
}

// Get promotes a live key and removes an expired one.
func (c *Cache[K, V]) Get(k K) (V, bool) {
	c.mu.Lock()
	e := c.items[k]
	if e != nil && (e.deadline.IsZero() || !e.expired(c.now())) {
		c.touch(e)
		c.stats.Hits++
		v := e.value
		c.mu.Unlock()
		return v, true
	}
	c.stats.Misses++
	if e != nil {
		c.remove(e, ReasonExpired)
	}
	c.mu.Unlock()
	if e != nil && c.callback != nil {
		c.callback(k, e.value, ReasonExpired)
	}
	var zero V
	return zero, false
}

// Set inserts or refreshes a key with the default lifetime.
func (c *Cache[K, V]) Set(k K, v V) { c.SetWithTTL(k, v, c.ttl) }

// SetWithTTL replaces the lifetime. A nonpositive ttl keeps the value indefinitely.
// Keys unequal to themselves (such as NaN) are ignored.
func (c *Cache[K, V]) SetWithTTL(k K, v V, ttl time.Duration) {
	// A non-reflexive key (for example NaN) cannot be deleted from a Go map.
	if k != k {
		return
	}
	c.mu.Lock()
	var deadline time.Time
	if ttl > 0 {
		deadline = c.now().Add(ttl)
	}
	e := c.items[k]
	if e != nil {
		e.value, e.deadline = v, deadline
		c.touch(e)
		c.mu.Unlock()
		return
	}
	var key K
	var value V
	full := len(c.items) == c.capacity
	if full {
		// Reuse the tail, retaining a snapshot for the unlocked callback.
		e = c.root.prev
		key, value = e.key, e.value
		c.remove(e, ReasonEvicted)
	} else {
		e = new(entry[K, V])
	}
	e.key, e.value, e.deadline = k, v, deadline
	c.items[k] = e
	c.prepend(e)
	c.mu.Unlock()
	if full && c.callback != nil {
		c.callback(key, value, ReasonEvicted)
	}
}

// Delete removes a stored key, even if its deadline has passed.
func (c *Cache[K, V]) Delete(k K) bool {
	c.mu.Lock()
	e := c.items[k]
	if e != nil {
		c.remove(e, ReasonDeleted)
	}
	c.mu.Unlock()
	if e != nil && c.callback != nil {
		c.callback(k, e.value, ReasonDeleted)
	}
	return e != nil
}

// Len includes expired entries until removed.
func (c *Cache[K, V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

// Purge removes all entries expired at the time of the scan.
func (c *Cache[K, V]) Purge() { c.sweep(false) }

func (c *Cache[K, V]) sweep(background bool) {
	c.mu.Lock()
	if background {
		select {
		case <-c.stop:
			c.mu.Unlock()
			return
		default:
		}
	}
	now := c.now()
	var removed []*entry[K, V]
	for _, e := range c.items {
		if e.expired(now) {
			c.remove(e, ReasonExpired)
			if c.callback != nil {
				removed = append(removed, e)
			}
		}
	}
	if background {
		c.notifying = len(removed) > 0
	}
	c.mu.Unlock()
	for _, e := range removed {
		c.callback(e.key, e.value, ReasonExpired)
	}
	if background && len(removed) > 0 {
		c.mu.Lock()
		c.notifying = false
		c.mu.Unlock()
	}
}

func (c *Cache[K, V]) run(interval time.Duration) {
	defer close(c.done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-ticker.C:
			c.sweep(true)
		}
	}
}

// Close stops periodic scans and leaves the cache usable. It waits for exit
// unless the janitor is delivering callbacks, which may themselves call Close.
func (c *Cache[K, V]) Close() {
	if c.stop == nil {
		return
	}
	c.mu.Lock()
	select {
	case <-c.stop:
	default:
		close(c.stop)
	}
	wait := !c.notifying
	c.mu.Unlock()
	if wait {
		<-c.done
	}
}
