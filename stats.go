package lru

// Reason identifies why an entry left the cache.
type Reason string

// Removal reasons distinguish capacity eviction, expiration and explicit deletion.
const (
	ReasonEvicted Reason = "evicted" // capacity pressure
	ReasonExpired Reason = "expired"
	ReasonDeleted Reason = "deleted" // explicit Delete
)

// Stats counts Get results, capacity evictions and detected expirations.
type Stats struct {
	Hits, Misses, Evictions, Expirations uint64
}

// Stats returns a consistent snapshot of lifetime counters.
func (c *Cache[K, V]) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}
