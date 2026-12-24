# go-lru

A bounded, concurrent Go cache for comparable keys and arbitrary values, with optional expiration.

## Motivation

An unbounded map can leak memory as new idempotency keys arrive and old keys stay reachable. Sharing the map also requires synchronization, and stale tenant settings need a refresh policy.

## Example

Set a capacity and a lifetime. A successful lookup promotes the key, so inserting a third key in the two-slot example evicts the untouched one.

```sh
make run
```

```text
go test -p 1 -v -run '^ExampleCache$'
=== RUN   ExampleCache
--- PASS: ExampleCache (0.00s)
PASS
ok  	github.com/ohanyere/go-lru	0.011s
```

## Installation and quick start

From the repository root with Go 1.25.5 or newer and Make installed, run the example and tests. The module uses only the standard library.

```sh
make run
go test -p 1 ./...
```

## Usage

Install the library in a Go module and create a cache for the data you want to keep in memory.

```sh
go get github.com/ohanyere/go-lru@latest
```

```go
import (
    "time"

    "github.com/ohanyere/go-lru"
)

func tenantCache() *lru.Cache[string, string] {
    return lru.New[string, string](1000,
        lru.WithTTL(5*time.Minute),
        lru.WithJanitor(time.Minute),
    )
}
```

Create the cache at startup and defer `cache.Close()` in the owner. Read with `value, ok := cache.Get(tenantID)`. On a miss, load the configuration and call `cache.Set(tenantID, value)`. Use immutable values or synchronize their contents separately. For idempotency keys, eviction, concurrent misses and process restarts mean a cache alone cannot guarantee exactly-once processing.

## Architecture and trade-offs

A mutex protects a map and circular doubly linked list. Get, Set and Delete take expected O(1) time excluding callbacks. Every successful read updates recency, so hits also take the exclusive lock. This preserves a single eviction order at the cost of contention. A full insert reuses the least recently used node. Set refreshes recency and the default deadline. SetWithTTL overrides it for one write, with zero or negative durations disabling expiry. Reads never extend deadlines.

Get removes a value at or after its deadline and counts a miss. Len counts stored entries. Purge and the optional janitor scan all entries for expiration under the lock. WithClock controls deadline comparisons, while the janitor uses a real ticker. With no positive janitor interval there is no worker. Close is safe to repeat and leaves manual operations available. It stops further scans and waits for worker exit except during callback delivery, when the current batch can finish after Close returns.

## How it behaves when things fail

- Run `go test -v -run TestInvalidCapacity` to exercise the constructor panic for capacity <= 0. Use valid Go map keys. Writes with keys unequal to themselves, such as NaN, are ignored.
- WithOnEvict requires the exact key and value types used by New. A mismatch panics at construction. Callbacks run synchronously after unlocking and may overlap or reenter the cache. A panic propagates after removal and can interrupt a sweep's notifications or terminate the process in the janitor. Handle errors inside the callback.
- Stats returns lifetime Hits, Misses, Evictions and Expirations. Capacity pressure reports ReasonEvicted, explicit deletion reports ReasonDeleted and detected expiry reports ReasonExpired. A deadline that has passed but has yet to be observed does not change the reason for Delete or capacity removal. Overwrites have no callback.

## Testing

Run `make test` for the race-enabled suite, including fake-clock expiry, callback reentry, concurrent updates and the allocation check. Run `make bench` to measure hits, misses, inserts and a parallel mix at both capacities.

## Benchmark results

Measured with `GOMAXPROCS=2 go test -p 1 -bench . -benchmem` on Linux/amd64, Intel Core i5-6300U @ 2.40 GHz, Go 1.25.5. See [raw output](docs/evidence/bench.txt). Timings vary with host load, as the [run during compilation](docs/evidence/bench-during-build.txt) illustrates.

| Capacity | Operation | ns/op | B/op | allocs/op |
| ---: | --- | ---: | ---: | ---: |
| 1,000 | Get hit | 75.84 | 0 | 0 |
| 1,000 | Get miss | 38.26 | 0 | 0 |
| 1,000 | Set at capacity | 236.3 | 0 | 0 |
| 1,000 | Parallel mix | 113.9 | 6 | 0 |
| 100,000 | Get hit | 232.3 | 0 | 0 |
| 100,000 | Get miss | 50.52 | 0 | 0 |
| 100,000 | Set at capacity | 734.0 | 3 | 0 |
| 100,000 | Parallel mix | 387.6 | 6 | 0 |

The parallel mix uses 80% reads, 10% deletes and 10% writes. Go reports whole allocations per operation, so occasional allocations can show as zero. A separate AllocsPerRun test asserts zero for hits.

For a toy workload, recomputing the SHA-256 digest of the same 1 KiB tenant configuration took 6,588 ns/op without caching. Looking it up in a warm one-entry cache took 49.15 ns/op. This assumes every request hits and excludes loading and invalidation.

## Known limitations

No sharding, distributed mode, persistence, reflection, serialization, logging or metrics exporter.
