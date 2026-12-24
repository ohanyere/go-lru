package lru

import (
	"bytes"
	"fmt"
	"log"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func ExampleCache() {
	c := New[string, int](2)
	c.Set("a", 1)
	c.Set("b", 2)
	fmt.Println(c.Get("a"))
	c.Set("c", 3)
	fmt.Println(c.Get("b"))
	// Output:
	// 1 true
	// 0 false
}

func TestInvalidCapacity(t *testing.T) {
	for _, n := range []int{0, -1} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			defer func() {
				if recover() != "lru: capacity must be positive" {
					t.Fatal("expected capacity panic")
				}
			}()
			New[int, int](n)
		})
	}
}

func TestOrder(t *testing.T) {
	c := New[string, int](3)
	for i, s := range []struct {
		key   string
		value int
		order string
	}{
		{"a", 1, "a"}, {"b", 2, "ba"}, {"c", 3, "cba"}, {"a", 0, "acb"}, {"d", 4, "dac"},
		{"c", 5, "cda"}, {"b", 6, "bcd"}, {"x", 0, "bcd"}, {"d", 0, "dbc"},
	} {
		if s.value == 0 {
			c.Get(s.key)
		} else {
			c.Set(s.key, s.value)
		}
		var got string
		for e := c.root.next; e != &c.root; e = e.next {
			got += e.key
		}
		if got != s.order || c.Len() != len(s.order) {
			t.Fatalf("step %d: got %q want %q", i, got, s.order)
		}
	}
	if v, ok := c.Get("c"); !ok || v != 5 {
		t.Fatal(v, ok)
	}
	if _, ok := c.Get("a"); ok {
		t.Fatal("evicted key found")
	}
}

func TestExpiry(t *testing.T) {
	now := time.Time{}
	var events []string
	c := New[string, int](3, WithClock(func() time.Time { return now }), WithTTL(time.Minute),
		WithOnEvict(func(k string, v int, r Reason) { events = append(events, fmt.Sprint(k, v, r)) }))
	c.Set("a", 1)
	c.SetWithTTL("b", 2, time.Second)
	c.SetWithTTL("c", 3, 0)
	now = now.Add(time.Second)
	if v, ok := c.Get("b"); ok || v != 0 {
		t.Fatal(v, ok)
	}
	c.Get("b")
	c.Set("a", 4)
	now = now.Add(59 * time.Second)
	if v, ok := c.Get("a"); !ok || v != 4 {
		t.Fatal("refresh")
	}
	now = now.Add(time.Second)
	if c.Len() != 2 {
		t.Fatal("expected lazy expiration")
	}
	c.Purge()
	c.Purge()
	c.Set("d", 5)
	c.Set("e", 6)
	c.Set("f", 7)
	if !c.Delete("d") || c.Delete("d") {
		t.Fatal("delete")
	}
	if !slices.Equal(events, []string{"b2expired", "a4expired", "c3evicted", "d5deleted"}) {
		t.Fatal(events)
	}
	if got := c.Stats(); got != (Stats{Hits: 1, Misses: 2, Evictions: 1, Expirations: 2}) {
		t.Fatal(got)
	}
}

func TestCallbackPanic(t *testing.T) {
	var c *Cache[int, int]
	c = New[int, int](1, WithOnEvict(func(int, int, Reason) {
		c.Stats()
		panic("consumer")
	}))
	c.Set(1, 1)
	func() {
		defer func() {
			if recover() != "consumer" {
				t.Fatal("panic did not propagate")
			}
		}()
		c.Set(2, 2)
	}()
	if v, ok := c.Get(2); !ok || v != 2 || c.Len() != 1 {
		t.Fatal("inconsistent state")
	}
}

func TestConcurrent(t *testing.T) {
	var tick, events atomic.Int64
	c := New[int, int](32, WithClock(func() time.Time { return time.Unix(tick.Load(), 0) }),
		WithTTL(5*time.Second), WithOnEvict(func(int, int, Reason) { events.Add(1) }))
	var wg sync.WaitGroup
	var deletes atomic.Int64
	for id := range 64 {
		wg.Go(func() {
			for i := range 1000 {
				k := (id*17 + i*7) % 97
				c.Set(k, id)
				c.Get((k + 1) % 97)
				if c.Delete((k + 3) % 97) {
					deletes.Add(1)
				}
				if i%20 == 0 {
					tick.Add(1)
					c.Purge()
				}
				if c.Len() > 32 {
					t.Error("over capacity")
					return
				}
			}
		})
	}
	wg.Wait()
	s := c.Stats()
	if s.Hits+s.Misses != 64000 || events.Load() != deletes.Load()+int64(s.Expirations+s.Evictions) {
		t.Fatal(s, events.Load())
	}
}

func TestJanitor(t *testing.T) {
	var tick atomic.Int64
	ready := make(chan *Cache[int, int], 1)
	var c *Cache[int, int]
	c = New[int, int](1, WithClock(func() time.Time { return time.Unix(tick.Load(), 0) }),
		WithJanitor(time.Millisecond), WithOnEvict(func(k, v int, r Reason) {
			cache := <-ready
			if r != ReasonExpired || k != 1 || v != 2 {
				t.Error("bad cleanup")
			}
			cache.Close()
		}))
	ready <- c
	c.SetWithTTL(1, 2, time.Second)
	tick.Store(1)
	select {
	case <-c.done:
	case <-time.After(3 * time.Second):
		t.Fatal("janitor stuck")
	}
	if c.Len() != 0 || c.Stats().Expirations != 1 {
		t.Fatal("cleanup")
	}
	c.Close()
	c.Set(1, 3)
	if _, ok := c.Get(1); !ok {
		t.Fatal("cache unusable")
	}
}

func TestClose(t *testing.T) {
	for _, interval := range []time.Duration{0, time.Hour} {
		c := New[int, int](1, WithJanitor(interval))
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(c.Close)
		}
		wg.Wait()
		if interval > 0 {
			select {
			case <-c.done:
			default:
				t.Fatal("still running")
			}
		} else if c.done != nil {
			t.Fatal("unexpected janitor")
		}
	}
}

func TestNoLogging(t *testing.T) {
	var buf bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&buf)
	const marker = "synthetic-private-value"
	c := New[string, []byte](1)
	c.Set(marker, []byte(marker))
	c.Get(marker)
	c.Delete(marker)
	if bytes.Contains(buf.Bytes(), []byte(marker)) {
		t.Fatal("leaked test value")
	}
}

func TestHitAllocations(t *testing.T) {
	for _, n := range []int{1000, 100000} {
		c := filled(n)
		i := 0
		if a := testing.AllocsPerRun(1000, func() {
			i = (i + 1) % n
			if _, ok := c.Get(i); !ok {
				panic("miss")
			}
		}); a != 0 {
			t.Fatalf("capacity %d: %v allocations", n, a)
		}
	}
}

func TestNaNKey(t *testing.T) {
	c := New[float64, int](1)
	c.Set(1, 1)
	c.Set(math.NaN(), 2)
	c.Set(3, 3)
	if v, ok := c.Get(3); !ok || v != 3 || c.Len() != 1 {
		t.Fatal("non-reflexive key broke capacity")
	}
}
