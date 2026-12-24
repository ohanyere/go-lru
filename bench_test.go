package lru

import (
	"crypto/sha256"
	"fmt"
	"testing"
)

func filled(n int) *Cache[int, int] {
	c := New[int, int](n)
	for i := range n {
		c.Set(i, i)
	}
	return c
}

func BenchmarkCache(b *testing.B) {
	for _, n := range []int{1000, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			b.Run("GetHit", func(b *testing.B) {
				c := filled(n)
				i := 0
				for b.Loop() {
					c.Get(i % n)
					i++
				}
			})
			b.Run("GetMiss", func(b *testing.B) {
				c := filled(n)
				for b.Loop() {
					c.Get(-1)
				}
			})
			b.Run("Set", func(b *testing.B) {
				c := filled(n)
				i := n
				for b.Loop() {
					c.Set(i, i)
					i++
				}
			})
			b.Run("Parallel", func(b *testing.B) {
				c := filled(n)
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					i := 0
					for pb.Next() {
						k := i % n
						switch i % 10 {
						case 0:
							c.Delete(k)
						case 1:
							c.Set(k-1, i)
						default:
							c.Get(k)
						}
						i++
					}
				})
			})
		})
	}
}

func BenchmarkTenantDigest(b *testing.B) {
	data := make([]byte, 1024)
	b.Run("Uncached", func(b *testing.B) {
		for b.Loop() {
			sha256.Sum256(data)
		}
	})
	b.Run("Cached", func(b *testing.B) {
		c := New[int, [32]byte](1)
		c.Set(1, sha256.Sum256(data))
		for b.Loop() {
			if _, ok := c.Get(1); !ok {
				c.Set(1, sha256.Sum256(data))
			}
		}
	})
}
