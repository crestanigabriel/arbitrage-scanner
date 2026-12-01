package throttle_test

import (
	"fmt"
	"testing"

	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/clock/clocktest"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/throttle"
)

// BenchmarkOffer offers a value for one book. "held" is the common case under load: the book
// was published less than an interval ago, so the value replaces the one held. "leading" is
// the first value after a quiet interval, published at once.
func BenchmarkOffer(b *testing.B) {
	b.Run("held", func(b *testing.B) {
		c := clocktest.NewFake(start)
		th := throttle.New[string, int](c, interval, keepalive)
		th.Offer("kraken/BTC-USD", 0)
		for b.Loop() {
			th.Offer("kraken/BTC-USD", 1)
		}
	})
	b.Run("leading", func(b *testing.B) {
		c := clocktest.NewFake(start)
		th := throttle.New[string, int](c, interval, keepalive)
		for b.Loop() {
			c.Advance(interval)
			th.Offer("kraken/BTC-USD", 1)
		}
	})
}

// BenchmarkDue offers two values to each of 20 books (10 symbols on 2 exchanges) inside one
// interval, the second one held, then collects the 20 held values at the end of the interval.
func BenchmarkDue(b *testing.B) {
	keys := make([]string, 20)
	for i := range keys {
		keys[i] = fmt.Sprintf("book-%d", i)
	}
	c := clocktest.NewFake(start)
	th := throttle.New[string, int](c, interval, keepalive)
	for b.Loop() {
		for _, k := range keys {
			th.Offer(k, 1)
			th.Offer(k, 2) // held
		}
		c.Advance(interval)
		if got := len(th.Due()); got != len(keys) {
			b.Fatalf("Due returned %d values, want %d", got, len(keys))
		}
	}
}
