package kraken

import (
	"fmt"
	"testing"

	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/book"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/decimal"
)

// BenchmarkChecksum computes the checksum of a 100-level BTC-USD book, the deepest the adapter
// emits. Kraken checks it after every update, so it is on the hot path of every book message.
// The checksum covers 10 levels per side whatever the depth.
func BenchmarkChecksum(b *testing.B) {
	bk := book.New()
	for i := range 100 {
		bk.Apply(book.Ask, decimal.MustParse(fmt.Sprintf("%d.%d", 60_000+i, i%10)), decimal.MustParse("0.01250000"))
		bk.Apply(book.Bid, decimal.MustParse(fmt.Sprintf("%d.%d", 59_999-i, i%10)), decimal.MustParse("1.50000000"))
	}
	for b.Loop() {
		checksum(bk)
	}
}
