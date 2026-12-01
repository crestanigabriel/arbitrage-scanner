package decimal_test

import (
	"testing"

	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/decimal"
)

// BenchmarkParse parses a price and a quantity as the exchanges send them. Every level of
// every book update goes through Parse twice.
func BenchmarkParse(b *testing.B) {
	for _, s := range []string{"60123.4", "0.00125000"} {
		b.Run(s, func(b *testing.B) {
			for b.Loop() {
				if _, err := decimal.Parse(s); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCmp compares two prices that share their integer digits, the usual case inside a
// book.
func BenchmarkCmp(b *testing.B) {
	x, y := decimal.MustParse("60123.40"), decimal.MustParse("60123.45")
	for b.Loop() {
		x.Cmp(y)
	}
}
