package replay_test

// The demo recording, fixtures/recordings/demo.ndjson, is generated here, not captured: real
// arbitrage between Kraken and Coinbase above their taker fees is rare, so a demo needs a
// market where it happens on cue. TestDemoRecording checks that the file is what the scenario
// below generates (`go test ./internal/exchange/replay -run TestDemoRecording -update`
// rewrites it, which `make demo-fixture` runs), and replays it through the real adapters.
//
// The scenario is one BTC-USD pass of 45 s, for the detector's default configuration: taker
// fees kraken 40 and coinbase 60 bps, a threshold of 0 bps and a notional of 10 000 USD. Both
// books sit around 100 000 USD with a top level of 0.5 BTC, so the notional always fills at the
// top price. Only one exchange moves at a time, so the detector never sees a half-moved market.
//
//	  0 s  both connect: acks, snapshots, trades; heartbeats every second from then on
//	  8 s  Kraken moves up 1300 USD: buy Coinbase / sell Kraken opens
//	 10 s  Kraken up 1600: the peak
//	 12 s  Kraken up 1200: still open
//	 14 s  Kraken back: closes below_threshold
//	 18 s  Coinbase moves up 1400: buy Kraken / sell Coinbase opens
//	 19.5  Coinbase up 1700: the peak
//	 21 s  Kraken's asks thin out to 6000 USD: closes insufficient_liquidity
//	 23 s  Coinbase back
//	 25 s  Kraken's asks back
//	 28 s  Kraken up 1500: buy Coinbase / sell Kraken opens
//	 30 s  Coinbase skips a sequence number: the adapter resets its book and reconnects, and
//	       the detector closes the opportunity as stale 3 s later
//	 35 s  Kraken back
//	 37 s  Coinbase's next connection: acks and a fresh snapshot
//	 45.7  the end, after a last trade; the replay reconnects both and starts over
//
// fixtures/recordings/demo.expected lists the opportunities this makes, for the e2e check.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"hash/crc32"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/clock"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/exchange"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/exchange/coinbase"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/exchange/kraken"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/exchange/replay"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/recording"
)

var update = flag.Bool("update", false, "rewrite fixtures/recordings/demo.ndjson")

// demoFile is the demo recording, from this package's directory.
var demoFile = filepath.Join("..", "..", "..", "..", "..", "fixtures", "recordings", "demo.ndjson")

// demoStart is when the demo was "recorded". Replays move it to the present.
var demoStart = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

const demoLength = 45 * time.Second

// Exchange timestamps lag the recorded receive times by this much, like a real feed.
const (
	krakenLatency   = 25 * time.Millisecond
	coinbaseLatency = 40 * time.Millisecond
)

// level is a price in tenths of a USD and its quantity, as the exchange writes it.
type level struct {
	price int64
	qty   string
}

type book struct{ bids, asks []level } // best first

// quantities are the quantities of the levels of every book, best first. The top level
// covers the notional many times over.
var quantities = []string{
	"0.50000000", "0.12500000", "0.80000000", "0.03100000", "1.20000000", "0.25000000", "0.06000000",
	"0.90000000", "0.40000000", "1.50000000", "0.07500000", "0.33000000", "0.18000000", "0.66000000", "1.10000000",
}

// newBook returns 15 levels a side, 5 USD apart, from bestBid and bestAsk (in tenths).
func newBook(bestBid, bestAsk int64) book {
	var b book
	for i, q := range quantities {
		b.bids = append(b.bids, level{bestBid - 50*int64(i), q})
		b.asks = append(b.asks, level{bestAsk + 50*int64(i), q})
	}
	return b
}

// Normal markets, and a market moved up by usd.
func krakenBook(usd int64) book   { return newBook(999_950+10*usd, 1_000_050+10*usd) }
func coinbaseBook(usd int64) book { return newBook(999_960+10*usd, 1_000_040+10*usd) }

// thinAsks keeps three small asks: 0.06 BTC, about 6000 USD.
func thinAsks(b book) book {
	b.asks = []level{{b.asks[0].price, "0.02000000"}, {b.asks[1].price, "0.02000000"}, {b.asks[2].price, "0.02000000"}}
	return b
}

func krakenPrice(p int64) string   { return fmt.Sprintf("%d.%d", p/10, p%10) }
func coinbasePrice(p int64) string { return fmt.Sprintf("%d.%d0", p/10, p%10) }

// diff returns the level changes from old to next on one side: removals, then new quantities.
func diff(old, next []level) []level {
	var out []level
	for _, o := range old {
		if !slices.ContainsFunc(next, func(n level) bool { return n.price == o.price }) {
			out = append(out, level{o.price, ""})
		}
	}
	for _, n := range next {
		if !slices.Contains(old, n) {
			out = append(out, n)
		}
	}
	return out
}

// entry is one line of the recording, before it is written.
type entry struct {
	at       time.Duration
	exchange string
	frame    string // "" for a connect
	gap      bool   // a message was lost before this one
}

// seqPlaceholder stands for a Coinbase sequence_num until the entries are in time order.
const seqPlaceholder = `"sequence_num":0`

// demo builds the recording and the book updates the adapters should emit for it.
type demo struct {
	entries []entry
	books   []string // "<at> <exchange> <best bid>/<best ask>", in order per exchange

	kraken, coinbase book
	krakenTradeID    int64
	coinbaseTradeID  int64
}

func ts(at time.Duration) string { return demoStart.Add(at).Format("2006-01-02T15:04:05.000000Z") }

func (d *demo) add(at time.Duration, ex, frame string) {
	d.entries = append(d.entries, entry{at: at, exchange: ex, frame: frame})
}

func (d *demo) expectBook(at time.Duration, ex string, b book, price func(int64) string) {
	d.books = append(d.books, fmt.Sprintf("%6.3f %s %s/%s", at.Seconds(), ex, price(b.bids[0].price), price(b.asks[0].price)))
}

// Kraken: WebSocket API v2.

func (d *demo) krakenConnect(at time.Duration) {
	d.add(at, kraken.Exchange, "")
	d.add(at+50*time.Millisecond, kraken.Exchange,
		`{"channel":"status","type":"update","data":[{"version":"2.0.10","system":"online","api_version":"v2","connection_id":1}]}`)
	for i, ch := range []string{`"channel":"book","depth":100`, `"channel":"trade"`} {
		d.add(at+time.Duration(100+10*i)*time.Millisecond, kraken.Exchange,
			fmt.Sprintf(`{"method":"subscribe","result":{%s,"snapshot":true,"symbol":"BTC/USD"},"success":true}`, ch))
	}
	d.kraken = krakenBook(0)
	d.krakenBook(at+150*time.Millisecond, "snapshot", d.kraken.bids, d.kraken.asks)
	d.krakenTrade(at+160*time.Millisecond, "snapshot", "buy")
}

func (d *demo) krakenSet(at time.Duration, next book) {
	bids, asks := diff(d.kraken.bids, next.bids), diff(d.kraken.asks, next.asks)
	d.kraken = next
	d.krakenBook(at, "update", bids, asks)
}

func (d *demo) krakenBook(at time.Duration, typ string, bids, asks []level) {
	wire := func(ls []level) string {
		parts := make([]string, len(ls))
		for i, l := range ls {
			qty := l.qty
			if qty == "" {
				qty = "0.00000000"
			}
			parts[i] = fmt.Sprintf(`{"price":%s,"qty":%s}`, krakenPrice(l.price), qty)
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	d.add(at, kraken.Exchange, fmt.Sprintf(
		`{"channel":"book","type":%q,"data":[{"symbol":"BTC/USD","bids":%s,"asks":%s,"checksum":%d,"timestamp":%q}]}`,
		typ, wire(bids), wire(asks), krakenChecksum(d.kraken), ts(at-krakenLatency)))
	d.expectBook(at, kraken.Exchange, d.kraken, krakenPrice)
}

// krakenChecksum is Kraken's book checksum, written from its documentation
// (https://docs.kraken.com/api/docs/guides/spot-ws-book-v2) independently of the adapter's:
// CRC32 of the top 10 asks then the top 10 bids, each price and quantity without its "." and
// leading zeros.
func krakenChecksum(b book) uint32 {
	var s strings.Builder
	for _, side := range [][]level{b.asks, b.bids} {
		for _, l := range side[:min(10, len(side))] {
			for _, v := range []string{krakenPrice(l.price), l.qty} {
				s.WriteString(strings.TrimLeft(strings.ReplaceAll(v, ".", ""), "0"))
			}
		}
	}
	return crc32.ChecksumIEEE([]byte(s.String()))
}

// krakenTrade records a trade at the top of the book. side is the taker's.
func (d *demo) krakenTrade(at time.Duration, typ, side string) {
	d.krakenTradeID++
	price := d.kraken.asks[0].price
	if side == "sell" {
		price = d.kraken.bids[0].price
	}
	d.add(at, kraken.Exchange, fmt.Sprintf(
		`{"channel":"trade","type":%q,"data":[{"symbol":"BTC/USD","side":%q,"price":%s,"qty":0.01500000,"ord_type":"market","trade_id":%d,"timestamp":%q}]}`,
		typ, side, krakenPrice(price), 90_000_000+d.krakenTradeID, ts(at-krakenLatency)))
}

func (d *demo) krakenHeartbeat(at time.Duration) {
	d.add(at, kraken.Exchange, `{"channel":"heartbeat"}`)
}

// Coinbase: Advanced Trade WebSocket. Every message of a connection has the next sequence_num,
// which numberCoinbase sets once the entries are in time order.

func (d *demo) coinbaseMessage(at time.Duration, channel, events string) {
	d.add(at, coinbase.Exchange, fmt.Sprintf(`{"channel":%q,"client_id":"","timestamp":%q,%s,"events":%s}`,
		channel, ts(at-coinbaseLatency), seqPlaceholder, events))
}

func (d *demo) numberCoinbase() {
	var seq int64
	for i, e := range d.entries {
		switch {
		case e.exchange != coinbase.Exchange:
		case e.frame == "":
			seq = 0
		default:
			if e.gap {
				seq++
			}
			d.entries[i].frame = strings.Replace(e.frame, seqPlaceholder, fmt.Sprintf(`"sequence_num":%d`, seq), 1)
			seq++
		}
	}
}

func (d *demo) coinbaseConnect(at time.Duration) {
	d.add(at, coinbase.Exchange, "")
	subs := []string{`"heartbeats":["heartbeats"]`, `"level2":["BTC-USD"]`, `"market_trades":["BTC-USD"]`}
	for i := range subs {
		d.coinbaseMessage(at+time.Duration(100+10*i)*time.Millisecond, "subscriptions",
			fmt.Sprintf(`[{"subscriptions":{%s}}]`, strings.Join(subs[:i+1], ",")))
	}
	d.coinbase = coinbaseBook(0)
	d.coinbaseBook(at+200*time.Millisecond, "snapshot", d.coinbase.bids, d.coinbase.asks)
	d.coinbaseTrade(at+210*time.Millisecond, "snapshot", "sell")
}

func (d *demo) coinbaseSet(at time.Duration, next book) {
	bids, asks := diff(d.coinbase.bids, next.bids), diff(d.coinbase.asks, next.asks)
	d.coinbase = next
	d.coinbaseBook(at, "update", bids, asks)
}

func (d *demo) coinbaseBook(at time.Duration, typ string, bids, asks []level) {
	var parts []string
	for _, side := range []struct {
		name   string
		levels []level
	}{{"bid", bids}, {"offer", asks}} {
		for _, l := range side.levels {
			qty := l.qty
			if qty == "" {
				qty = "0"
			}
			parts = append(parts, fmt.Sprintf(`{"side":%q,"event_time":%q,"price_level":%q,"new_quantity":%q}`,
				side.name, ts(at-coinbaseLatency), coinbasePrice(l.price), qty))
		}
	}
	d.coinbaseMessage(at, "l2_data",
		fmt.Sprintf(`[{"type":%q,"product_id":"BTC-USD","updates":[%s]}]`, typ, strings.Join(parts, ",")))
	d.expectBook(at, coinbase.Exchange, d.coinbase, coinbasePrice)
}

// coinbaseTrade records a trade at the top of the book. side is the taker's; Coinbase reports
// the maker's.
func (d *demo) coinbaseTrade(at time.Duration, typ, side string) {
	d.coinbaseTradeID++
	price, maker := d.coinbase.asks[0].price, "SELL"
	if side == "sell" {
		price, maker = d.coinbase.bids[0].price, "BUY"
	}
	d.coinbaseMessage(at, "market_trades", fmt.Sprintf(
		`[{"type":%q,"trades":[{"product_id":"BTC-USD","trade_id":"%d","price":%q,"size":"0.02000000","side":%q,"time":%q}]}]`,
		typ, 800_000_000+d.coinbaseTradeID, coinbasePrice(price), maker, ts(at-coinbaseLatency)))
}

func (d *demo) coinbaseHeartbeat(at time.Duration) {
	d.coinbaseMessage(at, "heartbeats",
		fmt.Sprintf(`[{"current_time":%q,"heartbeat_counter":%d}]`, ts(at-coinbaseLatency), at/time.Second))
}

// coinbaseGap loses a message: the next one skips a sequence number.
func (d *demo) coinbaseGap(at time.Duration) {
	d.coinbaseHeartbeat(at)
	d.entries[len(d.entries)-1].gap = true
}

func sec(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// generateDemo plays the scenario in the package comment.
func generateDemo() *demo {
	d := &demo{}
	d.krakenConnect(0)
	d.coinbaseConnect(20 * time.Millisecond)

	coinbaseUp := func(at time.Duration) bool { return at < sec(30) || at >= sec(37.5) }
	for s := 1; s <= int(demoLength/time.Second); s++ {
		at := time.Duration(s) * time.Second
		d.krakenHeartbeat(at + 500*time.Millisecond)
		if coinbaseUp(at + 600*time.Millisecond) {
			d.coinbaseHeartbeat(at + 600*time.Millisecond)
		}
		// A trade every 3 s, alternating exchanges and sides.
		if s%3 == 0 {
			side := []string{"buy", "sell"}[s/3%2]
			if s/3%2 == 0 {
				d.krakenTrade(at+700*time.Millisecond, "update", side)
			} else if coinbaseUp(at + 700*time.Millisecond) {
				d.coinbaseTrade(at+700*time.Millisecond, "update", side)
			}
		}
		switch at {
		case sec(8):
			d.krakenSet(at, krakenBook(1300))
		case sec(10):
			d.krakenSet(at, krakenBook(1600))
		case sec(12):
			d.krakenSet(at, krakenBook(1200))
		case sec(14):
			d.krakenSet(at, krakenBook(0))
		case sec(18):
			d.coinbaseSet(at, coinbaseBook(1400))
			d.coinbaseSet(at+1500*time.Millisecond, coinbaseBook(1700))
		case sec(21):
			d.krakenSet(at, thinAsks(krakenBook(0)))
		case sec(23):
			d.coinbaseSet(at, coinbaseBook(0))
		case sec(25):
			d.krakenSet(at, krakenBook(0))
		case sec(28):
			d.krakenSet(at, krakenBook(1500))
		case sec(30):
			d.coinbaseGap(at)
		case sec(35):
			d.krakenSet(at, krakenBook(0))
		case sec(37):
			d.coinbaseConnect(at)
		}
	}
	slices.SortStableFunc(d.entries, func(a, b entry) int { return cmp.Compare(a.at, b.at) })
	d.numberCoinbase()
	return d
}

func (d *demo) ndjson(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := recording.NewWriter(&buf, slog.New(slog.DiscardHandler))
	for _, e := range d.entries {
		if e.frame == "" {
			w.Connected(e.exchange, demoStart.Add(e.at))
			continue
		}
		if !json.Valid([]byte(e.frame)) {
			t.Fatalf("invalid frame at %v: %s", e.at, e.frame)
		}
		w.Frame(e.exchange, demoStart.Add(e.at), []byte(e.frame))
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestDemoRecording(t *testing.T) {
	d := generateDemo()
	got := d.ndjson(t)
	if *update {
		if err := os.WriteFile(demoFile, got, 0o644); err != nil { //nolint:gosec // a fixture, read by everyone
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(demoFile) //nolint:gosec // a fixed path in the repository
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s is not what the scenario generates: run `make demo-fixture`", demoFile)
	}

	t.Run("replays through the adapters", func(t *testing.T) { replayDemo(t, d) })
}

// collected are the events of the two adapters, as text, with when they came.
type collected struct {
	books  map[string][]string
	resets []string
	trades int
}

type noObserver struct{}

func (noObserver) Reconnecting() {}

// replayDemo runs the real Kraken and Coinbase adapters on the demo recording for one pass,
// and checks every book they emit and every time they go out of sync.
func replayDemo(t *testing.T, d *demo) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.Real{}
		start := time.Now()
		r, err := recording.File(demoFile).Open()
		if err != nil {
			t.Fatal(err)
		}
		s, err := recording.Scan(r)
		_ = r.Close()
		if err != nil {
			t.Fatal(err)
		}
		tl, err := replay.NewTimeline(start, s.First, s.Last, 1, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		log := slog.New(slog.DiscardHandler)
		connector := func(ex string) exchange.Connector {
			noJitter := func(time.Duration) time.Duration { return 0 }
			backoff := exchange.NewBackoff(500*time.Millisecond, 30*time.Second, noJitter)
			return exchange.NewReconnector("replay", replay.NewDialer(ex, recording.File(demoFile), tl, clk), clk, backoff, noObserver{}, log)
		}
		cfgK := kraken.Config{Symbols: []string{"BTC-USD"}, Depth: 50, IdleTimeout: 10 * time.Second}
		krakenSrc, err := kraken.New(cfgK, connector(kraken.Exchange), clk, log)
		if err != nil {
			t.Fatal(err)
		}
		cfgC := coinbase.Config{Symbols: []string{"BTC-USD"}, Depth: 50, IdleTimeout: 10 * time.Second}
		coinbaseSrc, err := coinbase.New(cfgC, connector(coinbase.Exchange), clk, log)
		if err != nil {
			t.Fatal(err)
		}

		// One pass, and a little of the next.
		ctx, cancel := context.WithTimeout(t.Context(), tl.Period()+time.Second)
		defer cancel()
		events := make(chan exchange.Event)
		var wg sync.WaitGroup
		for _, src := range []exchange.MarketSource{krakenSrc, coinbaseSrc} {
			wg.Go(func() {
				if err := src.Run(ctx, events); err != nil {
					t.Errorf("Run() error = %v", err)
				}
			})
		}
		go func() { wg.Wait(); close(events) }()

		got := collected{books: map[string][]string{}}
		for ev := range events {
			at := time.Since(start).Seconds()
			switch ev := ev.(type) {
			case exchange.BookUpdate:
				got.books[ev.Exchange] = append(got.books[ev.Exchange],
					fmt.Sprintf("%6.3f %s %s/%s", at, ev.Exchange, ev.Bids[0].Price, ev.Asks[0].Price))
			case exchange.BookReset:
				// Leaving out those of the shutdown at the end of the test.
				if at < tl.Period().Seconds() {
					got.resets = append(got.resets, fmt.Sprintf("%6.3f %s %s", at, ev.Exchange, ev.Reason))
				}
			case exchange.Trade:
				got.trades++
			}
		}

		// Every book of the first pass, then the snapshots of the second.
		passTwo := func(ex string) string {
			for _, b := range d.books {
				if strings.Contains(b, " "+ex+" ") {
					var at float64
					_, _ = fmt.Sscanf(b, "%f", &at)
					return fmt.Sprintf("%6.3f%s", at+tl.Period().Seconds(), b[6:])
				}
			}
			return ""
		}
		for _, ex := range []string{kraken.Exchange, coinbase.Exchange} {
			var want []string
			for _, b := range d.books {
				if strings.Contains(b, " "+ex+" ") {
					want = append(want, b)
				}
			}
			want = append(want, passTwo(ex))
			if !slices.Equal(got.books[ex], want) {
				t.Errorf("%s books:\n%s\nwant:\n%s", ex, strings.Join(got.books[ex], "\n"), strings.Join(want, "\n"))
			}
		}
		// The scripted sequence gap, then each exchange's connection ending with the pass.
		wantResets := []string{
			"30.000 coinbase sequence",
			"45.500 kraken reconnect",
			"45.700 coinbase reconnect", // after its last trade
		}
		if !slices.Equal(got.resets, wantResets) {
			t.Errorf("resets:\n%s\nwant:\n%s", strings.Join(got.resets, "\n"), strings.Join(wantResets, "\n"))
		}
		if got.trades == 0 {
			t.Error("no trades")
		}
	})
}
