package exchange_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/clock/clocktest"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/exchange"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/exchange/exchangetest"
)

type recorded struct {
	exchange string
	at       time.Time
	frame    string // "" for a connect
}

type fakeRecorder struct {
	mu      sync.Mutex
	entries []recorded
}

func (r *fakeRecorder) Connected(ex string, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries = append(r.entries, recorded{ex, at, ""})
}

func (r *fakeRecorder) Frame(ex string, at time.Time, frame []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries = append(r.entries, recorded{ex, at, string(frame)})
}

func TestWithRecording(t *testing.T) {
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	clk := clocktest.NewFake(start)
	inner := exchangetest.NewDialer()
	rec := &fakeRecorder{}
	d := exchange.WithRecording(inner, "kraken", rec, clk)

	// A failed dial records nothing.
	inner.Results <- exchangetest.DialResult{Err: errors.New("refused")}
	if _, err := d.Dial(t.Context(), "wss://example"); err == nil {
		t.Fatal("Dial() succeeded, want the inner error")
	}

	conn := exchangetest.NewConn()
	inner.Results <- exchangetest.DialResult{Conn: conn}
	c, err := d.Dial(t.Context(), "wss://example")
	if err != nil {
		t.Fatal(err)
	}
	conn.Push("a")
	clk.Advance(time.Second)
	conn.Push("b")
	for _, want := range []string{"a", "b"} {
		if msg, err := c.Read(t.Context()); err != nil || string(msg) != want {
			t.Fatalf("Read() = %q, %v, want %q", msg, err, want)
		}
	}
	// What is written is not recorded: a replay doesn't need the subscribe requests.
	if err := c.Write(t.Context(), []byte("subscribe")); err != nil {
		t.Fatal(err)
	}
	// A failed read records nothing.
	conn.Fail(errors.New("reset"))
	if _, err := c.Read(t.Context()); err == nil {
		t.Fatal("Read() succeeded, want the inner error")
	}

	want := []recorded{
		{"kraken", start, ""},
		{"kraken", start.Add(time.Second), "a"},
		{"kraken", start.Add(time.Second), "b"},
	}
	if len(rec.entries) != len(want) {
		t.Fatalf("recorded %+v, want %+v", rec.entries, want)
	}
	for i := range want {
		if g := rec.entries[i]; g.exchange != want[i].exchange || !g.at.Equal(want[i].at) || g.frame != want[i].frame {
			t.Errorf("entry %d = %+v, want %+v", i, g, want[i])
		}
	}
	if got := conn.Written(); len(got) != 1 || got[0] != "subscribe" {
		t.Errorf("written = %q, want the subscribe passed through", got)
	}
}
