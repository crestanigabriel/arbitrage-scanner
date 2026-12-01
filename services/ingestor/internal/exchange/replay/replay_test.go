package replay_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/clock"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/exchange"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/exchange/replay"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/recording"
)

var rec0 = time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC) // when the test recordings start

func TestTimeline(t *testing.T) {
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	// 40 s recorded, replayed twice as fast: 20 s per pass, plus a 2 s gap.
	tl, err := replay.NewTimeline(start, rec0, rec0.Add(40*time.Second), 2, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := tl.Period(); got != 22*time.Second {
		t.Errorf("Period() = %v, want 22s", got)
	}
	dues := []struct {
		recorded time.Duration
		pass     int
		want     time.Duration
	}{
		{0, 0, 0},
		{10 * time.Second, 0, 5 * time.Second},
		{40 * time.Second, 0, 20 * time.Second},
		{0, 1, 22 * time.Second},
		{10 * time.Second, 3, 71 * time.Second},
	}
	for _, d := range dues {
		if got := tl.Due(rec0.Add(d.recorded), d.pass); !got.Equal(start.Add(d.want)) {
			t.Errorf("Due(+%v, %d) = +%v, want +%v", d.recorded, d.pass, got.Sub(start), d.want)
		}
	}
	// An exchange time 1 s before the entry that carried it stays 0.5 s before it in pass 1.
	if got := tl.Rebase(rec0.Add(9*time.Second), 1); !got.Equal(start.Add(26500 * time.Millisecond)) {
		t.Errorf("Rebase() = +%v, want +26.5s", got.Sub(start))
	}
	// Dues are wall times: a timer armed with due.Sub(now) then fires at the wall time of due,
	// even after the wall clock was adjusted.
	monotonic, err := replay.NewTimeline(time.Now(), rec0, rec0.Add(time.Second), 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if due := monotonic.Due(rec0, 0); strings.Contains(due.String(), " m=") {
		t.Errorf("Due() = %v carries a monotonic clock reading", due)
	}
	if got := tl.Rebase(time.Time{}, 1); !got.IsZero() {
		t.Errorf("Rebase(zero) = %v, want zero", got)
	}

	for _, bad := range []struct {
		speed float64
		gap   time.Duration
		last  time.Time
	}{{0, time.Second, rec0}, {-1, time.Second, rec0}, {1, 0, rec0}, {1, time.Second, rec0.Add(-time.Second)}} {
		if _, err := replay.NewTimeline(start, rec0, bad.last, bad.speed, bad.gap); err == nil {
			t.Errorf("NewTimeline(speed %v, gap %v, last %v) succeeded", bad.speed, bad.gap, bad.last)
		}
	}
}

// memory is an in-memory recording, built entry by entry.
type memory struct {
	buf   bytes.Buffer
	w     *recording.Writer
	opens int
}

func newMemory() *memory {
	m := &memory{}
	m.w = recording.NewWriter(&m.buf, slog.New(slog.DiscardHandler))
	return m
}

func (m *memory) connect(ex string, at time.Duration) *memory {
	m.w.Connected(ex, rec0.Add(at))
	return m
}

func (m *memory) frame(ex string, at time.Duration, frame string) *memory {
	m.w.Frame(ex, rec0.Add(at), []byte(frame))
	return m
}

func (m *memory) Open() (io.ReadCloser, error) {
	if err := m.w.Flush(); err != nil {
		return nil, err
	}
	m.opens++
	return io.NopCloser(bytes.NewReader(m.buf.Bytes())), nil
}

func (m *memory) timeline(t *testing.T, gap time.Duration) replay.Timeline {
	t.Helper()
	r, _ := m.Open()
	s, err := recording.Scan(r)
	if err != nil {
		t.Fatal(err)
	}
	tl, err := replay.NewTimeline(time.Now(), s.First, s.Last, 1, gap)
	if err != nil {
		t.Fatal(err)
	}
	return tl
}

// read reads one frame and checks what it is and when it came.
func read(t *testing.T, c exchange.Conn, start time.Time, want string, at time.Duration) {
	t.Helper()
	msg, err := c.Read(t.Context())
	if err != nil {
		t.Fatalf("Read() error = %v, want %q", err, want)
	}
	if string(msg) != want || time.Since(start) != at {
		t.Errorf("Read() = %q at +%v, want %q at +%v", msg, time.Since(start), want, at)
	}
}

func readEnd(t *testing.T, c exchange.Conn) {
	t.Helper()
	if msg, err := c.Read(t.Context()); !errors.Is(err, replay.ErrEndOfConnection) || !errors.Is(err, io.EOF) {
		t.Fatalf("Read() = %q, %v, want the end of the connection", msg, err)
	}
}

func dial(t *testing.T, d *replay.Dialer, start time.Time, at time.Duration) exchange.Conn {
	t.Helper()
	c, err := d.Dial(t.Context(), "ignored")
	if err != nil {
		t.Fatalf("Dial() error = %v", err)
	}
	if time.Since(start) != at {
		t.Errorf("Dial() returned at +%v, want +%v", time.Since(start), at)
	}
	return c
}

func TestDialerReplaysEachConnectionAndLoops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemory().
			connect("kraken", 0).
			connect("coinbase", 0).
			frame("kraken", time.Second, `"k1"`).
			frame("coinbase", 1500*time.Millisecond, `"c1"`).
			frame("kraken", 2*time.Second, `"k2"`).
			connect("kraken", 5*time.Second). // a reconnect
			frame("kraken", 6*time.Second, `"k3"`)
		start := time.Now()
		tl := m.timeline(t, 2*time.Second) // a pass is 6 s + 2 s
		d := replay.NewDialer("kraken", m, tl, clock.Real{})

		c := dial(t, d, start, 0)
		read(t, c, start, `"k1"`, time.Second)
		passIs(t, d, 0)
		if err := c.Write(t.Context(), []byte("subscribe")); err != nil {
			t.Errorf("Write() error = %v", err)
		}
		read(t, c, start, `"k2"`, 2*time.Second)
		readEnd(t, c) // the recorded connection ended here
		readEnd(t, c)
		_ = c.Close()

		// The next connection is dialed when it was recorded.
		c = dial(t, d, start, 5*time.Second)
		read(t, c, start, `"k3"`, 6*time.Second)
		readEnd(t, c) // the end of the recording
		_ = c.Close()

		// The next pass starts 8 s after the first. Its events belong to it from its first frame.
		c = dial(t, d, start, 8*time.Second)
		passIs(t, d, 0)
		read(t, c, start, `"k1"`, 9*time.Second)
		passIs(t, d, 1)
		if m.opens != 3 { // the timeline's scan, then one per pass
			t.Errorf("opened the recording %d times, want 3", m.opens)
		}
	})
}

func passIs(t *testing.T, d *replay.Dialer, want int) {
	t.Helper()
	if got := d.Pass(); got != want {
		t.Errorf("Pass() = %d, want %d", got, want)
	}
}

// A replay running late, past the gap between passes, still reads the end of a pass as that
// pass: Rebase must not move it into the next one.
func TestPassFollowsTheFramesNotTheClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemory().
			connect("kraken", 0).
			frame("kraken", time.Second, `"k1"`).
			frame("kraken", 2*time.Second, `"k2"`)
		start := time.Now()
		d := replay.NewDialer("kraken", m, m.timeline(t, time.Second), clock.Real{}) // a pass is 2 s + 1 s

		c := dial(t, d, start, 0)
		read(t, c, start, `"k1"`, time.Second)
		time.Sleep(4 * time.Second) // held up until +5 s, in the second pass's time
		read(t, c, start, `"k2"`, 5*time.Second)
		passIs(t, d, 0)
		readEnd(t, c)
		_ = c.Close()

		c = dial(t, d, start, 5*time.Second) // pass 1's connect was due at +3 s
		read(t, c, start, `"k1"`, 5*time.Second)
		passIs(t, d, 1)
	})
}

func TestDialSkipsTheRestOfAnAbandonedConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemory().
			connect("kraken", 0).
			frame("kraken", time.Second, `"k1"`).
			frame("kraken", 2*time.Second, `"k2"`).
			connect("kraken", 5*time.Second).
			frame("kraken", 6*time.Second, `"k3"`)
		start := time.Now()
		d := replay.NewDialer("kraken", m, m.timeline(t, time.Second), clock.Real{})

		c := dial(t, d, start, 0)
		read(t, c, start, `"k1"`, time.Second)
		// The adapter gives up on the connection (a checksum failure, say) and redials.
		_ = c.Close()
		if _, err := c.Read(t.Context()); err == nil {
			t.Error("Read() after Close succeeded")
		}
		if err := c.Write(t.Context(), nil); err == nil {
			t.Error("Write() after Close succeeded")
		}
		c = dial(t, d, start, 5*time.Second)
		read(t, c, start, `"k3"`, 6*time.Second)
	})
}

func TestReadIsCancelledWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemory().connect("kraken", 0).frame("kraken", time.Hour, `"late"`)
		d := replay.NewDialer("kraken", m, m.timeline(t, time.Second), clock.Real{})
		c, err := d.Dial(t.Context(), "")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if _, err := c.Read(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Read() error = %v, want the context's", err)
		}
	})
}

func TestDialFailsForAnExchangeNotRecorded(t *testing.T) {
	m := newMemory().connect("kraken", 0).frame("kraken", time.Second, `"k1"`)
	tl, err := replay.NewTimeline(time.Now(), rec0, rec0.Add(time.Second), 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = replay.NewDialer("coinbase", m, tl, clock.Real{}).Dial(t.Context(), "")
	if _, ok := errors.AsType[*exchange.PermanentError](err); !ok || !strings.Contains(err.Error(), "no coinbase connection") {
		t.Errorf("Dial() error = %v, want a permanent error", err)
	}
}

// fixedPass is a PassSource that always tells the same pass.
type fixedPass int

func (p fixedPass) Pass() int { return int(p) }

// scripted is a MarketSource that emits fixed events.
type scripted []exchange.Event

func (s scripted) Run(ctx context.Context, out chan<- exchange.Event) error {
	for _, e := range s {
		exchange.Send(ctx, out, e)
	}
	return errors.New("done")
}

func TestRebase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		tl, err := replay.NewTimeline(start, rec0, rec0.Add(10*time.Second), 1, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		// Pass 1 starts at +11 s. The wall clock is in pass 2 already, but the events come from
		// pass 1's frames, which the replay serves late: they stay in pass 1.
		time.Sleep(25 * time.Second)
		received := time.Now()
		src := replay.Rebase(scripted{
			exchange.BookUpdate{Exchange: "kraken", ExchangeTime: rec0.Add(time.Second), ReceivedTime: received},
			exchange.Trade{Exchange: "kraken", TradeID: "42", ExchangeTime: rec0.Add(2 * time.Second), ReceivedTime: received},
			exchange.BookReset{Exchange: "kraken", Reason: exchange.ResetReconnect},
		}, tl, fixedPass(1))

		out := make(chan exchange.Event, 3)
		if err := src.Run(t.Context(), out); err == nil || err.Error() != "done" {
			t.Errorf("Run() = %v, want the source's error", err)
		}
		close(out)
		var got []exchange.Event
		for e := range out {
			got = append(got, e)
		}
		if len(got) != 3 {
			t.Fatalf("got %d events, want 3", len(got))
		}
		if b := got[0].(exchange.BookUpdate); !b.ExchangeTime.Equal(start.Add(12*time.Second)) || !b.ReceivedTime.Equal(received) {
			t.Errorf("book exchange time +%v, received %v; want +12s and unchanged", b.ExchangeTime.Sub(start), b.ReceivedTime)
		}
		if tr := got[1].(exchange.Trade); !tr.ExchangeTime.Equal(start.Add(13*time.Second)) || tr.TradeID != "42.pass1" {
			t.Errorf("trade exchange time +%v, id %q; want +13s and 42.pass1", tr.ExchangeTime.Sub(start), tr.TradeID)
		}
		if _, ok := got[2].(exchange.BookReset); !ok {
			t.Errorf("event 2 = %T, want the BookReset unchanged", got[2])
		}
	})
}
