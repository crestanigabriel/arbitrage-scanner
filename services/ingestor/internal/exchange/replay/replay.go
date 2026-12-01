// Package replay plays a recording (internal/recording) back as if the exchanges were sending
// it now.
//
// Replay happens at the transport: a Dialer opens Conns that return the recorded frames at
// their recorded pace, and the real exchange adapters read them. So a replay runs the same
// parsing, checksums, sequence checks, resyncs and reconnects as a live feed, and the adapters
// don't know the difference. Each recorded connection is one Conn: a Conn ends where the
// recording's next connection starts, and the adapter's reconnect dials the next one. At the
// end of the recording the replay starts over, after a short gap, for as long as it runs.
//
// One Timeline maps recorded time to wall time for every exchange, so frames that the
// exchanges sent at the same moment are replayed at the same moment: cross-exchange spreads
// depend on it.
package replay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/clock"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/exchange"
	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/recording"
)

// Timeline maps the recorded time of an entry to the wall time it is replayed at. Pass n of
// the recording starts at start + n·period, and within a pass recorded durations are divided
// by the speed.
type Timeline struct {
	start  time.Time     // wall time of the first entry of pass 0
	first  time.Time     // recorded time of the first entry
	length time.Duration // from the first to the last entry, at replay speed
	gap    time.Duration // between the last entry of a pass and the first of the next
	speed  float64
}

// NewTimeline returns the Timeline of a recording whose entries span first to last, replayed
// from start at speed (2 is twice as fast), with gap between two passes.
func NewTimeline(start, first, last time.Time, speed float64, gap time.Duration) (Timeline, error) {
	if !(speed > 0) {
		return Timeline{}, fmt.Errorf("replay: speed %v is not positive", speed)
	}
	if gap <= 0 {
		return Timeline{}, fmt.Errorf("replay: gap %v is not positive", gap)
	}
	if last.Before(first) {
		return Timeline{}, errors.New("replay: last entry before the first")
	}
	// Wall time only, no monotonic reading: the exchange times Rebase computes are wall times,
	// compared with the wall times the services stamp on receipt. On the monotonic clock, frames
	// would drift from them whenever the wall clock is adjusted (NTP, or a VM syncing its
	// clock), and the replayed lag with them.
	t := Timeline{start: start.Round(0), first: first, gap: gap, speed: speed}
	t.length = t.scale(last.Sub(first))
	return t, nil
}

func (t Timeline) scale(d time.Duration) time.Duration {
	return time.Duration(float64(d) / t.speed)
}

// Period is how long one pass takes, gap included.
func (t Timeline) Period() time.Duration { return t.length + t.gap }

// Due returns when an entry recorded at recorded is replayed in pass.
func (t Timeline) Due(recorded time.Time, pass int) time.Time {
	return t.start.Add(time.Duration(pass)*t.Period() + t.scale(recorded.Sub(t.first)))
}

// Rebase moves a recorded time into pass. Exchange timestamps go through it, so that a
// replay's lag is the recorded lag (divided by the speed), not the recording's age.
func (t Timeline) Rebase(recorded time.Time, pass int) time.Time {
	if recorded.IsZero() {
		return recorded
	}
	return t.Due(recorded, pass)
}

// Opener opens a recording from its start. recording.File implements it.
type Opener interface {
	Open() (io.ReadCloser, error)
}

// ErrEndOfConnection ends a Conn where the recorded connection ended: at the next connection
// of the same exchange, or at the end of the recording.
var ErrEndOfConnection = fmt.Errorf("replay: end of the recorded connection: %w", io.EOF)

// errClosed is returned by a Conn used after Close.
var errClosed = errors.New("replay: connection closed")

// Dialer replays the recorded connections of one exchange, one per Dial, looping over the
// recording. Its Conns are used one at a time, as the Reconnector does.
type Dialer struct {
	exchange string
	opener   Opener
	timeline Timeline
	clock    clock.Clock

	mu      sync.Mutex
	src     io.ReadCloser // nil before the first Dial and after the end of a pass
	rd      *recording.Reader
	pass    int              // of the entries rd returns
	pending *recording.Entry // the connect entry a Conn stopped at

	read atomic.Int64 // the pass of the last frame a Conn returned
}

var (
	_ exchange.Dialer = (*Dialer)(nil)
	_ PassSource      = (*Dialer)(nil)
)

// Pass implements PassSource: the pass of the last frame read from the Dialer's Conns. It moves
// on with the first frame of a pass, not when the next pass is dialed.
func (d *Dialer) Pass() int { return int(d.read.Load()) }

// NewDialer returns a Dialer of the exchange's connections in the recording opener opens.
func NewDialer(exchangeName string, opener Opener, tl Timeline, clk clock.Clock) *Dialer {
	return &Dialer{exchange: exchangeName, opener: opener, timeline: tl, clock: clk, pass: -1}
}

// Dial implements exchange.Dialer. It skips what is left of the previous connection, then
// waits until the next recorded connection is due, as if the dial completed then. url is not
// used.
func (d *Dialer) Dial(ctx context.Context, _ string) (exchange.Conn, error) {
	connect, pass, err := d.nextConnection()
	if err != nil {
		return nil, err
	}
	if err := wait(ctx, d.clock, d.timeline.Due(connect.Time, pass)); err != nil {
		d.mu.Lock()
		d.pending = &connect // dial it again next time
		d.mu.Unlock()
		return nil, err
	}
	return &Conn{d: d, pass: pass}, nil
}

// nextConnection moves to the next connect entry of this exchange and returns it with its pass.
func (d *Dialer) nextConnection() (recording.Entry, int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if e := d.pending; e != nil {
		d.pending = nil
		return *e, d.pass, nil
	}
	for searched := 0; ; {
		e, err := d.next()
		switch {
		case errors.Is(err, io.EOF):
			// A whole pass without a connection is a recording without this exchange. Two ends
			// of a pass cover a Dial that starts mid-pass.
			if searched++; searched > 1 {
				return recording.Entry{}, 0, exchange.Permanent(fmt.Errorf("replay: no %s connection in the recording", d.exchange))
			}
		case err != nil:
			return recording.Entry{}, 0, exchange.Permanent(err)
		case e.Connect:
			return e, d.pass, nil
		}
	}
}

// next returns the next entry of this exchange, opening the recording again at the start of a
// pass. It returns io.EOF once at the end of each pass.
func (d *Dialer) next() (recording.Entry, error) {
	if d.src == nil {
		src, err := d.opener.Open()
		if err != nil {
			return recording.Entry{}, err
		}
		d.src, d.rd = src, recording.NewReader(src)
		d.pass++
	}
	for {
		e, err := d.rd.Next()
		if err != nil {
			_ = d.src.Close()
			d.src, d.rd = nil, nil
			return recording.Entry{}, err
		}
		if e.Exchange == d.exchange {
			return e, nil
		}
	}
}

// wait blocks until clk reaches due, or ctx is done.
func wait(ctx context.Context, clk clock.Clock, due time.Time) error {
	d := due.Sub(clk.Now())
	if d <= 0 {
		return ctx.Err()
	}
	t := clk.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Conn replays one recorded connection. It implements exchange.Conn. Like a network
// connection, it is read by one goroutine at a time.
type Conn struct {
	d    *Dialer
	pass int

	mu     sync.Mutex
	closed bool
	ended  bool
}

var _ exchange.Conn = (*Conn)(nil)

// Read implements exchange.Conn: it returns the next recorded frame once it is due, and
// ErrEndOfConnection where the recorded connection ended.
func (c *Conn) Read(ctx context.Context) ([]byte, error) {
	e, err := c.entry()
	if err != nil {
		return nil, err
	}
	if err := wait(ctx, c.d.clock, c.d.timeline.Due(e.Time, c.pass)); err != nil {
		return nil, err // the connection is over; the next Dial skips the rest of it
	}
	c.d.read.Store(int64(c.pass))
	return e.Frame, nil
}

func (c *Conn) entry() (recording.Entry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.closed:
		return recording.Entry{}, errClosed
	case c.ended:
		return recording.Entry{}, ErrEndOfConnection
	}
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	e, err := c.d.next()
	switch {
	case errors.Is(err, io.EOF):
		err = ErrEndOfConnection
	case err != nil:
	case e.Connect:
		c.d.pending = &e
		err = ErrEndOfConnection
	default:
		return e, nil
	}
	c.ended = true
	return recording.Entry{}, err
}

// Write implements exchange.Conn. The recording already holds the exchange's answers, so what
// the adapter sends (its subscriptions) goes nowhere.
func (c *Conn) Write(context.Context, []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errClosed
	}
	return nil
}

// Close implements exchange.Conn.
func (c *Conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

// PassSource tells which pass of the recording a source's events come from. The replay Dialer
// that feeds the source implements it.
type PassSource interface {
	// Pass is the pass of the frame read last.
	Pass() int
}

// Rebase wraps src so that what it emits looks like it happened in the pass it was replayed
// in, as passes tells:
//   - The exchange time of every book and trade moves into the pass (Timeline.Rebase). The
//     other times are already the replay's own: the adapters stamp received times with the
//     clock, and the pipeline stamps publish times.
//   - Trade ids get the pass number. Every pass replays the same trades, and JetStream would
//     otherwise drop them as duplicates of the previous pass's.
//
// The pass comes from the frames, not from the clock: a replay running late, past the gap
// between passes, still rebases the end of a pass into that pass, and its trades never take
// the next pass's ids.
func Rebase(src exchange.MarketSource, tl Timeline, passes PassSource) exchange.MarketSource {
	return &rebased{src: src, timeline: tl, passes: passes}
}

type rebased struct {
	src      exchange.MarketSource
	timeline Timeline
	passes   PassSource
}

// Run implements exchange.MarketSource.
func (r *rebased) Run(ctx context.Context, out chan<- exchange.Event) error {
	in := make(chan exchange.Event)
	errc := make(chan error, 1)
	go func() {
		errc <- r.src.Run(ctx, in)
		close(in)
	}()
	for ev := range in {
		// Once ctx is done Send gives up, and the loop drains in until src returns.
		exchange.Send(ctx, out, r.rebase(ev))
	}
	return <-errc
}

func (r *rebased) rebase(ev exchange.Event) exchange.Event {
	pass := r.passes.Pass()
	switch ev := ev.(type) {
	case exchange.BookUpdate:
		ev.ExchangeTime = r.timeline.Rebase(ev.ExchangeTime, pass)
		return ev
	case exchange.Trade:
		ev.ExchangeTime = r.timeline.Rebase(ev.ExchangeTime, pass)
		ev.TradeID = fmt.Sprintf("%s.pass%d", ev.TradeID, pass)
		return ev
	default:
		return ev
	}
}
