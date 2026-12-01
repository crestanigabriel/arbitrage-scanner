package exchange

import (
	"context"
	"time"

	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/clock"
)

// FrameRecorder keeps what an exchange sends, for a later replay. *recording.Writer implements
// it.
type FrameRecorder interface {
	// Connected records that a new connection to exchange starts here.
	Connected(exchange string, at time.Time)
	// Frame records one message received from exchange.
	Frame(exchange string, at time.Time, frame []byte)
}

// WithRecording wraps d so that every connection it opens records its start and every message
// read from it, stamped with clk. The adapters are unaware of it: they read the same messages.
func WithRecording(d Dialer, exchange string, rec FrameRecorder, clk clock.Clock) Dialer {
	return &recordingDialer{dialer: d, exchange: exchange, rec: rec, clock: clk}
}

type recordingDialer struct {
	dialer   Dialer
	exchange string
	rec      FrameRecorder
	clock    clock.Clock
}

// Dial implements Dialer.
func (d *recordingDialer) Dial(ctx context.Context, url string) (Conn, error) {
	conn, err := d.dialer.Dial(ctx, url)
	if err != nil {
		return nil, err
	}
	d.rec.Connected(d.exchange, d.clock.Now())
	return &recordingConn{Conn: conn, d: d}, nil
}

type recordingConn struct {
	Conn
	d *recordingDialer
}

// Read implements Conn.
func (c *recordingConn) Read(ctx context.Context) ([]byte, error) {
	msg, err := c.Conn.Read(ctx)
	if err == nil {
		c.d.rec.Frame(c.d.exchange, c.d.clock.Now(), msg)
	}
	return msg, err
}
