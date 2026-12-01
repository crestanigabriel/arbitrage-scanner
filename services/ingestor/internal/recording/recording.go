// Package recording reads and writes recordings of what the exchanges sent: NDJSON, one entry
// per line, gzipped when the file name ends in .gz.
//
//	{"ts":"2026-12-01T10:00:00.1Z","exchange":"kraken","event":"connect"}
//	{"ts":"2026-12-01T10:00:00.2Z","exchange":"kraken","frame":{"channel":"heartbeat"}}
//
// A connect entry starts each connection, so a replay can redial where the recording did. A
// frame entry holds one message as received, timestamped on receipt. Frames are JSON for every
// exchange spoken to, and are kept as compacted JSON: the same values and the same number text,
// without the whitespace (and with <, > and & escaped). One that is not valid JSON is kept as a
// "text" string instead, byte for byte.
package recording

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

const eventConnect = "connect"

// Entry is one line of a recording.
type Entry struct {
	Time     time.Time
	Exchange string
	// Connect is true for the start of a connection, false for a frame.
	Connect bool
	// Frame is the message as received; nil for a connect.
	Frame []byte
}

// line is the JSON form of an Entry.
type line struct {
	TS       time.Time       `json:"ts"`
	Exchange string          `json:"exchange"`
	Event    string          `json:"event,omitempty"`
	Frame    json.RawMessage `json:"frame,omitempty"`
	Text     *string         `json:"text,omitempty"`
}

// Writer appends entries to a recording. It is safe for concurrent use: every exchange's
// connection writes to the same one. It implements exchange.FrameRecorder.
//
// A failed write must not stop the live feed, so it is logged, and the Writer then drops every
// later entry: a recording with a hole in it would replay as something that never happened.
// Flush reports the error.
type Writer struct {
	log *slog.Logger

	mu  sync.Mutex
	w   *bufio.Writer
	err error
}

// NewWriter returns a Writer appending to w.
func NewWriter(w io.Writer, log *slog.Logger) *Writer {
	return &Writer{w: bufio.NewWriterSize(w, 1<<20), log: log}
}

// Connected records the start of a connection to exchange.
func (w *Writer) Connected(exchange string, at time.Time) {
	w.write(line{TS: at.UTC(), Exchange: exchange, Event: eventConnect})
}

// Frame records one message received from exchange.
func (w *Writer) Frame(exchange string, at time.Time, frame []byte) {
	l := line{TS: at.UTC(), Exchange: exchange}
	if json.Valid(frame) {
		l.Frame = frame
	} else {
		text := string(frame)
		l.Text = &text
	}
	w.write(l)
}

func (w *Writer) write(l line) {
	// Encoding outside the lock: a 4 MB Coinbase snapshot shouldn't hold up the other exchange.
	b, err := json.Marshal(l)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return
	}
	if err == nil {
		_, err = w.w.Write(append(b, '\n'))
	}
	if err != nil {
		w.err = fmt.Errorf("recording: %w", err)
		w.log.Error("recording failed: nothing more is recorded", "error", err)
	}
}

// Flush writes what is buffered and returns the first error the Writer met.
func (w *Writer) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err == nil {
		if err := w.w.Flush(); err != nil {
			w.err = fmt.Errorf("recording: %w", err)
		}
	}
	return w.err
}

// Reader reads the entries of a recording in order. A line may be as long as it needs to be:
// a Coinbase book snapshot is one frame of several MB.
//
// A recording whose writer didn't stop cleanly (killed, or crashed) ends part-way through an
// entry, or without its gzip trailer. The Reader ends it at its last whole entry, as if that
// were the end, and Truncated reports it.
type Reader struct {
	dec       *json.Decoder
	n         int // entries read, for error messages
	truncated bool
}

// NewReader returns a Reader of r, which is already decompressed.
func NewReader(r io.Reader) *Reader { return &Reader{dec: json.NewDecoder(r)} }

// Next returns the next entry, or io.EOF after the last one.
func (r *Reader) Next() (Entry, error) {
	var l line
	if err := r.dec.Decode(&l); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			r.truncated = true
			return Entry{}, io.EOF
		}
		if errors.Is(err, io.EOF) {
			return Entry{}, io.EOF
		}
		return Entry{}, fmt.Errorf("recording: entry %d: %w", r.n+1, err)
	}
	r.n++
	e := Entry{Time: l.TS, Exchange: l.Exchange}
	frames := 0
	if l.Frame != nil {
		e.Frame = l.Frame
		frames++
	}
	if l.Text != nil {
		e.Frame = []byte(*l.Text)
		frames++
	}
	switch {
	case l.TS.IsZero() || l.Exchange == "":
		return Entry{}, fmt.Errorf("recording: entry %d: no ts or exchange", r.n)
	case l.Event == eventConnect && frames == 0:
		e.Connect = true
	case l.Event == "" && frames == 1:
	default:
		return Entry{}, fmt.Errorf("recording: entry %d: want a connect event, a frame or a text", r.n)
	}
	return e, nil
}

// Truncated reports whether the recording ended part-way through an entry: Next returned
// io.EOF at its last whole entry.
func (r *Reader) Truncated() bool { return r.truncated }

// Summary describes a whole recording.
type Summary struct {
	First, Last time.Time // the earliest and latest entry
	Exchanges   []string  // sorted
	Truncated   bool      // the recording ends part-way through an entry (Reader.Truncated)
}

// Scan reads every entry of r and summarizes them. It fails on an empty recording.
func Scan(r io.Reader) (Summary, error) {
	var s Summary
	rd := NewReader(r)
	for {
		e, err := rd.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return Summary{}, err
		}
		if s.First.IsZero() || e.Time.Before(s.First) {
			s.First = e.Time
		}
		if e.Time.After(s.Last) {
			s.Last = e.Time
		}
		if !slices.Contains(s.Exchanges, e.Exchange) {
			s.Exchanges = append(s.Exchanges, e.Exchange)
		}
	}
	if len(s.Exchanges) == 0 {
		return Summary{}, errors.New("recording: no entries")
	}
	slices.Sort(s.Exchanges)
	s.Truncated = rd.Truncated()
	return s, nil
}

// Create creates the recording file path, gzipped when it ends in .gz. It never overwrites a
// file: an existing one may be another recording. Closing the returned closer flushes the
// Writer and closes the file.
func Create(path string, log *slog.Logger) (*Writer, io.Closer, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644) //nolint:gosec // the operator's own RECORD_FILE, readable like any file they create
	if errors.Is(err, fs.ErrExist) {
		return nil, nil, fmt.Errorf("recording: %s already exists, and a recording never overwrites a file", path)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("recording: %w", err)
	}
	var out io.Writer = f
	var gz *gzip.Writer
	if isGzip(path) {
		gz = gzip.NewWriter(f)
		out = gz
	}
	w := NewWriter(out, log)
	closeAll := closerFunc(func() error {
		err := w.Flush()
		if gz != nil {
			err = errors.Join(err, gz.Close())
		}
		return errors.Join(err, f.Close())
	})
	return w, closeAll, nil
}

// File opens the recording at a path, any number of times: a replay reads it again on every
// pass.
type File string

// Open opens the recording, decompressing it when its name ends in .gz.
func (p File) Open() (io.ReadCloser, error) {
	f, err := os.Open(string(p))
	if err != nil {
		return nil, fmt.Errorf("recording: %w", err)
	}
	if !isGzip(string(p)) {
		return f, nil
	}
	gz, err := gzip.NewReader(f)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("recording: %s: %w", p, err)
	}
	return readCloser{Reader: gz, close: func() error { return errors.Join(gz.Close(), f.Close()) }}, nil
}

func isGzip(path string) bool { return strings.HasSuffix(path, ".gz") }

type closerFunc func() error

func (f closerFunc) Close() error { return f() }

type readCloser struct {
	io.Reader
	close func() error
}

func (r readCloser) Close() error { return r.close() }
