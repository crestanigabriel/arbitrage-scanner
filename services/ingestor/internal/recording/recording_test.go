package recording_test

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crestanigabriel/arbitrage-scanner/services/ingestor/internal/recording"
)

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

func readAll(t *testing.T, r io.Reader) []recording.Entry {
	t.Helper()
	rd := recording.NewReader(r)
	var out []recording.Entry
	for {
		e, err := rd.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("Next() error = %v", err)
		}
		out = append(out, e)
	}
}

func TestRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	w := recording.NewWriter(&buf, discard())
	w.Connected("kraken", t0)
	// The digits of a price survive as written, trailing zeros included: the Kraken checksum
	// depends on them.
	w.Frame("kraken", t0.Add(time.Millisecond), []byte(`{"price": 100000.10, "qty":"0.50000000"}`))
	w.Frame("coinbase", t0.Add(2*time.Millisecond), []byte("not json"))
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}

	wantText := `{"ts":"2026-12-01T10:00:00Z","exchange":"kraken","event":"connect"}
{"ts":"2026-12-01T10:00:00.001Z","exchange":"kraken","frame":{"price":100000.10,"qty":"0.50000000"}}
{"ts":"2026-12-01T10:00:00.002Z","exchange":"coinbase","text":"not json"}
`
	if buf.String() != wantText {
		t.Errorf("recording =\n%s\nwant\n%s", buf.String(), wantText)
	}

	got := readAll(t, &buf)
	want := []recording.Entry{
		{Time: t0, Exchange: "kraken", Connect: true},
		{Time: t0.Add(time.Millisecond), Exchange: "kraken", Frame: []byte(`{"price":100000.10,"qty":"0.50000000"}`)},
		{Time: t0.Add(2 * time.Millisecond), Exchange: "coinbase", Frame: []byte("not json")},
	}
	if len(got) != len(want) {
		t.Fatalf("read %d entries, want %d", len(got), len(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if !g.Time.Equal(w.Time) || g.Exchange != w.Exchange || g.Connect != w.Connect || !bytes.Equal(g.Frame, w.Frame) {
			t.Errorf("entry %d = %+v (frame %s), want %+v (frame %s)", i, g, g.Frame, w, w.Frame)
		}
	}
}

func TestConcurrentWritesKeepLinesWhole(t *testing.T) {
	var buf bytes.Buffer
	w := recording.NewWriter(&buf, discard())
	var wg sync.WaitGroup
	for _, ex := range []string{"kraken", "coinbase"} {
		wg.Go(func() {
			for range 500 {
				w.Frame(ex, t0, []byte(`{"channel":"heartbeat"}`))
			}
		})
	}
	wg.Wait()
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := len(readAll(t, &buf)); n != 1000 {
		t.Errorf("read %d entries, want 1000", n)
	}
}

type failingWriter struct{ writes int }

func (f *failingWriter) Write([]byte) (int, error) {
	f.writes++
	return 0, errors.New("disk full")
}

func TestWriteErrorStopsRecording(t *testing.T) {
	fw := &failingWriter{}
	var logs bytes.Buffer
	w := recording.NewWriter(fw, slog.New(slog.NewJSONHandler(&logs, nil)))
	big := []byte(`"` + strings.Repeat("x", 2<<20) + `"`) // larger than the buffer: written through
	w.Frame("kraken", t0, big)
	w.Frame("kraken", t0, big)
	err := w.Flush()
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("Flush() = %v, want the write error", err)
	}
	if fw.writes != 1 {
		t.Errorf("%d writes reached the file, want 1: entries after a failure must be dropped", fw.writes)
	}
	if n := strings.Count(logs.String(), "recording failed"); n != 1 {
		t.Errorf("logged the failure %d times, want once", n)
	}
}

func TestReaderRejectsInvalidEntries(t *testing.T) {
	tests := map[string]string{
		"no ts":             `{"exchange":"kraken","event":"connect"}`,
		"no exchange":       `{"ts":"2026-12-01T10:00:00Z","event":"connect"}`,
		"nothing":           `{"ts":"2026-12-01T10:00:00Z","exchange":"kraken"}`,
		"frame and text":    `{"ts":"2026-12-01T10:00:00Z","exchange":"kraken","frame":{},"text":"x"}`,
		"connect and frame": `{"ts":"2026-12-01T10:00:00Z","exchange":"kraken","event":"connect","frame":{}}`,
		"unknown event":     `{"ts":"2026-12-01T10:00:00Z","exchange":"kraken","event":"close"}`,
		"not json":          `ts=1`,
	}
	for name, in := range tests {
		if _, err := recording.NewReader(strings.NewReader(in)).Next(); err == nil || errors.Is(err, io.EOF) {
			t.Errorf("%s: Next() = %v, want an error", name, err)
		}
	}
}

func TestScan(t *testing.T) {
	in := `{"ts":"2026-12-01T10:00:01Z","exchange":"kraken","event":"connect"}
{"ts":"2026-12-01T10:00:00Z","exchange":"coinbase","event":"connect"}
{"ts":"2026-12-01T10:00:09Z","exchange":"kraken","frame":{}}
{"ts":"2026-12-01T10:00:05Z","exchange":"coinbase","frame":{}}
`
	s, err := recording.Scan(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if !s.First.Equal(t0) || !s.Last.Equal(t0.Add(9*time.Second)) || !slices.Equal(s.Exchanges, []string{"coinbase", "kraken"}) {
		t.Errorf("Scan() = %+v", s)
	}
	if _, err := recording.Scan(strings.NewReader("")); err == nil {
		t.Error("Scan() of an empty recording succeeded")
	}
}

func TestFileRoundTrip(t *testing.T) {
	for _, name := range []string{"rec.ndjson", "rec.ndjson.gz"} {
		path := filepath.Join(t.TempDir(), name)
		w, closer, err := recording.Create(path, discard())
		if err != nil {
			t.Fatal(err)
		}
		w.Connected("kraken", t0)
		w.Frame("kraken", t0, []byte(`{"a":1}`))
		if err := closer.Close(); err != nil {
			t.Fatalf("%s: Close() error = %v", name, err)
		}
		// A replay opens the file once per pass.
		for range 2 {
			r, err := recording.File(path).Open()
			if err != nil {
				t.Fatal(err)
			}
			if n := len(readAll(t, r)); n != 2 {
				t.Errorf("%s: read %d entries, want 2", name, n)
			}
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		}
	}
}

// A recording whose writer was killed ends part-way through an entry, or without its gzip
// trailer. It still replays, up to its last whole entry.
func TestTruncatedRecording(t *testing.T) {
	var plain bytes.Buffer
	w := recording.NewWriter(&plain, discard())
	for i := range 100 {
		w.Frame("kraken", t0.Add(time.Duration(i)*time.Second), fmt.Appendf(nil, `{"n":%d}`, i))
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	compress := func(data []byte, finish bool) []byte {
		var b bytes.Buffer
		gz := gzip.NewWriter(&b)
		if _, err := gz.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := gz.Flush(); err != nil {
			t.Fatal(err)
		}
		if finish {
			if err := gz.Close(); err != nil {
				t.Fatal(err)
			}
		}
		return b.Bytes()
	}
	whole := plain.Bytes()
	gzipped := compress(whole, true)

	tests := []struct {
		name string
		data []byte
		want int // whole entries read; -1 for some, but not all
	}{
		{"rec.ndjson", whole[:len(whole)-5], 99},             // cut in the last line
		{"rec.ndjson.gz", compress(whole, false), 100},       // no gzip trailer
		{"half.ndjson.gz", gzipped[:len(gzipped)/2], -1},     // cut in the compressed data
		{"trailer.ndjson.gz", gzipped[:len(gzipped)-4], 100}, // cut in the gzip trailer
	}
	for _, tt := range tests {
		path := filepath.Join(t.TempDir(), tt.name)
		if err := os.WriteFile(path, tt.data, 0o600); err != nil {
			t.Fatal(err)
		}
		r, err := recording.File(path).Open()
		if err != nil {
			t.Fatal(err)
		}
		rd := recording.NewReader(r)
		n := 0
		for {
			e, err := rd.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("%s: Next() error = %v after %d entries, want io.EOF at the last whole one", tt.name, err, n)
			}
			if want := fmt.Sprintf(`{"n":%d}`, n); string(e.Frame) != want {
				t.Fatalf("%s: entry %d = %s, want %s", tt.name, n, e.Frame, want)
			}
			n++
		}
		if tt.want >= 0 && n != tt.want || tt.want < 0 && (n == 0 || n == 100) {
			t.Errorf("%s: read %d entries, want %d", tt.name, n, tt.want)
		}
		if !rd.Truncated() {
			t.Errorf("%s: Truncated() = false", tt.name)
		}
		_ = r.Close()

		r, err = recording.File(path).Open()
		if err != nil {
			t.Fatal(err)
		}
		s, err := recording.Scan(r)
		if err != nil || !s.Truncated {
			t.Errorf("%s: Scan() = %+v, %v; want a truncated summary", tt.name, s, err)
		}
		_ = r.Close()
	}

	s, err := recording.Scan(bytes.NewReader(whole))
	if err != nil || s.Truncated {
		t.Errorf("Scan() of a whole recording = %+v, %v; want it not truncated", s, err)
	}
}

func TestCreateNeverOverwrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rec.ndjson")
	if err := os.WriteFile(path, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := recording.Create(path, discard()); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Errorf("Create() of an existing file = %v, want an error", err)
	}
	if b, err := os.ReadFile(path); err != nil || string(b) != "keep\n" { //nolint:gosec // the test's own temp file
		t.Errorf("the existing file now holds %q, %v; want it untouched", b, err)
	}
}
