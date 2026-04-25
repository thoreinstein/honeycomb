package broker

// TailWriter is an io.Writer that retains only the last `limit` bytes
// of everything written to it. It uses a fixed-size ring buffer so the
// memory footprint stays constant regardless of total output volume,
// which matters for subagent transcripts that can stream tens of
// kilobytes per invocation. Suitable for diagnostic capture where the
// caller wants the trailing chunk of stdout/stderr (closer to the
// failure) without paying for a full buffer.
//
// TailWriter is NOT safe for concurrent use. The exec.Cmd contract
// allows the os/exec runtime to write from a single goroutine
// (cmd.Stdout / cmd.Stderr each get their own copier), and the broker
// uses one TailWriter per stream, so single-writer access is the
// expected mode. Callers that need to fan out to multiple goroutines
// must wrap with their own mutex.
//
// The ring stores raw bytes; multibyte UTF-8 runes that straddle the
// truncation boundary may be sliced. Diagnostic output is the consumer
// here — the alternative (rune-aware buffering) would require either
// O(N) scans or a parallel rune index, both of which defeat the
// constant-footprint goal. Any mangled leading rune is acknowledged
// in the String() output via the truncation marker so a downstream
// log reader can tell the tail is partial.
type TailWriter struct {
	// buf is the ring buffer. Allocated once at construction and
	// never resized so the writer's memory footprint stays bounded.
	buf []byte
	// start is the index of the oldest byte in buf when the ring has
	// wrapped. Zero before wrap; advances by (n - len(buf)) per write
	// once the buffer is full.
	start int
	// filled is the number of valid bytes currently in buf. Saturates
	// at len(buf) once the ring wraps; never exceeds capacity.
	filled int
	// totalBytes is the total byte count of every Write call seen by
	// this writer, including bytes evicted from the ring. Used by
	// callers (e.g. summarizePorcelain) to report scale even when the
	// retained tail is a fraction of the original payload.
	totalBytes int
	// totalLines is the total newline count seen across every Write,
	// including lines that have been evicted from the ring. Allows
	// callers to report "X lines, showing last N" without re-scanning
	// the original payload (which is no longer available).
	totalLines int
}

// NewTailWriter returns a TailWriter that retains at most `limit`
// bytes. A non-positive limit panics — a zero-byte tail is almost
// certainly a misconfiguration (the caller would be better served by
// io.Discard) and silently substituting a default would mask the bug.
func NewTailWriter(limit int) *TailWriter {
	if limit <= 0 {
		panic("broker: NewTailWriter requires a positive limit")
	}
	return &TailWriter{buf: make([]byte, limit)}
}

// Write appends p to the ring, evicting the oldest bytes when the
// ring is full. Always returns (len(p), nil) so it satisfies io.Writer
// without ever short-writing — the os/exec runtime treats short writes
// as errors and would surface a confusing "short write" diagnostic
// rather than the underlying subagent failure.
func (w *TailWriter) Write(p []byte) (int, error) {
	n := len(p)
	w.totalBytes += n
	for _, b := range p {
		if b == '\n' {
			w.totalLines++
		}
	}

	capacity := len(w.buf)
	if n >= capacity {
		// Incoming chunk on its own already saturates the ring.
		// Drop everything before the trailing `capacity` bytes; the
		// ring realigns to start=0 with the tail filling it exactly.
		copy(w.buf, p[n-capacity:])
		w.start = 0
		w.filled = capacity
		return n, nil
	}

	// Compute the write head: where the next byte goes given the
	// current start/filled. When the ring isn't full yet the head is
	// just `filled`; once full it wraps from `start`.
	head := w.start + w.filled
	if head >= capacity {
		head -= capacity
	}

	// First copy: from head to end-of-buffer (or end-of-input,
	// whichever comes first).
	first := min(capacity-head, n)
	copy(w.buf[head:head+first], p[:first])

	// Second copy: anything left wraps to the front of the buffer.
	if n > first {
		copy(w.buf, p[first:])
	}

	// Advance filled / start to reflect the new occupancy.
	w.filled += n
	if w.filled > capacity {
		// Ring wrapped: advance start by the overflow so it points
		// at the new oldest byte, and clamp filled at capacity.
		overflow := w.filled - capacity
		w.start += overflow
		if w.start >= capacity {
			w.start -= capacity
		}
		w.filled = capacity
	}

	return n, nil
}

// Bytes returns a copy of the retained tail in chronological order
// (oldest byte first). The returned slice is independent of the
// internal ring so callers can hold it past subsequent Writes without
// risk of mutation.
func (w *TailWriter) Bytes() []byte {
	if w.filled == 0 {
		return nil
	}
	out := make([]byte, w.filled)
	capacity := len(w.buf)
	if w.start+w.filled <= capacity {
		// Contiguous span — single copy is enough.
		copy(out, w.buf[w.start:w.start+w.filled])
		return out
	}
	// Wrapped span: copy [start:end] then [0:remainder].
	first := capacity - w.start
	copy(out, w.buf[w.start:])
	copy(out[first:], w.buf[:w.filled-first])
	return out
}

// String returns the retained tail as a string. When the writer has
// seen more bytes than fit in the ring, the result is prefixed with
// "..." so a downstream reader can tell the value is the trailing
// fragment of a larger payload — analogous to the trailing "..."
// marker on truncateFallbackError. Returns the empty string when no
// bytes have been written.
func (w *TailWriter) String() string {
	if w.filled == 0 {
		return ""
	}
	tail := string(w.Bytes())
	if w.Truncated() {
		return "..." + tail
	}
	return tail
}

// Truncated reports whether the writer evicted any bytes — i.e.
// whether totalBytes exceeds the ring capacity. Distinguishes the
// "tail is exactly the input" case (no marker needed) from the
// "tail is the trailing slice of a larger payload" case.
func (w *TailWriter) Truncated() bool {
	return w.totalBytes > len(w.buf)
}

// TotalBytes returns the cumulative byte count seen by Write across
// the writer's lifetime, including bytes evicted from the ring.
func (w *TailWriter) TotalBytes() int {
	return w.totalBytes
}

// TotalLines returns the cumulative newline count seen by Write
// across the writer's lifetime, including lines whose bytes have
// been evicted. A trailing line without a newline is NOT counted
// (mirroring `wc -l` semantics) so callers comparing this value to
// the result of strings.Split on the retained tail must apply the
// same convention.
func (w *TailWriter) TotalLines() int {
	return w.totalLines
}
