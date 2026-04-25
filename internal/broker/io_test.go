package broker

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTailWriter_SatisfiesIOWriter pins the contract so future
// changes to the Write signature break here rather than at the exec
// wiring site that depends on it.
func TestTailWriter_SatisfiesIOWriter(t *testing.T) {
	var _ io.Writer = NewTailWriter(16)
}

// TestTailWriter_ShortInput verifies the no-truncation common case:
// when the cumulative write fits inside the ring, String() returns
// the input verbatim with no leading marker.
func TestTailWriter_ShortInput(t *testing.T) {
	w := NewTailWriter(64)
	n, err := w.Write([]byte("hello world\n"))
	require.NoError(t, err)
	assert.Equal(t, 12, n, "Write must report the full byte count to satisfy os/exec's no-short-write expectation")

	assert.False(t, w.Truncated(), "no truncation when payload fits")
	assert.Equal(t, "hello world\n", w.String(),
		"short payloads must round-trip verbatim with no leading marker")
	assert.Equal(t, 12, w.TotalBytes())
	assert.Equal(t, 1, w.TotalLines())
}

// TestTailWriter_ExactCapacity is the boundary: a payload whose
// length equals the ring capacity must NOT report truncation. The
// marker is reserved for cases where bytes were actually evicted.
func TestTailWriter_ExactCapacity(t *testing.T) {
	w := NewTailWriter(8)
	_, err := w.Write([]byte("12345678"))
	require.NoError(t, err)
	assert.False(t, w.Truncated(), "exact-fit payload must not be marked as truncated")
	assert.Equal(t, "12345678", w.String())
}

// TestTailWriter_SinglePayloadOverflow exercises the fast path where
// a single Write exceeds capacity. Only the trailing `limit` bytes
// must be retained, prefixed with the truncation marker.
func TestTailWriter_SinglePayloadOverflow(t *testing.T) {
	w := NewTailWriter(8)
	_, err := w.Write([]byte("0123456789ABCDEF"))
	require.NoError(t, err)
	assert.True(t, w.Truncated(), "16-byte payload into 8-byte ring must be truncated")
	assert.Equal(t, "...89ABCDEF", w.String(),
		"tail must be the trailing slice of the original payload, with leading marker")
	assert.Equal(t, 16, w.TotalBytes(), "total byte count must reflect the full input, not the retained tail")
}

// TestTailWriter_MultiWriteWrapAround is the primary ring-buffer
// regression cover: many small Writes that cumulatively overflow the
// ring must yield the exact trailing slice of the concatenated input.
// Asserts byte-exact equivalence against the naive "buffer everything,
// then trim" strategy across every possible chunk-boundary alignment.
func TestTailWriter_MultiWriteWrapAround(t *testing.T) {
	const limit = 16
	const total = 100

	// Build the canonical input: 100 distinguishable bytes so any
	// off-by-one in the ring slicing surfaces as a visible diff.
	full := make([]byte, total)
	for i := range full {
		full[i] = byte('a' + (i % 26))
	}

	// Write in chunks of varying sizes that span the wrap boundary.
	w := NewTailWriter(limit)
	for _, chunk := range [][]byte{
		full[:5],
		full[5:13],
		full[13:30], // single-write overflow inside the stream
		full[30:48],
		full[48:64],
		full[64:80],
		full[80:total],
	} {
		_, err := w.Write(chunk)
		require.NoError(t, err)
	}

	wantTail := string(full[total-limit:])
	assert.Equal(t, "..."+wantTail, w.String(),
		"retained tail must match the trailing %d bytes of the concatenated input", limit)
	assert.Equal(t, total, w.TotalBytes())
}

// TestTailWriter_LineCounting verifies newline accounting survives
// chunk-boundary splits. The total must equal the count of '\n' in
// the cumulative input regardless of how the bytes are batched into
// Write calls — operators rely on TotalLines for "X lines, showing
// last N" summaries.
func TestTailWriter_LineCounting(t *testing.T) {
	w := NewTailWriter(8) // small enough that most lines get evicted

	// Each Write straddles a different number of newlines so the
	// running total exercises both per-byte and per-write accounting.
	chunks := [][]byte{
		[]byte("a\nb\n"),
		[]byte("c"),
		[]byte("\n"),
		[]byte("d\ne\nf\ng\n"),
	}
	for _, c := range chunks {
		_, err := w.Write(c)
		require.NoError(t, err)
	}

	assert.Equal(t, 7, w.TotalLines(),
		"total lines must equal the cumulative newline count, not just the count in the retained tail")
	assert.True(t, w.Truncated(),
		"cumulative input exceeds 8 bytes; tail must report truncation")
}

// TestTailWriter_NoTrailingNewlineNotCounted pins the wc -l
// convention: a final line without a newline does not increment
// TotalLines. Documenting the convention here so callers building
// summary strings know the right denominator to compare against.
func TestTailWriter_NoTrailingNewlineNotCounted(t *testing.T) {
	w := NewTailWriter(64)
	_, err := w.Write([]byte("first\nsecond"))
	require.NoError(t, err)
	assert.Equal(t, 1, w.TotalLines(),
		"unterminated trailing line must not be counted (wc -l convention)")
}

// TestTailWriter_EmptyState verifies the zero-payload behaviour:
// String returns "", Bytes returns nil, Truncated is false.
// Callers wiring TailWriter as a default exec stdout sink need to be
// able to format the result unconditionally without nil-guarding.
func TestTailWriter_EmptyState(t *testing.T) {
	w := NewTailWriter(16)
	assert.Equal(t, "", w.String())
	assert.Nil(t, w.Bytes())
	assert.False(t, w.Truncated())
	assert.Zero(t, w.TotalBytes())
	assert.Zero(t, w.TotalLines())
}

// TestTailWriter_BytesIsCopy guards against an alias bug: callers
// that hold a returned Bytes slice past further Writes must not see
// the slice mutate. The naive "return w.buf[w.start:]" implementation
// would alias the ring; this test fails it.
func TestTailWriter_BytesIsCopy(t *testing.T) {
	w := NewTailWriter(8)
	_, err := w.Write([]byte("ABCDEFGH"))
	require.NoError(t, err)
	snap := w.Bytes()
	// Wrap the ring with new content. If Bytes aliased the buffer,
	// snap would now read "IJKLEFGH" or similar.
	_, err = w.Write([]byte("IJKL"))
	require.NoError(t, err)
	assert.Equal(t, "ABCDEFGH", string(snap),
		"Bytes() must return a snapshot independent of subsequent Writes")
}

// TestNewTailWriter_NonPositiveLimitPanics enforces the
// misconfiguration guard: a zero or negative limit silently
// substituting a default would mask caller bugs and the alternative
// (return error) would conflict with the bare io.Writer contract
// callers wire it through. Panicking at construction surfaces the
// bug immediately.
func TestNewTailWriter_NonPositiveLimitPanics(t *testing.T) {
	for _, limit := range []int{0, -1, -1024} {
		assert.Panics(t, func() { NewTailWriter(limit) },
			"limit %d must panic — callers wanting no retention should use io.Discard", limit)
	}
}

// TestTailWriter_LargeStreamConstantFootprint is a lightweight
// stress test that streams more bytes than the ring can hold by
// orders of magnitude. The retained tail must remain exactly `limit`
// bytes and match the trailing slice of the cumulative input. This
// is the contract the subagent-runner integration relies on: even a
// runaway transcript leaves the diagnostic small and the broker's
// memory bounded.
func TestTailWriter_LargeStreamConstantFootprint(t *testing.T) {
	const limit = 4 * 1024
	w := NewTailWriter(limit)

	// Stream 64 KiB in 1 KiB chunks. If the ring had unbounded
	// memory growth the test would still pass, but the contract
	// being tested is byte-equivalence with the trailing slice.
	chunk := strings.Repeat("X", 1024)
	const chunks = 64
	for range chunks {
		_, err := w.Write([]byte(chunk))
		require.NoError(t, err)
	}

	assert.Equal(t, chunks*1024, w.TotalBytes())
	assert.True(t, w.Truncated())
	tail := w.Bytes()
	assert.Len(t, tail, limit, "tail must equal exactly the configured ring capacity")
	assert.Equal(t, strings.Repeat("X", limit), string(tail),
		"tail must be the trailing %d bytes of the streamed input", limit)
}
