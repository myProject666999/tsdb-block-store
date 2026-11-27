package tsdb

import (
	"encoding/hex"
	"math"
	"testing"
)

// fixedVector is the six-sample vector from the problem statement.
func fixedVector() []Sample {
	return []Sample{
		{T: 1700000000000, V: 12.0},
		{T: 1700000015000, V: 12.0},
		{T: 1700000030000, V: 24.0},
		{T: 1700000045001, V: 24.5},
		{T: 1700000059000, V: math.Float64frombits(0x7FF0000000000002)},
		{T: 1700000200000, V: math.Float64frombits(0x8000000000000000)},
	}
}

const fixedVectorHex = "060000018bcfe568004028000000000000f00003a98358380f007d82d8bdff2200000000000f8000f80ce0ffffc0000000000008"

func TestFixedVectorEncode(t *testing.T) {
	payload, err := encodeSeriesPayload(fixedVector())
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if got, want := len(payload), 52; got != want {
		t.Errorf("payload length = %d, want %d", got, want)
	}
	if got := hex.EncodeToString(payload); got != fixedVectorHex {
		t.Errorf("payload hex mismatch:\n got %s\nwant %s", got, fixedVectorHex)
	}
}

func TestFixedVectorRoundTrip(t *testing.T) {
	payload, err := encodeSeriesPayload(fixedVector())
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := decodeSeriesPayload(payload, nil)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := fixedVector()
	if len(got) != len(want) {
		t.Fatalf("decoded %d samples, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].T != want[i].T {
			t.Errorf("sample %d: T = %d, want %d", i, got[i].T, want[i].T)
		}
		if math.Float64bits(got[i].V) != math.Float64bits(want[i].V) {
			t.Errorf("sample %d: value bits = %#x, want %#x", i,
				math.Float64bits(got[i].V), math.Float64bits(want[i].V))
		}
	}
	// The NaN payload and the sign of negative zero must survive exactly.
	if math.Float64bits(got[4].V) != 0x7FF0000000000002 {
		t.Errorf("NaN payload lost: %#x", math.Float64bits(got[4].V))
	}
	if math.Float64bits(got[5].V) != 0x8000000000000000 {
		t.Errorf("negative zero sign lost: %#x", math.Float64bits(got[5].V))
	}
}

func TestBitWriterReader(t *testing.T) {
	w := &bitWriter{}
	w.write(5, 3) // 101
	w.write(0, 1) // 0
	w.write(1, 1) // 1
	w.write(3, 2) // 11  -> 5011 1110 ... total bits 1010111
	b := w.bytes()
	if len(b) != 1 || b[0] != 0b10101110 {
		t.Fatalf("bytes = %08b, want 10101110", b[0])
	}
	r := &bitReader{data: b}
	if v, _ := r.read(3); v != 5 {
		t.Fatalf("first 3 bits = %d, want 5", v)
	}
	if v, _ := r.read(4); v != 7 {
		t.Fatalf("next 4 bits = %d, want 7", v)
	}
}

func TestSmallSignedBoundaries(t *testing.T) {
	for _, n := range []int{7, 9, 12} {
		lo := -(int64(1) << uint(n-1)) + 1
		hi := int64(1) << uint(n-1)
		for _, v := range []int64{lo, lo + 1, -1, 0, 1, hi - 1, hi} {
			enc := encodeSmallSigned(v, n)
			dec := decodeSmallSigned(enc, n)
			if dec != v {
				t.Errorf("n=%d v=%d: round-trip got %d", n, v, dec)
			}
		}
	}
}
