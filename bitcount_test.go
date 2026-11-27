package tsdb

import "testing"

func TestFixedVectorBitCount(t *testing.T) {
	body, err := encodeSeries(fixedVector())
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := encodeSeriesPayload(fixedVector())
	// payload = uvarint(6) (1 byte) + body; total 52 bytes.
	if len(payload) != 52 {
		t.Fatalf("payload = %d bytes, want 52", len(payload))
	}
	// body bits: 52 bytes minus the 1-byte count prefix = 408 bit slots; the
	// last set bit of the body must be bit 404 (0-based), i.e. 405 used bits.
	totalBits := len(body) * 8
	used := 0
	for i, b := range body {
		for j := 7; j >= 0; j-- {
			if (b>>uint(j))&1 == 1 {
				used = i*8 + (8 - j)
			}
		}
	}
	if totalBits != 408 || used != 405 {
		t.Fatalf("bits: total=%d used=%d, want total=408 used=405", totalBits, used)
	}
}
