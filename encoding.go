package tsdb

import (
	"fmt"
	"math"
)

// Timestamp-delta-of-delta buckets. The prefix widths and the 7/9/12/32 bit
// payloads below are fixed by the storage format and are compared byte for
// byte by tests, so their shapes must never change.
//
//	| prefix | width | range of dod |
//	|--------+-------+----------------------------|
//	| 0      |   1   | 0                          |
//	| 10     |   2   | [-63, 64]                  |
//	| 110    |   3   | [-255, 256]                |
//	| 1110   |   4   | [-2047, 2048]              |
//	| 1111   |   4   | [-2^31, 2^31-1]            |

// Value-field layout inside the fixed bit stream:
//
//	xor == 0            : single bit 0
//	xor != 0            : bit 1, then 0 = reuse previous window,
//	                      1 = new window (+5 bit lead +6 bit n + n bit payload)
//
// A "window" is (lead, trail) from the most recent new-window sample. Reuse is
// permitted when lead >= window.lead and trail >= window.trail.

// encodeSeries encodes one series' samples into the fixed bit stream. Samples
// must be strictly time-ordered and already validated (dod fits in int32).
// The returned slice excludes the sample-count uvarint; callers prepend it.
func encodeSeries(samples []Sample) ([]byte, error) {
	if len(samples) == 0 {
		return nil, nil
	}
	w := &bitWriter{}

	// First sample: raw 64-bit timestamp and 64-bit IEEE value pattern.
	w.write(uint64(samples[0].T), 64)
	w.write(math.Float64bits(samples[0].V), 64)

	var (
		prevT = samples[0].T
		prevD int64
		prevV = math.Float64bits(samples[0].V)
		// haveWindow reports whether a value window has been established.
		haveWindow bool
		winLead    int64
		winTrail   int64
	)

	for i := 1; i < len(samples); i++ {
		s := samples[i]
		d := s.T - prevT
		dod := d - prevD

		switch {
		case dod == 0:
			w.writeBit(0)
		case dod >= -63 && dod <= 64:
			w.write(0b10, 2)
			w.write(encodeSmallSigned(dod, 7), 7)
		case dod >= -255 && dod <= 256:
			w.write(0b110, 3)
			w.write(encodeSmallSigned(dod, 9), 9)
		case dod >= -2047 && dod <= 2048:
			w.write(0b1110, 4)
			w.write(encodeSmallSigned(dod, 12), 12)
		case dod >= math.MinInt32 && dod <= math.MaxInt32:
			w.write(0b1111, 4)
			w.write(uint64(dod)&mask(32), 32)
		default:
			// Unreachable after validation, but keep the encoder total.
			return nil, ErrTimeJump
		}

		prevT = s.T
		prevD = d

		bits := math.Float64bits(s.V)
		xor := bits ^ prevV
		prevV = bits

		if xor == 0 {
			w.writeBit(0)
			continue
		}
		w.writeBit(1)

		lead := int64(leadingZeros(xor))
		if lead > 31 {
			lead = 31
		}
		trail := int64(trailingZeros(xor))
		n := 64 - lead - trail // significant bits, 1..64

		if haveWindow && lead >= winLead && trail >= winTrail {
			w.writeBit(0) // reuse
			wn := 64 - winLead - winTrail
			w.write((xor>>uint(winTrail))&mask(int(wn)), int(wn))
		} else {
			w.writeBit(1) // new window
			w.write(uint64(lead), 5)
			if n == 64 {
				w.write(0, 6)
			} else {
				w.write(uint64(n), 6)
			}
			w.write((xor>>uint(trail))&mask(int(n)), int(n))
			haveWindow = true
			winLead = lead
			winTrail = trail
		}
	}

	return w.bytes(), nil
}

// encodeSeriesPayload builds the full on-disk payload for a series: the
// uvarint sample count followed by the fixed bit stream.
func encodeSeriesPayload(samples []Sample) ([]byte, error) {
	body, err := encodeSeries(samples)
	if err != nil {
		return nil, err
	}
	out := uvarint(uint64(len(samples)))
	return append(out, body...), nil
}

// decodeSeriesPayload decodes a full payload (count uvarint + bit stream) into
// samples. The returned samples are appended to dst.
func decodeSeriesPayload(payload []byte, dst []Sample) ([]Sample, error) {
	count, n, ok := readUvarint(payload)
	if !ok {
		return dst, fmt.Errorf("%w: bad sample-count varint", ErrCorruptBlock)
	}
	if count == 0 {
		return dst, fmt.Errorf("%w: zero sample count", ErrCorruptBlock)
	}
	// 2 raw samples are 16 bytes; each further sample needs at least one bit,
	// so this is a cheap upper bound sanity check before allocating.
	if count > uint64(len(payload)-n)*8+2 {
		return dst, fmt.Errorf("%w: sample count %d exceeds payload size", ErrCorruptBlock, count)
	}
	r := &bitReader{data: payload, pos: n * 8}

	t, ok := r.read(64)
	if !ok {
		return dst, fmt.Errorf("%w: truncated first timestamp", ErrCorruptBlock)
	}
	// The first timestamp is stored as the raw uint64 of the int64, but the
	// format does not restrict timestamps to non-negative values, so we take
	// the bit pattern on and interpret only where int64 is meaningful. The
	// encoder writes uint64(s.T); decode therefore reverses with a cast.
	ts := uint64ToInt64(t)
	vb, ok := r.read(64)
	if !ok {
		return dst, fmt.Errorf("%w: truncated first value", ErrCorruptBlock)
	}

	dst = append(dst, Sample{T: ts, V: math.Float64frombits(vb)})

	prevT := ts
	prevD := int64(0)
	prevV := vb
	haveWindow := false
	var winLead, winTrail int64

	for i := uint64(1); i < count; i++ {
		// Timestamp delta-of-delta.
		var dod int64
		b, ok := r.readBit()
		if !ok {
			return dst, fmt.Errorf("%w: truncated timestamp", ErrCorruptBlock)
		}
		if b == 1 {
			b2, ok := r.readBit()
			if !ok {
				return dst, fmt.Errorf("%w: truncated timestamp", ErrCorruptBlock)
			}
			switch {
			case b2 == 0:
				u, ok := r.read(7)
				if !ok {
					return dst, fmt.Errorf("%w: truncated timestamp", ErrCorruptBlock)
				}
				dod = decodeSmallSigned(u, 7)
			default:
				b3, ok := r.readBit()
				if !ok {
					return dst, fmt.Errorf("%w: truncated timestamp", ErrCorruptBlock)
				}
				switch {
				case b3 == 0:
					u, ok := r.read(9)
					if !ok {
						return dst, fmt.Errorf("%w: truncated timestamp", ErrCorruptBlock)
					}
					dod = decodeSmallSigned(u, 9)
				default:
					b4, ok := r.readBit()
					if !ok {
						return dst, fmt.Errorf("%w: truncated timestamp", ErrCorruptBlock)
					}
					if b4 == 0 {
						u, ok := r.read(12)
						if !ok {
							return dst, fmt.Errorf("%w: truncated timestamp", ErrCorruptBlock)
						}
						dod = decodeSmallSigned(u, 12)
					} else {
						u, ok := r.read(32)
						if !ok {
							return dst, fmt.Errorf("%w: truncated timestamp", ErrCorruptBlock)
						}
						dod = int64(int32(uint32(u)))
					}
				}
			}
		}
		d := prevD + dod
		prevT += d
		prevD = d

		// Value.
		b, ok = r.readBit()
		if !ok {
			return dst, fmt.Errorf("%w: truncated value", ErrCorruptBlock)
		}
		var bits uint64
		if b == 1 {
			reuse, ok := r.readBit()
			if !ok {
				return dst, fmt.Errorf("%w: truncated value", ErrCorruptBlock)
			}
			if reuse == 0 {
				if !haveWindow {
					return dst, fmt.Errorf("%w: value reuse without prior window", ErrCorruptBlock)
				}
				wn := 64 - winLead - winTrail
				u, ok := r.read(int(wn))
				if !ok {
					return dst, fmt.Errorf("%w: truncated value", ErrCorruptBlock)
				}
				bits = prevV ^ (u << uint(winTrail))
			} else {
				lead, ok := r.read(5)
				if !ok {
					return dst, fmt.Errorf("%w: truncated value", ErrCorruptBlock)
				}
				nb, ok := r.read(6)
				if !ok {
					return dst, fmt.Errorf("%w: truncated value", ErrCorruptBlock)
				}
				n := int(nb)
				if n == 0 {
					n = 64
				}
				if int(lead)+n > 64 {
					return dst, fmt.Errorf("%w: lead+payload exceeds 64", ErrCorruptBlock)
				}
				u, ok := r.read(n)
				if !ok {
					return dst, fmt.Errorf("%w: truncated value", ErrCorruptBlock)
				}
				trail := int64(64 - int(lead) - n)
				bits = prevV ^ (u << uint(trail))
				haveWindow = true
				winLead = int64(lead)
				winTrail = trail
			}
		} else {
			bits = prevV
		}
		prevV = bits
		dst = append(dst, Sample{T: prevT, V: math.Float64frombits(bits)})
	}

	return dst, nil
}

// uint64ToInt64 converts a raw 64-bit pattern to int64, preserving the pattern
// for values that fit and wrapping otherwise.
func uint64ToInt64(u uint64) int64 {
	return int64(u)
}
