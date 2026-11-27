package tsdb

import "math/bits"

// uvarint encodes v as an unsigned LEB128 varint, the same encoding used by
// encoding/binary for unsigned integers. It is the only prefix of a raw block
// payload that is not part of the fixed bit stream.
func uvarint(v uint64) []byte {
	var out []byte
	for v >= 0x80 {
		out = append(out, byte(v)|0x80)
		v >>= 7
	}
	return append(out, byte(v))
}

// readUvarint decodes a LEB128 varint at the start of b, returning the value,
// the number of bytes consumed, and whether decoding succeeded.
func readUvarint(b []byte) (uint64, int, bool) {
	var v uint64
	var shift uint
	for i := 0; i < len(b); i++ {
		c := b[i]
		if shift >= 64 {
			return 0, 0, false
		}
		v |= uint64(c&0x7f) << shift
		if c&0x80 == 0 {
			return v, i + 1, true
		}
		shift += 7
	}
	return 0, 0, false
}

// bitWriter streams bits most-significant-first into a byte slice. Unused
// trailing bits of the final byte are zero.
type bitWriter struct {
	buf  []byte
	cur  byte
	used uint8 // number of bits accumulated in cur
}

func (w *bitWriter) writeBit(bit uint64) {
	w.cur = w.cur<<1 | byte(bit&1)
	w.used++
	if w.used == 8 {
		w.buf = append(w.buf, w.cur)
		w.cur = 0
		w.used = 0
	}
}

// write writes n bits of v, high bit first. Bit i of v is (v >> i) & 1.
// n must be in [0,64]; n == 64 is handled without an undefined shift.
func (w *bitWriter) write(v uint64, n int) {
	if n == 0 {
		return
	}
	if n == 64 {
		for i := 63; i >= 0; i-- {
			w.writeBit(v >> uint(i))
		}
		return
	}
	for i := n - 1; i >= 0; i-- {
		w.writeBit(v >> uint(i))
	}
}

// bytes returns the accumulated bytes, zero-padding the tail.
func (w *bitWriter) bytes() []byte {
	if w.used == 0 {
		return w.buf
	}
	return append(w.buf, w.cur<<(8-w.used))
}

// bitReader reads bits most-significant-first.
type bitReader struct {
	data []byte
	pos  int // bit position from the start of data
}

func (r *bitReader) readBit() (uint64, bool) {
	if r.pos >= len(r.data)*8 {
		return 0, false
	}
	byteIdx := r.pos >> 3
	bitIdx := uint(7 - (r.pos & 7))
	r.pos++
	return uint64((r.data[byteIdx] >> bitIdx) & 1), true
}

func (r *bitReader) read(n int) (uint64, bool) {
	var v uint64
	for i := 0; i < n; i++ {
		b, ok := r.readBit()
		if !ok {
			return 0, false
		}
		v = v<<1 | b
	}
	return v, true
}

// decodeSmallSigned interprets an n-bit field (n in {7,9,12}) using the
// asymmetric range the format assigns to it: [-(2^(n-1)-1), 2^(n-1)].
// The value 2^(n-1) is encoded with the same bit pattern a plain two's
// complement decoder would read as -2^(n-1); the format excludes the latter,
// so the bit pattern is mapped to the positive end point.
func decodeSmallSigned(u uint64, n int) int64 {
	half := uint64(1) << uint(n-1)
	switch {
	case u == half:
		return int64(half)
	case u > half:
		return int64(u) - int64(uint64(1)<<uint(n))
	default:
		return int64(u)
	}
}

// encodeSmallSigned writes dod in n bits (n in {7,9,12}) for the asymmetric
// range [-(2^(n-1)-1), 2^(n-1)]. dod must already be range-checked.
func encodeSmallSigned(dod int64, n int) uint64 {
	if dod < 0 {
		return uint64(dod) & (uint64(1)<<uint(n) - 1)
	}
	return uint64(dod)
}

// leadingZeros returns the number of leading zero bits of x, capped at 31.
func leadingZeros(x uint64) int {
	if x == 0 {
		return 64
	}
	return bits.LeadingZeros64(x)
}

// trailingZeros returns the number of trailing zero bits of x.
func trailingZeros(x uint64) int {
	if x == 0 {
		return 64
	}
	return bits.TrailingZeros64(x)
}

// mask returns a low-n-bit mask, handling n == 64.
func mask(n int) uint64 {
	if n >= 64 {
		return ^uint64(0)
	}
	if n <= 0 {
		return 0
	}
	return uint64(1)<<uint(n) - 1
}
