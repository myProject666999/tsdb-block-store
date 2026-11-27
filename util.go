package tsdb

import (
	"bufio"
	"errors"
	"io"
	"math"
)

// floatBits returns the IEEE-754 bit pattern of v.
func floatBits(v float64) uint64 { return math.Float64bits(v) }

// floatFromBits reconstructs a float64 from its IEEE-754 bit pattern.
func floatFromBits(b uint64) float64 { return math.Float64frombits(b) }

// staleBitPattern is the value bit pattern that marks a sample as expired. Such
// samples are retained in raw blocks but skipped entirely by downsampling.
const staleBitPattern uint64 = 0x7FF0000000000002

// isStale reports whether v's bit pattern is the stale marker.
func isStale(v float64) bool { return math.Float64bits(v) == staleBitPattern }

// readUvarintReader decodes a LEB128 varint from r.
func readUvarintReader(r *bufio.Reader) (uint64, error) {
	var v uint64
	var shift uint
	for i := 0; i < 10; i++ {
		c, err := r.ReadByte()
		if err != nil {
			return 0, err
		}
		if shift >= 64 {
			return 0, errors.New("tsdb: varint overflow")
		}
		v |= uint64(c&0x7f) << shift
		if c&0x80 == 0 {
			return v, nil
		}
		shift += 7
	}
	return 0, errors.New("tsdb: varint too long")
}

func isEOF(err error) bool { return errors.Is(err, io.EOF) }

// floorDiv returns floor(a/b) for b > 0, rounding toward negative infinity.
func floorDiv(a, b int64) int64 {
	q := a / b
	r := a % b
	if r != 0 && ((r < 0) != (b < 0)) {
		q--
	}
	return q
}
