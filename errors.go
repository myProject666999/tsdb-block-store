package tsdb

import "errors"

// Sentinel errors returned by the store. They are comparable with errors.Is.
var (
	// ErrOutOfOrder is returned by Append when the timestamp is not strictly
	// greater than the last timestamp already stored for the series.
	ErrOutOfOrder = errors.New("tsdb: out of order sample")

	// ErrTimeJump is returned by Append when the delta-of-delta between
	// consecutive timestamps does not fit in a signed 32-bit integer and the
	// sample belongs to the current head (so it cannot be encoded).
	ErrTimeJump = errors.New("tsdb: timestamp delta out of encodable range")

	// ErrUnsupportedVersion is returned when a block's meta file declares a
	// format version newer than this binary understands.
	ErrUnsupportedVersion = errors.New("tsdb: unsupported block format version")

	// ErrCorruptBlock is returned when a block's payload cannot be decoded.
	ErrCorruptBlock = errors.New("tsdb: corrupt block payload")

	// ErrInvalidArgument is returned for malformed caller input (for example a
	// non-positive downsample resolution).
	ErrInvalidArgument = errors.New("tsdb: invalid argument")
)
