package tsdb

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
)

// The write-ahead log for a series' in-memory head. Layout:
//
//	"TSW1"                       magic, 4 bytes
//	uvarint(len) series          series identifier
//	repeated records:
//	    uvarint zigzag(t)        sample timestamp
//	    uvarint valueBits        IEEE-754 bit pattern of the value
//
// A partially written final record (from a crash mid-append) is ignored on
// replay. The log is rewritten (to a temp file renamed into place) after a
// head is sealed into a block, so it only ever holds unsealed samples in
// steady state.

const walMagic = "TSW1"

type walWriter struct {
	series string
	path   string
	f      *os.File
}

// walPath returns the log file path for a series. The SHA-256 of the series
// name keeps file names unique and filesystem-safe.
func walPath(dir, series string) string {
	sum := sha256.Sum256([]byte(series))
	return filepath.Join(dir, hex.EncodeToString(sum[:])+".wal")
}

// newWALWriter opens (creating if necessary) the log for series and appends.
func newWALWriter(dir, series string) (*walWriter, error) {
	path := walPath(dir, series)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	stat, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if stat.Size() == 0 {
		buf := walHeader(series)
		if _, err := f.Write(buf); err != nil {
			f.Close()
			return nil, err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, err
		}
	}
	return &walWriter{series: series, path: path, f: f}, nil
}

func walHeader(series string) []byte {
	var b bytes.Buffer
	b.WriteString(walMagic)
	n := uvarint(uint64(len(series)))
	b.Write(n)
	b.WriteString(series)
	return b.Bytes()
}

func (w *walWriter) append(t int64, valueBits uint64, sync bool) error {
	var b bytes.Buffer
	b.Write(uvarint(zigzagEncode(t)))
	b.Write(uvarint(valueBits))
	if _, err := w.f.Write(b.Bytes()); err != nil {
		return err
	}
	if sync {
		return w.f.Sync()
	}
	return nil
}

// rewrite replaces the log contents with exactly the given samples. It writes
// a sibling temp file, fsyncs it, renames over the log, fsyncs the directory,
// and reopens the log for appending. Either the old or the new log survives a
// crash; both are valid for recovery.
func (w *walWriter) rewrite(samples []Sample, sync bool) error {
	tmp := w.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	var b bytes.Buffer
	b.Write(walHeader(w.series))
	for _, s := range samples {
		b.Write(uvarint(zigzagEncode(s.T)))
		b.Write(uvarint(floatBits(s.V)))
	}
	if _, err := f.Write(b.Bytes()); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if sync {
		if err := f.Sync(); err != nil {
			f.Close()
			os.Remove(tmp)
			return err
		}
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, w.path); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := fsyncDir(filepath.Dir(w.path)); err != nil {
		return err
	}
	old := w.f
	w.f, err = os.OpenFile(w.path, os.O_WRONLY|os.O_APPEND, 0o644)
	if old != nil {
		old.Close()
	}
	return err
}

func (w *walWriter) close() {
	if w.f != nil {
		w.f.Close()
		w.f = nil
	}
}

// readWAL reads a log file and returns its series name and the recorded
// samples. A trailing partial record is dropped.
func readWAL(path string) (string, []Sample, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", nil, err
	}
	defer f.Close()

	r := bufio.NewReader(f)
	magic := make([]byte, len(walMagic))
	if _, err := r.Read(magic); err != nil || string(magic) != walMagic {
		return "", nil, fmt.Errorf("%w: bad wal magic", ErrCorruptBlock)
	}
	n, err := readUvarintReader(r)
	if err != nil {
		return "", nil, fmt.Errorf("%w: wal series length", ErrCorruptBlock)
	}
	nameBytes := make([]byte, n)
	if _, err := r.Read(nameBytes); err != nil {
		return "", nil, fmt.Errorf("%w: wal series name", ErrCorruptBlock)
	}
	series := string(nameBytes)

	var samples []Sample
	for {
		tz, err := readUvarintReader(r)
		if err != nil {
			if isEOF(err) {
				break
			}
			break // treat any decode error at a record boundary as a torn tail
		}
		vb, err := readUvarintReader(r)
		if err != nil {
			break
		}
		samples = append(samples, Sample{T: zigzagDecode(tz), V: floatFromBits(vb)})
	}
	return series, samples, nil
}

func zigzagEncode(v int64) uint64 {
	return uint64(v<<1) ^ uint64(v>>63)
}

func zigzagDecode(u uint64) int64 {
	return int64(u>>1) ^ -int64(u&1)
}
