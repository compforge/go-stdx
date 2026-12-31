// Package iox extends io with size-bounded reads.
package iox

import (
	"errors"
	"io"
	"math"
)

// ErrTooLarge indicates that the input exceeds the byte limit.
var ErrTooLarge = errors.New("iox: input too large")

// ReadAll reads r to EOF and returns the complete input if it fits in limit bytes.
// It reads at most one extra byte to detect oversized input and returns ErrTooLarge
// if the limit is exceeded. A read error takes precedence over ErrTooLarge.
// On any error, ReadAll discards partial data.
//
// A nil reader returns (nil, nil). For a non-nil reader, a negative limit
// returns ErrTooLarge without reading.
//
// +spec=`At the byte limit, only EOF confirms that the input is complete.`
func ReadAll(r io.Reader, limit int64) ([]byte, error) {
	if r == nil {
		return nil, nil
	}
	if limit < 0 {
		return nil, ErrTooLarge
	}
	if limit < math.MaxInt64 {
		r = io.LimitReader(r, limit+1)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, ErrTooLarge
	}
	return data, nil
}
