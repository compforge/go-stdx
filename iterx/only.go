package iterx

import (
	"errors"
	"iter"
)

// ErrEmpty indicates that a sequence yielded no items.
var ErrEmpty = errors.New("iterx: empty sequence")

// ErrMultiple indicates that a sequence yielded more than one item.
var ErrMultiple = errors.New("iterx: multiple items")

// Only returns the sole item in items. A nil or empty sequence returns ErrEmpty.
// A second item, even a duplicate, stops iteration and returns ErrMultiple.
// Only propagates upstream errors unchanged and returns the zero value on any error.
//
// +spec=`A single item must be followed by normal exhaustion. A second item ends traversal immediately.`
func Only[T any](items iter.Seq2[T, error]) (T, error) {
	var zero, first T
	if items == nil {
		return zero, ErrEmpty
	}
	found := false
	for item, err := range items {
		if err != nil {
			return zero, err
		}
		if found {
			return zero, ErrMultiple
		}
		first, found = item, true
	}
	if !found {
		return zero, ErrEmpty
	}
	return first, nil
}
