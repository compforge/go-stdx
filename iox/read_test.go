package iox

import (
	"errors"
	"io"
	"math"
	"strings"
	"testing"
	"testing/iotest"
)

func TestReadAll(t *testing.T) {
	for _, tc := range []struct {
		input string
		limit int64
	}{
		{"", 0},
		{"abc", 4},
		{"abc", 3},
		{"abc", math.MaxInt64},
	} {
		got, err := ReadAll(iotest.OneByteReader(strings.NewReader(tc.input)), tc.limit)
		if err != nil || string(got) != tc.input {
			t.Errorf("ReadAll(%q, %d) = %q, %v", tc.input, tc.limit, got, err)
		}
	}
}

func TestReadAllTooLarge(t *testing.T) {
	for _, tc := range []struct {
		input     string
		limit     int64
		remaining int
	}{
		{"abc", -1, 3},
		{"abc", 0, 2},
		{"abc", 2, 0},
		{"abcdef", 2, 3},
		{"é", 1, 0},
	} {
		r := strings.NewReader(tc.input)
		got, err := ReadAll(r, tc.limit)
		if got != nil || !errors.Is(err, ErrTooLarge) || r.Len() != tc.remaining {
			t.Errorf("ReadAll(%q, %d) = %q, %v with %d bytes remaining", tc.input, tc.limit, got, err, r.Len())
		}
	}
}

func TestReadAllReadError(t *testing.T) {
	for _, limit := range []int64{2, 3} {
		r := io.MultiReader(strings.NewReader("abc"), iotest.ErrReader(io.ErrUnexpectedEOF))
		got, err := ReadAll(iotest.DataErrReader(r), limit)
		if got != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("ReadAll with limit %d = %q, %v", limit, got, err)
		}
	}
}

func TestReadAllNil(t *testing.T) {
	if got, err := ReadAll(nil, 0); got != nil || err != nil {
		t.Fatalf("ReadAll(nil, 0) = %q, %v", got, err)
	}
}
