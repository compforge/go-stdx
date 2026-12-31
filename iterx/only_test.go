package iterx_test

import (
	"context"
	"errors"
	"testing"

	"github.com/compforge/go-stdx/iterx"
)

func TestOnly(t *testing.T) {
	if got, err := iterx.Only[int](nil); got != 0 || err != iterx.ErrEmpty {
		t.Fatalf("Only(nil) = %d, %v", got, err)
	}
	for _, tc := range []struct {
		items []int
		want  int
		err   error
	}{
		{nil, 0, iterx.ErrEmpty},
		{[]int{0}, 0, nil},
		{[]int{42}, 42, nil},
		{[]int{42, 42}, 0, iterx.ErrMultiple},
	} {
		seq := iterx.NewLoadingIterator(t.Context(), func(context.Context) ([]int, bool, error) {
			return tc.items, false, nil
		})
		if got, err := iterx.Only(seq); got != tc.want || err != tc.err {
			t.Errorf("Only(%v) = %d, %v, want %d, %v", tc.items, got, err, tc.want, tc.err)
		}
	}
}

// +case:id=only_pages,desc=`Check uniqueness across pages`,expect=`Propagate a late error or stop at the second item without fetching another page`
func TestOnlyAcrossPages(t *testing.T) {
	failure := errors.New("page failed")
	for _, want := range []error{failure, iterx.ErrMultiple} {
		calls := 0
		seq := iterx.NewLoadingIterator(t.Context(), func(context.Context) ([]int, bool, error) {
			calls++
			switch calls {
			case 1:
				return []int{1}, true, nil
			case 2:
				if want == failure {
					return nil, false, failure
				}
				return []int{2}, true, nil
			default:
				t.Fatal("unexpected page load")
				return nil, false, nil
			}
		})
		if got, err := iterx.Only(seq); got != 0 || err != want || calls != 2 {
			t.Fatalf("Only = %d, %v after %d loads, want zero and %v after two loads", got, err, calls, want)
		}
	}
}
