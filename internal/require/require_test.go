// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

package require

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// recorder is a testing.TB that keeps what a failure would print instead of stopping the test.
type recorder struct {
	testing.TB
	failed []string
}

func (r *recorder) Helper()                   {}
func (r *recorder) Fatal(args ...any)         { r.failed = append(r.failed, fmt.Sprint(args...)) }
func (r *recorder) Fatalf(f string, a ...any) { r.failed = append(r.failed, fmt.Sprintf(f, a...)) }

// check runs f on a recorder and wants it to fail with a message holding want, or not to fail when
// want is empty.
func check(t *testing.T, name, want string, f func(tb testing.TB)) {
	t.Helper()
	r := &recorder{}
	f(r)
	switch {
	case want == "" && len(r.failed) > 0:
		t.Errorf("%s: failed with %q", name, r.failed)
	case want != "" && len(r.failed) != 1:
		t.Errorf("%s: %d failures, want 1", name, len(r.failed))
	case want != "" && !strings.Contains(r.failed[0], want):
		t.Errorf("%s: failed with %q, want it to hold %q", name, r.failed[0], want)
	}
}

func TestAssertions(t *testing.T) {
	var nilPtr *int
	var nilSlice []int
	var nilMap map[string]int
	wrapped := fmt.Errorf("wrapped: %w", errors.ErrUnsupported)

	check(t, "Equal ints", "", func(tb testing.TB) { Equal(tb, 5, 5) })
	check(t, "Equal types differ", "expected 5 (int), actual 5 (uint64)", func(tb testing.TB) { Equal(tb, 5, uint64(5)) })
	check(t, "Equal strings differ", "values differ", func(tb testing.TB) { Equal(tb, "a", "b") })
	check(t, "NotEqual", "", func(tb testing.TB) { NotEqual(tb, 1, 2) })
	check(t, "NotEqual equal", "values are equal: 1 (int)", func(tb testing.TB) { NotEqual(tb, 1, 1) })
	check(t, "DeepEqual slices", "", func(tb testing.TB) { DeepEqual(tb, []int{1, 2}, []int{1, 2}) })
	check(t, "DeepEqual differ", "values differ deeply", func(tb testing.TB) { DeepEqual(tb, []int{1, 2}, []int{2, 1}) })
	check(t, "NoError nil", "", func(tb testing.TB) { NoError(tb, nil) })
	check(t, "NoError error", "unexpected error: boom", func(tb testing.TB) { NoError(tb, errors.New("boom")) })
	check(t, "ErrorIs wrapped", "", func(tb testing.TB) { ErrorIs(tb, wrapped, errors.ErrUnsupported) })
	check(t, "ErrorIs other", "is not", func(tb testing.TB) { ErrorIs(tb, errors.New("x"), errors.ErrUnsupported) })
	check(t, "IsNil nil", "", func(tb testing.TB) { IsNil(tb, nil) })
	check(t, "IsNil nil pointer", "", func(tb testing.TB) { IsNil(tb, nilPtr) })
	check(t, "IsNil nil slice", "", func(tb testing.TB) { IsNil(tb, nilSlice) })
	check(t, "IsNil nil map", "", func(tb testing.TB) { IsNil(tb, nilMap) })
	check(t, "IsNil value", "expected nil, got 0 (int)", func(tb testing.TB) { IsNil(tb, 0) })
	check(t, "NotNil value", "", func(tb testing.TB) { NotNil(tb, new(int)) })
	check(t, "NotNil nil pointer", "expected a value, got nil (*int)", func(tb testing.TB) { NotNil(tb, nilPtr) })
}

func TestFailureMessages(t *testing.T) {
	check(t, "one value printed as it is", "values differ: expected 1 (int), actual 2 (int): 100% sure", func(tb testing.TB) {
		Equal(tb, 1, 2, "100% sure")
	})
	check(t, "a format and its values", ": node 7 of 9", func(tb testing.TB) { Equal(tb, 1, 2, "node %d of %d", 7, 9) })
	check(t, "values without a format", ": 7 9", func(tb testing.TB) { Equal(tb, 1, 2, 7, " ", 9) })
}

// TestEqualPanicsOnSlices keeps Equal's contract that values == cannot compare are a mistake of
// the caller, not a failure of the test.
func TestEqualPanicsOnSlices(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Equal compared two slices without a panic")
		}
	}()
	Equal(&recorder{}, []int{1}, []int{1})
}
