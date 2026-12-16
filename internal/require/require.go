// Copyright (C) 2026 Csaba Kiraly
// SPDX-License-Identifier: GPL-3.0-or-later

// Package require holds the assertions Wavetank's tests and its network setup use. Each stops the
// test at the first failure (its TB's Fatal). Values are given expected first, then actual.
//
// A failure message may follow the values: one value is printed as it is, and a string followed by
// more values is a format for them.
package require

import (
	"errors"
	"fmt"
	"reflect"
)

// TB is what an assertion needs of a test or of a cell: to mark itself as a helper and to stop at a failure. A
// *testing.T is one; so is a cell's TB (internal/cell), which is not a testing.TB.
type TB interface {
	Helper()
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}

// Equal fails unless expected == actual, compared as interface values: both their types and their
// values must be equal, so 5 and uint64(5) differ. Values whose type cannot be compared with ==
// (slices, maps, functions) make it panic; DeepEqual compares those.
func Equal(tb TB, expected, actual any, msg ...any) {
	tb.Helper()
	if expected != actual {
		fail(tb, fmt.Sprintf("values differ: expected %v (%T), actual %v (%T)", expected, expected, actual, actual), msg)
	}
}

// NotEqual fails if expected == actual, compared as Equal compares.
func NotEqual(tb TB, expected, actual any, msg ...any) {
	tb.Helper()
	if expected == actual {
		fail(tb, fmt.Sprintf("values are equal: %v (%T)", actual, actual), msg)
	}
}

// DeepEqual fails unless reflect.DeepEqual(expected, actual).
func DeepEqual(tb TB, expected, actual any, msg ...any) {
	tb.Helper()
	if !reflect.DeepEqual(expected, actual) {
		fail(tb, fmt.Sprintf("values differ deeply:\nexpected %#v\nactual   %#v", expected, actual), msg)
	}
}

// NoError fails if err is not nil.
func NoError(tb TB, err error, msg ...any) {
	tb.Helper()
	if err != nil {
		fail(tb, fmt.Sprintf("unexpected error: %v", err), msg)
	}
}

// ErrorIs fails unless errors.Is(err, target).
func ErrorIs(tb TB, err, target error, msg ...any) {
	tb.Helper()
	if !errors.Is(err, target) {
		fail(tb, fmt.Sprintf("error %v is not %v", err, target), msg)
	}
}

// IsNil fails unless v is nil: the nil interface, or a nil pointer, map, slice, channel, function
// or interface held in one.
func IsNil(tb TB, v any, msg ...any) {
	tb.Helper()
	if !isNil(v) {
		fail(tb, fmt.Sprintf("expected nil, got %v (%T)", v, v), msg)
	}
}

// NotNil fails if v is nil, in IsNil's sense.
func NotNil(tb TB, v any, msg ...any) {
	tb.Helper()
	if isNil(v) {
		fail(tb, fmt.Sprintf("expected a value, got nil (%T)", v), msg)
	}
}

func isNil(v any) bool {
	if v == nil {
		return true
	}
	switch r := reflect.ValueOf(v); r.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice, reflect.UnsafePointer:
		return r.IsNil()
	}
	return false
}

// fail stops the test with what went wrong and the caller's message, if it gave one.
func fail(tb TB, what string, msg []any) {
	tb.Helper()
	switch {
	case len(msg) == 0:
		tb.Fatal(what)
	case len(msg) == 1:
		tb.Fatalf("%s: %v", what, msg[0])
	default:
		if format, ok := msg[0].(string); ok {
			tb.Fatalf("%s: %s", what, fmt.Sprintf(format, msg[1:]...))
		} else {
			tb.Fatalf("%s: %v", what, fmt.Sprint(msg...))
		}
	}
}
