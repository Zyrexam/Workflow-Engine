package engine

import (
	"context"
	"errors"
	"strconv"
	"testing"
)

func FuzzParseRunID(f *testing.F) {
	f.Add("1")
	f.Add("0")
	f.Add("-1")
	f.Add("abc")
	f.Add("9999999999999999999999")
	f.Fuzz(func(t *testing.T, s string) {
		id, err := ParseRunID(s)
		if err != nil {
			return
		}
		if id < 1 {
			t.Fatalf("id %d for %q", id, s)
		}
		if again, err2 := ParseRunID(strconv.FormatInt(id, 10)); err2 != nil || again != id {
			t.Fatalf("roundtrip %d -> %v err=%v", id, again, err2)
		}
	})
}

func FuzzIsRetryable(f *testing.F) {
	f.Add("boom")
	f.Add("")
	f.Fuzz(func(t *testing.T, msg string) {
		if IsRetryable(nil) {
			t.Fatal("nil retryable")
		}
		if !IsRetryable(errors.New(msg)) {
			t.Fatal("plain error not retryable")
		}
		if IsRetryable(Permanent(errors.New(msg))) {
			t.Fatal("permanent retryable")
		}
		if IsRetryable(context.Canceled) {
			t.Fatal("canceled retryable")
		}
	})
}

func FuzzParseOutput(f *testing.F) {
	f.Add(`{"a":1}`)
	f.Add(`[1,2,3]`)
	f.Add(`"x"`)
	f.Add(`not json`)
	f.Add(``)
	f.Fuzz(func(t *testing.T, raw string) {
		_ = parseOutput(raw)
	})
}
