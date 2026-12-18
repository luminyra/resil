package resil

import (
	"math"
	"net/http"
	"testing"
	"time"
)

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	const maxDuration = time.Duration(math.MaxInt64)
	for _, tt := range []struct {
		value string
		want  time.Duration
		ok    bool
	}{
		{"", 0, false},
		{"  \t", 0, false},
		{"120", 2 * time.Minute, true},
		{" 120\t", 2 * time.Minute, true},
		{"0", 0, true},
		{"007", 7 * time.Second, true},
		{"9223372036", 9223372036 * time.Second, true},
		{"9223372037", maxDuration, true},
		{"99999999999999999999999999", maxDuration, true},
		{"99999999999999999999999999x", 0, false},
		{"-1", 0, false},
		{"+1", 0, false},
		{"1.5", 0, false},
		{"1e3", 0, false},
		{"5s", 0, false},
		{"1 2", 0, false},
		{"soon", 0, false},
		{"Fri, 18 Dec 2026 12:01:30 GMT", 90 * time.Second, true},
		{"Friday, 18-Dec-26 12:01:30 GMT", 90 * time.Second, true},
		{"Fri Dec 18 12:01:30 2026", 90 * time.Second, true},
		{"Fri, 18 Dec 2026 12:00:00 GMT", 0, true},
		{"Fri, 18 Dec 2026 11:00:00 GMT", 0, true},
		{"Fri, 18 Dec 2026 12:01:30 UTC", 0, false},
		{"Fri, 18 Dec 2026 12:01:30 +0000", 0, false},
		{"2026-12-18T12:01:30Z", 0, false},
		{"Fri, 18 Dec 2026", 0, false},
		{"Sat, 01 Jan 9999 00:00:00 GMT", maxDuration, true},
	} {
		got, ok := ParseRetryAfter(tt.value, now)
		if got != tt.want || ok != tt.ok {
			t.Errorf("ParseRetryAfter(%q) = %v, %v; want %v, %v", tt.value, got, ok, tt.want, tt.ok)
		}
	}
}

// ParseRetryAfter accepts the dates net/http does.
func TestParseRetryAfterMatchesHTTPParseTime(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	for _, value := range []string{
		"Fri, 18 Dec 2026 12:01:30 GMT",
		"Friday, 18-Dec-26 12:01:30 GMT",
		"Fri Dec 18 12:01:30 2026",
		"Fri, 18 Dec 2026 12:01:30 UTC",
		"18 Dec 2026",
	} {
		at, err := http.ParseTime(value)
		got, ok := ParseRetryAfter(value, now)
		if ok != (err == nil) || ok && got != max(at.Sub(now), 0) {
			t.Errorf("ParseRetryAfter(%q) = %v, %v; http.ParseTime = %v, %v", value, got, ok, at, err)
		}
	}
}
