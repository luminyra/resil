package resil

import (
	"math"
	"strings"
	"time"
)

// ParseRetryAfter parses the value of a Retry-After header (RFC 9110,
// section 10.2.3) into how long to wait from now. ok is false when value is
// empty or malformed; callers then fall back to their own backoff.
//
// The rules, applied after trimming spaces and tabs around value:
//
//   - delay-seconds is one or more ASCII digits and nothing else, so a
//     sign, a fraction, a unit or an exponent makes the value malformed;
//     negative delays in particular are rejected. "0" is valid and means
//     retry now. A delay beyond what a [time.Duration] holds, about 292
//     years, is capped at the largest Duration instead of overflowing.
//   - HTTP-date is any of the three formats RFC 9110 requires recipients to
//     accept, as [net/http.ParseTime] does: IMF-fixdate
//     ("Sun, 06 Nov 1994 08:49:37 GMT"), the obsolete RFC 850 format and
//     asctime. A date at or before now gives a zero wait with ok true, since
//     the server allows a retry now.
//
// ParseRetryAfter applies no upper limit of its own beyond overflow:
// callers should cap the wait at what they are prepared to honor. Extensions
// such as Retry-After-Ms are not parsed.
func ParseRetryAfter(value string, now time.Time) (wait time.Duration, ok bool) {
	value = strings.Trim(value, " \t")
	if value == "" {
		return 0, false
	}
	if value[0] >= '0' && value[0] <= '9' {
		return parseDelaySeconds(value)
	}
	// The layouts of net/http.ParseTime, without importing net/http.
	for _, layout := range [...]string{
		"Mon, 02 Jan 2006 15:04:05 GMT", // IMF-fixdate
		time.RFC850,
		time.ANSIC,
	} {
		if at, err := time.Parse(layout, value); err == nil {
			return max(at.Sub(now), 0), true // Sub saturates
		}
	}
	return 0, false
}

// parseDelaySeconds parses delay-seconds, 1*DIGIT, saturating at the
// largest Duration.
func parseDelaySeconds(value string) (time.Duration, bool) {
	const maxSeconds = math.MaxInt64 / int64(time.Second)
	var seconds int64
	for i := range len(value) {
		c := value[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		if seconds <= maxSeconds { // stop growing once over, but keep validating
			seconds = seconds*10 + int64(c-'0')
		}
	}
	if seconds > maxSeconds {
		return time.Duration(math.MaxInt64), true
	}
	return time.Duration(seconds) * time.Second, true
}
