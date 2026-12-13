package resil

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// String returns cfg in the form UnmarshalText reads, such as
// "60/1m burst=30 wait=100ms".
func (cfg LimiterConfig) String() string {
	var b strings.Builder
	b.WriteString(strconv.FormatFloat(cfg.Rate, 'g', -1, 64))
	b.WriteByte('/')
	per := cfg.Per
	if per == 0 {
		per = time.Second
	}
	b.WriteString(shortDuration(per))
	if cfg.Burst != 0 {
		b.WriteString(" burst=" + strconv.Itoa(cfg.Burst))
	}
	if cfg.MaxWait != 0 {
		b.WriteString(" wait=" + shortDuration(cfg.MaxWait))
	}
	return b.String()
}

// MarshalText returns [LimiterConfig.String].
func (cfg LimiterConfig) MarshalText() ([]byte, error) {
	return []byte(cfg.String()), nil
}

// UnmarshalText reads a configuration written "rate/period", optionally
// followed by "burst=n" and "wait=duration" in any order, such as
// "60/1m burst=30" or "5/1s wait=100ms". Fields it does not mention are
// zero. It checks the syntax only; [NewLimiter] and [NewKeyedLimiter]
// check the values.
func (cfg *LimiterConfig) UnmarshalText(text []byte) error {
	fields := strings.Fields(string(text))
	if len(fields) == 0 {
		return errors.New(`resil: empty limiter config, want "rate/period", such as "60/1m burst=30"`)
	}
	rate, per, ok := strings.Cut(fields[0], "/")
	if !ok {
		return fmt.Errorf(`resil: limiter config %q: want "rate/period", such as "60/1m burst=30"`, text)
	}
	var out LimiterConfig
	var err error
	if out.Rate, err = strconv.ParseFloat(rate, 64); err != nil {
		return fmt.Errorf("resil: limiter rate %q: %w", rate, errors.Unwrap(err))
	}
	if out.Per, err = time.ParseDuration(per); err != nil {
		return fmt.Errorf("resil: limiter period: %w", err)
	}
	for _, f := range fields[1:] {
		key, value, _ := strings.Cut(f, "=")
		switch key {
		case "burst":
			if out.Burst, err = strconv.Atoi(value); err != nil {
				return fmt.Errorf("resil: limiter burst %q: %w", value, errors.Unwrap(err))
			}
		case "wait":
			if out.MaxWait, err = time.ParseDuration(value); err != nil {
				return fmt.Errorf("resil: limiter wait: %w", err)
			}
		default:
			return fmt.Errorf("resil: limiter config %q: unknown %q, want burst=n or wait=duration", text, f)
		}
	}
	*cfg = out
	return nil
}

// shortDuration writes d as it is usually typed: 1m rather than 1m0s.
func shortDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = s[:len(s)-2]
	}
	if strings.HasSuffix(s, "h0m") {
		s = s[:len(s)-2]
	}
	return s
}
