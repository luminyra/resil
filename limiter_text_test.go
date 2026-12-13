package resil

import (
	"strings"
	"testing"
	"time"
)

func TestLimiterConfigText(t *testing.T) {
	for text, want := range map[string]LimiterConfig{
		"60/1m burst=30":          {Rate: 60, Per: time.Minute, Burst: 30},
		"5/1h":                    {Rate: 5, Per: time.Hour},
		"0.5/1s wait=100ms":       {Rate: 0.5, Per: time.Second, MaxWait: 100 * time.Millisecond},
		"1/1h30m burst=2 wait=1m": {Rate: 1, Per: 90 * time.Minute, Burst: 2, MaxWait: time.Minute},
		"2/10s":                   {Rate: 2, Per: 10 * time.Second},
	} {
		var got LimiterConfig
		if err := got.UnmarshalText([]byte(text)); err != nil || got != want {
			t.Errorf("%q: %+v, %v", text, got, err)
		}
		if out, _ := want.MarshalText(); string(out) != text {
			t.Errorf("%+v = %q, want %q", want, out, text)
		}
	}
	var spaced LimiterConfig
	if err := spaced.UnmarshalText([]byte("  60/1m   wait=1s  burst=3 ")); err != nil || spaced.Burst != 3 || spaced.MaxWait != time.Second {
		t.Errorf("spaced: %+v, %v", spaced, err)
	}
	if got := (LimiterConfig{Rate: 10}).String(); got != "10/1s" {
		t.Errorf("zero Per = %q", got)
	}
}

func TestLimiterConfigTextErrors(t *testing.T) {
	for text, want := range map[string]string{
		"":               "empty",
		"60":             "rate/period",
		"x/1m":           `rate "x": invalid syntax`,
		"60/soon":        "period",
		"60/1m burst=x":  `burst "x"`,
		"60/1m wait=x":   "wait",
		"60/1m 30":       `unknown "30"`,
		"60/1m jitter=1": `unknown "jitter=1"`,
	} {
		cfg := LimiterConfig{Rate: 1}
		err := cfg.UnmarshalText([]byte(text))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", text, err, want)
		}
		if cfg.Rate != 1 {
			t.Errorf("%q: a failed parse changed the config", text)
		}
	}
}
