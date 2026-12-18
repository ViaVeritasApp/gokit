package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoaderReadsAndDefaults(t *testing.T) {
	l := FromMap(map[string]string{
		"NAME":  " gateway ",
		"COUNT": "7",
		"ON":    "true",
		"WAIT":  "250ms",
		"ENV":   "staging",
		"LIST":  "a, b,,c ",
		"BLANK": "   ",
	})
	if got := l.String("NAME", "x"); got != "gateway" {
		t.Errorf("String = %q", got)
	}
	if got := l.String("BLANK", "def"); got != "def" {
		t.Errorf("blank String = %q, want the default", got)
	}
	if got := l.Int("COUNT", 1); got != 7 {
		t.Errorf("Int = %d", got)
	}
	if got := l.Int("MISSING", 3); got != 3 {
		t.Errorf("missing Int = %d", got)
	}
	if !l.Bool("ON", false) {
		t.Error("Bool = false")
	}
	if got := l.Duration("WAIT", time.Second); got != 250*time.Millisecond {
		t.Errorf("Duration = %v", got)
	}
	if got := l.OneOf("ENV", "development", Environments...); got != "staging" {
		t.Errorf("OneOf = %q", got)
	}
	if got := strings.Join(l.List("LIST", nil), "|"); got != "a|b|c" {
		t.Errorf("List = %q", got)
	}
	if err := l.Err(); err != nil {
		t.Fatalf("Err = %v", err)
	}
}

func TestLoaderCollectsEveryError(t *testing.T) {
	l := FromMap(map[string]string{"COUNT": "seven", "ENV": "local", "WAIT": "soon", "ON": "maybe"})
	l.Required("TOKEN")
	l.Int("COUNT", 1)
	l.OneOf("ENV", "development", Environments...)
	l.Duration("WAIT", time.Second)
	l.Bool("ON", false)
	err := l.Err()
	if err == nil {
		t.Fatal("Err = nil")
	}
	for _, want := range []string{"TOKEN: required", "COUNT: not an integer", "ENV: must be one of", "WAIT: not a duration", "ON: not a boolean"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
}

func TestEnvName(t *testing.T) {
	if got := EnvName("bridge-gateway"); got != "BRIDGE_GATEWAY" {
		t.Errorf("EnvName = %q", got)
	}
}
