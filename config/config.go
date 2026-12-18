// Package config reads a service's settings from its environment.
//
// Every setting of a ViaVeritas service comes from Vault, synced into the pod's environment, so this package only
// reads environment variables. A Loader collects every problem instead of stopping at the first, so a service that
// starts with three settings missing says so once, naming all three.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Environments are the values ENVIRONMENT may take.
var Environments = []string{"development", "staging", "production"}

// Loader reads variables through a lookup function and remembers every error.
type Loader struct {
	lookup func(string) (string, bool)
	errs   []error
}

// New reads the process environment.
func New() *Loader { return &Loader{lookup: os.LookupEnv} }

// FromMap reads a map instead of the environment, for tests.
func FromMap(m map[string]string) *Loader {
	return &Loader{lookup: func(k string) (string, bool) { v, ok := m[k]; return v, ok }}
}

func (l *Loader) get(key string) (string, bool) {
	v, ok := l.lookup(key)
	if !ok {
		return "", false
	}
	v = strings.TrimSpace(v)
	return v, v != ""
}

func (l *Loader) fail(key string, format string, args ...any) {
	l.errs = append(l.errs, fmt.Errorf("%s: "+format, append([]any{key}, args...)...))
}

// String returns the variable, or def when it is unset or empty.
func (l *Loader) String(key, def string) string {
	if v, ok := l.get(key); ok {
		return v
	}
	return def
}

// Required returns the variable and records an error when it is unset or empty.
func (l *Loader) Required(key string) string {
	v, ok := l.get(key)
	if !ok {
		l.fail(key, "required")
	}
	return v
}

// Int returns the variable as an integer, def when unset.
func (l *Loader) Int(key string, def int) int {
	v, ok := l.get(key)
	if !ok {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		l.fail(key, "not an integer")
		return def
	}
	return n
}

// Bool returns the variable as a boolean (true, false, 1, 0), def when unset.
func (l *Loader) Bool(key string, def bool) bool {
	v, ok := l.get(key)
	if !ok {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		l.fail(key, "not a boolean")
		return def
	}
	return b
}

// Duration returns the variable as a Go duration ("5s", "2m"), def when unset.
func (l *Loader) Duration(key string, def time.Duration) time.Duration {
	v, ok := l.get(key)
	if !ok {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		l.fail(key, "not a duration such as 5s or 2m")
		return def
	}
	return d
}

// OneOf returns the variable when it is one of allowed, def when unset, and records an error otherwise.
func (l *Loader) OneOf(key, def string, allowed ...string) string {
	v, ok := l.get(key)
	if !ok {
		return def
	}
	for _, a := range allowed {
		if v == a {
			return v
		}
	}
	l.fail(key, "must be one of %s", strings.Join(allowed, ", "))
	return def
}

// List returns the variable split on commas, without empty items; def when unset.
func (l *Loader) List(key string, def []string) []string {
	v, ok := l.get(key)
	if !ok {
		return def
	}
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Fail records an error found while checking a value, so it is reported with the rest.
func (l *Loader) Fail(key string, format string, args ...any) { l.fail(key, format, args...) }

// Err returns every recorded error joined, or nil.
func (l *Loader) Err() error { return errors.Join(l.errs...) }

// EnvName turns a service or caller name into the form used in variable names: bridge-gateway → BRIDGE_GATEWAY.
func EnvName(name string) string {
	return strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
}
