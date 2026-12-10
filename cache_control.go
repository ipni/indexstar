package main

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
)

// cacheControl is a Cache-Control header value in which each
// jitter(seconds, fraction) expression is replaced, for each response, by
// seconds stretched by a random factor in [1, 1+fraction). For example
// "public, s-maxage=jitter(1200, 0.5)" gives s-maxage between 1200 and 1799.
// All expressions in one response use the same random draw, so
// "max-age=jitter(300, 0.5), s-maxage=jitter(1200, 0.5)" keeps s-maxage four
// times max-age.
// The rest of the value is sent as configured; indexstar does not interpret
// the directives.
//
// Without jitter, every response cached at the same moment expires at the
// same moment. A burst of lookups, such as one for newly published CIDs that
// are not indexed yet, then comes back as a burst once per cache lifetime and
// keeps the request rate oscillating for many hours. The jitter only ever
// lengthens the lifetime, so the configured seconds stay the minimum, and a
// CDN minimum TTL set to the same value does not clamp the spread away.
type cacheControl struct {
	value string
	// parts is the fixed text around the expressions: parts[i] comes before
	// ages[i], and the last part ends the value. It is built once, so a
	// response only writes the parts and the numbers.
	parts []string
	ages  []jitteredAge
	// size is the length of all parts together.
	size int
}

type jitteredAge struct {
	seconds int64
	jitter  float64
}

const jitterPrefix = "jitter("

// maxJitter bounds the fraction: at most double a lifetime. A larger value
// is more likely a typo, such as 5 for 0.5, than a wish for lifetimes up to
// six times longer.
const maxJitter = 1.0

// maxDeltaSeconds caps a stretched age: RFC 9111, section 1.2.2, lets a cache
// treat any larger delta-seconds as 2147483648, and the cap keeps the
// multiplication from overflowing.
const maxDeltaSeconds = 1<<31 - 1

// parseCacheControl parses value once, so that each response only needs to
// format the stretched ages. A value without jitter expressions is sent
// unchanged. An empty value means no Cache-Control header.
func parseCacheControl(value string) (cacheControl, error) {
	cc := cacheControl{value: value}
	var parts []string
	var ages []jitteredAge
	rest := value
	for {
		before, expr, found := strings.Cut(rest, jitterPrefix)
		if !found {
			break
		}
		args, after, closed := strings.Cut(expr, ")")
		if !closed {
			return cacheControl{}, fmt.Errorf("unclosed %s...)", jitterPrefix)
		}
		age, err := parseJitterArgs(args)
		if err != nil {
			return cacheControl{}, fmt.Errorf("%s%s): %w", jitterPrefix, args, err)
		}
		parts = append(parts, before)
		ages = append(ages, age)
		rest = after
	}
	if len(ages) == 0 {
		return cc, nil
	}
	cc.parts = append(parts, rest)
	cc.ages = ages
	for _, p := range cc.parts {
		cc.size += len(p)
	}
	return cc, nil
}

// parseJitterArgs parses the "seconds, fraction" inside jitter(...).
func parseJitterArgs(args string) (jitteredAge, error) {
	secondsArg, jitterArg, ok := strings.Cut(args, ",")
	if !ok {
		return jitteredAge{}, errors.New("want jitter(seconds, fraction)")
	}
	seconds, err := strconv.ParseInt(strings.TrimSpace(secondsArg), 10, 64)
	if err != nil || seconds < 0 || seconds > maxDeltaSeconds {
		return jitteredAge{}, fmt.Errorf("seconds must be a whole number from 0 to %d", maxDeltaSeconds)
	}
	jitter, err := strconv.ParseFloat(strings.TrimSpace(jitterArg), 64)
	// The comparisons are false for NaN, so it is rejected too.
	if err != nil || !(jitter >= 0 && jitter <= maxJitter) {
		return jitteredAge{}, fmt.Errorf("fraction must be a number from 0 to %v", maxJitter)
	}
	return jitteredAge{seconds: seconds, jitter: jitter}, nil
}

// String returns the header value for one response.
func (cc cacheControl) String() string {
	if len(cc.ages) == 0 {
		return cc.value
	}
	// One draw for all expressions, so they stretch together.
	r := rand.Float64()
	var b strings.Builder
	// A stretched age is at most 10 digits.
	b.Grow(cc.size + 10*len(cc.ages))
	var digits [10]byte
	for i, a := range cc.ages {
		b.WriteString(cc.parts[i])
		seconds := min(float64(a.seconds)*(1+r*a.jitter), maxDeltaSeconds)
		b.Write(strconv.AppendInt(digits[:0], int64(seconds), 10))
	}
	b.WriteString(cc.parts[len(cc.ages)])
	return b.String()
}

// cacheControls holds the parsed Cache-Control settings.
type cacheControls struct {
	findSuccess, findNotFound           cacheControl
	delegatedSuccess, delegatedNotFound cacheControl
}

// parse parses the Cache-Control settings in config. An error names the
// environment variable with the bad value.
func (cc *cacheControls) parse() error {
	for _, c := range []struct {
		env   string
		value string
		out   *cacheControl
	}{
		{"FIND_CACHE_CONTROL_SUCCESS_HEADER", config.Find.CacheControlSuccessHeader, &cc.findSuccess},
		{"FIND_CACHE_CONTROL_NOT_FOUND_HEADER", config.Find.CacheControlNotFoundHeader, &cc.findNotFound},
		{"DELEGATED_ROUTING_CACHE_CONTROL_SUCCESS_HEADER", config.DelegatedRouting.CacheControlSuccessHeader, &cc.delegatedSuccess},
		{"DELEGATED_ROUTING_CACHE_CONTROL_NOT_FOUND_HEADER", config.DelegatedRouting.CacheControlNotFoundHeader, &cc.delegatedNotFound},
	} {
		parsed, err := parseCacheControl(c.value)
		if err != nil {
			return fmt.Errorf("%s=%q: %w", c.env, c.value, err)
		}
		*c.out = parsed
	}
	return nil
}

// set sets the Cache-Control header of h to cc, or removes it if cc is
// empty, so that it replaces any value set earlier in the response.
func (cc cacheControl) set(h http.Header) {
	if cc.value == "" {
		h.Del("Cache-Control")
		return
	}
	h.Set("Cache-Control", cc.String())
}

// withCacheControl sets the Cache-Control header of GET and HEAD responses
// from next that do not set one themselves: success for 200 responses and
// notFound for 404 responses. Other responses get no header.
func withCacheControl(success, notFound cacheControl, next http.HandlerFunc) http.HandlerFunc {
	if success.value == "" && notFound.value == "" {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			next(w, r)
			return
		}
		next(&cacheControlWriter{ResponseWriter: w, success: success, notFound: notFound}, r)
	}
}

type cacheControlWriter struct {
	http.ResponseWriter
	success     cacheControl
	notFound    cacheControl
	wroteHeader bool
}

func (cw *cacheControlWriter) WriteHeader(code int) {
	if !cw.wroteHeader {
		cw.wroteHeader = true
		h := cw.Header()
		if h.Get("Cache-Control") == "" {
			switch code {
			case http.StatusOK:
				cw.success.set(h)
			case http.StatusNotFound:
				cw.notFound.set(h)
			}
		}
	}
	cw.ResponseWriter.WriteHeader(code)
}

func (cw *cacheControlWriter) Write(b []byte) (int, error) {
	if !cw.wroteHeader {
		cw.WriteHeader(http.StatusOK)
	}
	return cw.ResponseWriter.Write(b)
}

// Flush keeps streaming NDJSON responses working through the wrapper.
func (cw *cacheControlWriter) Flush() {
	if !cw.wroteHeader {
		cw.WriteHeader(http.StatusOK)
	}
	if f, ok := cw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (cw *cacheControlWriter) Unwrap() http.ResponseWriter {
	return cw.ResponseWriter
}
