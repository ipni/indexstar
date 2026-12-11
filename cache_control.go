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
// {{jitter(min, max)}} expression is replaced, for each response, by a random
// whole number of seconds from min to max, both included. For example
// "public, s-maxage={{jitter(1080, 1200)}}" gives s-maxage between 1080 and
// 1200. Spaces are allowed around each part, as in
// "{{ jitter( 1080, 1200 ) }}". The braces mark the expression as something
// indexstar fills in, not text sent as is. A real Cache-Control value has
// none of them, so every {{...}} must be a valid expression, and a stray }}
// or a jitter( outside braces is an error too.
// All expressions in one response use the same random draw, so each lands at
// the same point of its range: "max-age={{jitter(300, 600)}},
// s-maxage={{jitter(1200, 2400)}}" keeps s-maxage about four times max-age.
// The rest of the value is sent as configured; indexstar does not interpret
// the directives.
//
// Without jitter, every response cached at the same moment expires at the
// same moment. A burst of lookups, such as one for newly published CIDs that
// are not indexed yet, then comes back as a burst once per cache lifetime and
// keeps the request rate oscillating for many hours. max is the longest
// lifetime sent. A CDN minimum TTL above min raises the shorter lifetimes
// back up, so it should be at most min.
type cacheControl struct {
	value string
	// parts is the fixed text around the expressions: parts[i] comes before
	// ages[i], and the last part ends the value. It is built once, so a
	// response only writes the parts and the numbers.
	parts []string
	ages  []ageRange
	// size is the length of all parts together.
	size int
}

// ageRange is the range of seconds of one {{jitter(min, max)}} expression.
type ageRange struct {
	min, max int64
}

const (
	exprOpen  = "{{"
	exprClose = "}}"
)

// maxDeltaSeconds bounds min and max: RFC 9111, section 1.2.2, lets a cache
// treat any larger delta-seconds as 2147483648.
const maxDeltaSeconds = 1<<31 - 1

// parseCacheControl parses value once, so that each response only needs to
// format the drawn ages. A value without {{...}} expressions is sent
// unchanged. An empty value means no Cache-Control header.
func parseCacheControl(value string) (cacheControl, error) {
	cc := cacheControl{value: value}
	var parts []string
	var ages []ageRange
	rest := value
	for {
		before, expr, found := strings.Cut(rest, exprOpen)
		if !found {
			break
		}
		expr, after, closed := strings.Cut(expr, exprClose)
		if !closed {
			return cacheControl{}, fmt.Errorf("unclosed %s", exprOpen)
		}
		age, err := parseJitter(expr)
		if err != nil {
			return cacheControl{}, fmt.Errorf("%s%s%s: %w", exprOpen, expr, exprClose, err)
		}
		parts = append(parts, before)
		ages = append(ages, age)
		rest = after
	}
	parts = append(parts, rest)
	// Text left over from a mistyped expression, such as braces forgotten
	// or only one of them, would go out as an invalid directive that the CDN
	// silently ignores.
	for _, p := range parts {
		if strings.Contains(p, exprClose) {
			return cacheControl{}, fmt.Errorf("%s without %s", exprClose, exprOpen)
		}
		if strings.Contains(p, "jitter(") {
			return cacheControl{}, fmt.Errorf("jitter( outside %s...%s", exprOpen, exprClose)
		}
	}
	if len(ages) == 0 {
		return cc, nil
	}
	cc.parts = parts
	cc.ages = ages
	for _, p := range cc.parts {
		cc.size += len(p)
	}
	return cc, nil
}

// parseJitter parses the "jitter(min, max)" inside {{...}}, with spaces
// allowed around each part.
func parseJitter(expr string) (ageRange, error) {
	const usage = "want {{jitter(min, max)}}"
	args, ok := strings.CutPrefix(strings.TrimSpace(expr), "jitter")
	if !ok {
		return ageRange{}, errors.New(usage)
	}
	args, ok = strings.CutPrefix(strings.TrimSpace(args), "(")
	if !ok {
		return ageRange{}, errors.New(usage)
	}
	args, ok = strings.CutSuffix(args, ")")
	if !ok {
		return ageRange{}, errors.New(usage)
	}
	minArg, maxArg, ok := strings.Cut(args, ",")
	if !ok {
		return ageRange{}, errors.New(usage)
	}
	lo, okMin := parseSeconds(minArg)
	hi, okMax := parseSeconds(maxArg)
	if !okMin || !okMax {
		return ageRange{}, fmt.Errorf("min and max must be whole numbers from 0 to %d", maxDeltaSeconds)
	}
	if lo > hi {
		return ageRange{}, errors.New("min must be at most max")
	}
	return ageRange{min: lo, max: hi}, nil
}

// parseSeconds parses a whole number of seconds from 0 to maxDeltaSeconds,
// written as digits only, with spaces around them allowed.
func parseSeconds(arg string) (int64, bool) {
	arg = strings.TrimSpace(arg)
	// strconv.ParseInt also takes a leading + or -.
	if arg == "" || arg[0] < '0' || arg[0] > '9' {
		return 0, false
	}
	n, err := strconv.ParseInt(arg, 10, 64)
	return n, err == nil && n <= maxDeltaSeconds
}

// String returns the header value for one response.
func (cc cacheControl) String() string {
	if len(cc.ages) == 0 {
		return cc.value
	}
	// One draw for all expressions, so they land at the same point of their
	// ranges.
	r := rand.Float64()
	var b strings.Builder
	// An age is at most 10 digits.
	b.Grow(cc.size + 10*len(cc.ages))
	var digits [10]byte
	for i, a := range cc.ages {
		b.WriteString(cc.parts[i])
		// r is below 1, but the product can round up to the full span, so
		// cap at max.
		seconds := min(a.min+int64(r*float64(a.max-a.min+1)), a.max)
		b.Write(strconv.AppendInt(digits[:0], seconds, 10))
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
