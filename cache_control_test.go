package main

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// ages parses the max-age and s-maxage directives of a Cache-Control value.
func ages(t *testing.T, value string) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	for d := range strings.SplitSeq(value, ",") {
		name, arg, ok := strings.Cut(strings.TrimSpace(d), "=")
		if !ok || (name != "max-age" && name != "s-maxage") {
			continue
		}
		v, err := strconv.ParseInt(arg, 10, 64)
		require.NoError(t, err)
		out[name] = v
	}
	return out
}

// mustParse parses a Cache-Control setting that the test knows is valid.
func mustParse(t *testing.T, value string) cacheControl {
	t.Helper()
	cc, err := parseCacheControl(value)
	require.NoError(t, err)
	return cc
}

func TestCacheControlWithoutJitter(t *testing.T) {
	for _, v := range []string{
		"",
		"no-cache",
		"public, max-age=300, s-maxage=1200, stale-while-revalidate=60",
		// Sent as configured: indexstar does not interpret directives.
		`private="a,b", max-age="300", no-cache="Set-Cookie,Foo"`,
	} {
		require.Equal(t, v, mustParse(t, v).String())
	}
}

func TestCacheControlJitter(t *testing.T) {
	cc := mustParse(t, "public, max-age=jitter(300, 0.5), s-maxage=jitter( 1200 ,0.25 ), stale-while-revalidate=60, stale-if-error=120")

	seenMaxAge := map[int64]struct{}{}
	for range 1000 {
		v := cc.String()
		require.True(t, strings.HasPrefix(v, "public, max-age="), v)
		require.True(t, strings.HasSuffix(v, ", stale-while-revalidate=60, stale-if-error=120"), v)

		a := ages(t, v)
		require.GreaterOrEqual(t, a["max-age"], int64(300))
		require.Less(t, a["max-age"], int64(450))
		require.GreaterOrEqual(t, a["s-maxage"], int64(1200))
		require.Less(t, a["s-maxage"], int64(1500))
		seenMaxAge[a["max-age"]] = struct{}{}

		// Both expressions use the same draw r: max-age = 300*(1+r*0.5)
		// and s-maxage = 1200*(1+r*0.25), each truncated to whole seconds.
		rMaxAge := (float64(a["max-age"])/300 - 1) / 0.5
		rSMaxAge := (float64(a["s-maxage"])/1200 - 1) / 0.25
		require.InDelta(t, rMaxAge, rSMaxAge, 0.01, v)
	}
	// The values spread over the range rather than repeating one value.
	require.Greater(t, len(seenMaxAge), 100)
}

func TestCacheControlSameFractionKeepsRatio(t *testing.T) {
	cc := mustParse(t, "max-age=jitter(300, 0.5), s-maxage=jitter(1200, 0.5)")
	for range 1000 {
		a := ages(t, cc.String())
		// s-maxage is four times max-age before truncation to whole seconds.
		require.InDelta(t, 4*a["max-age"], a["s-maxage"], 4)
	}
}

func TestCacheControlZeroJitter(t *testing.T) {
	require.Equal(t, "s-maxage=1200", mustParse(t, "s-maxage=jitter(1200, 0)").String())
}

func TestCacheControlCapsStretchedAge(t *testing.T) {
	// Stays below the cap only until it is stretched.
	cc := mustParse(t, "max-age=jitter(2147483000, 1)")
	for range 100 {
		a := ages(t, cc.String())
		require.GreaterOrEqual(t, a["max-age"], int64(2147483000))
		require.LessOrEqual(t, a["max-age"], int64(maxDeltaSeconds))
	}
}

func TestParseCacheControlErrors(t *testing.T) {
	for _, v := range []string{
		"max-age=jitter(1200",
		"max-age=jitter(1200)",
		"max-age=jitter(, 0.5)",
		"max-age=jitter(soon, 0.5)",
		"max-age=jitter(-1, 0.5)",
		"max-age=jitter(2147483648, 0.5)",
		"max-age=jitter(1200, lots)",
		"max-age=jitter(1200, -0.1)",
		"max-age=jitter(1200, 1.01)",
		"max-age=jitter(1200, 5)",
		"max-age=jitter(1200, Inf)",
		"max-age=jitter(1200, NaN)",
		"max-age=jitter(300, 0.5), s-maxage=jitter(1200, 0.5",
	} {
		_, err := parseCacheControl(v)
		require.Error(t, err, v)
	}
}

func TestCacheControlsParseNamesVariable(t *testing.T) {
	saved := config
	t.Cleanup(func() { config = saved })
	config.Find.CacheControlNotFoundHeader = "public, s-maxage=jitter(1200, 5)"

	var cc cacheControls
	err := cc.parse()
	require.ErrorContains(t, err, `FIND_CACHE_CONTROL_NOT_FOUND_HEADER="public, s-maxage=jitter(1200, 5)": jitter(1200, 5): fraction must be a number from 0 to 1`)
}

func TestWithCacheControl(t *testing.T) {
	success := mustParse(t, "public, s-maxage=7200")
	notFound := mustParse(t, "public, s-maxage=1200")

	for _, tc := range []struct {
		name    string
		method  string
		handler http.HandlerFunc
		want    string
	}{
		{
			name:    "ok",
			method:  http.MethodGet,
			handler: func(w http.ResponseWriter, _ *http.Request) { writeJsonResponse(w, http.StatusOK, []byte("{}")) },
			want:    "public, s-maxage=7200",
		},
		{
			name:    "implicit ok on write",
			method:  http.MethodGet,
			handler: func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("{}")) },
			want:    "public, s-maxage=7200",
		},
		{
			name:    "head",
			method:  http.MethodHead,
			handler: func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) },
			want:    "public, s-maxage=7200",
		},
		{
			name:    "not found",
			method:  http.MethodGet,
			handler: func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "", http.StatusNotFound) },
			want:    "public, s-maxage=1200",
		},
		{
			name:    "bad request",
			method:  http.MethodGet,
			handler: func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "", http.StatusBadRequest) },
		},
		{
			name:    "server error",
			method:  http.MethodGet,
			handler: func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "", http.StatusInternalServerError) },
		},
		{
			name:    "options",
			method:  http.MethodOptions,
			handler: func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) },
		},
		{
			name:   "handler sets its own",
			method: http.MethodGet,
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Cache-Control", "no-store")
				w.WriteHeader(http.StatusOK)
			},
			want: "no-store",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			withCacheControl(success, notFound, tc.handler)(rec, httptest.NewRequest(tc.method, "/cid/x", nil))
			require.Equal(t, tc.want, rec.Header().Get("Cache-Control"))
		})
	}
}

func TestWithCacheControlFlush(t *testing.T) {
	success := mustParse(t, "public, s-maxage=7200")
	rec := httptest.NewRecorder()
	withCacheControl(success, cacheControl{}, func(w http.ResponseWriter, _ *http.Request) {
		f, ok := w.(http.Flusher)
		require.True(t, ok, "wrapped writer must stay flushable for NDJSON streaming")
		f.Flush()
		require.NoError(t, http.NewResponseController(w).Flush())
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		require.True(t, ok, "wrapped writer must unwrap for http.ResponseController")
		require.Same(t, rec, u.Unwrap())
		_, _ = w.Write([]byte("{}\n"))
	})(rec, httptest.NewRequest(http.MethodGet, "/cid/x", nil))
	require.True(t, rec.Flushed)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "public, s-maxage=7200", rec.Header().Get("Cache-Control"))
}

func TestWithCacheControlUnset(t *testing.T) {
	called := false
	next := func(http.ResponseWriter, *http.Request) { called = true }
	h := withCacheControl(cacheControl{}, cacheControl{}, next)
	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest(http.MethodGet, "/cid/x", nil))
	require.True(t, called)
	require.Empty(t, rec.Header().Get("Cache-Control"))
}
