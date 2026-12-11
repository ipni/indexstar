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
		// Single braces can be in a quoted directive value.
		`no-cache="{Foo}"`,
	} {
		require.Equal(t, v, mustParse(t, v).String())
	}
}

func TestCacheControlJitter(t *testing.T) {
	cc := mustParse(t, "public, max-age={{jitter(300, 450)}}, s-maxage={{jitter( 1200 ,1500 )}}, stale-while-revalidate=60, stale-if-error=120")

	seenMaxAge := map[int64]struct{}{}
	for range 1000 {
		v := cc.String()
		require.True(t, strings.HasPrefix(v, "public, max-age="), v)
		require.True(t, strings.HasSuffix(v, ", stale-while-revalidate=60, stale-if-error=120"), v)

		a := ages(t, v)
		require.GreaterOrEqual(t, a["max-age"], int64(300))
		require.LessOrEqual(t, a["max-age"], int64(450))
		require.GreaterOrEqual(t, a["s-maxage"], int64(1200))
		require.LessOrEqual(t, a["s-maxage"], int64(1500))
		seenMaxAge[a["max-age"]] = struct{}{}

		// Both expressions use the same draw r, so they sit at the same
		// point of their ranges: max-age = 300+r*151 and
		// s-maxage = 1200+r*301, each rounded down to whole seconds.
		rMaxAge := float64(a["max-age"]-300) / 151
		rSMaxAge := float64(a["s-maxage"]-1200) / 301
		require.InDelta(t, rMaxAge, rSMaxAge, 0.01, v)
	}
	// The values spread over the range rather than repeating one value.
	require.Greater(t, len(seenMaxAge), 100)
}

func TestCacheControlJitterSpaces(t *testing.T) {
	for _, v := range []string{
		"s-maxage={{jitter(1200,1200)}}",
		"s-maxage={{ jitter( 1200, 1200 ) }}",
		"s-maxage={{  jitter  (  1200  ,  1200  )  }}",
		"s-maxage={{\tjitter(1200,\t1200)\t}}",
	} {
		require.Equal(t, "s-maxage=1200", mustParse(t, v).String(), v)
	}
}

func TestCacheControlJitterReachesBothEnds(t *testing.T) {
	cc := mustParse(t, "s-maxage={{jitter(1199, 1200)}}")
	seen := map[int64]struct{}{}
	for range 1000 {
		a := ages(t, cc.String())
		require.GreaterOrEqual(t, a["s-maxage"], int64(1199))
		require.LessOrEqual(t, a["s-maxage"], int64(1200))
		seen[a["s-maxage"]] = struct{}{}
	}
	require.Len(t, seen, 2)
}

func TestCacheControlJitterSingleValue(t *testing.T) {
	require.Equal(t, "s-maxage=1200", mustParse(t, "s-maxage={{jitter(1200, 1200)}}").String())
}

func TestCacheControlJitterFullRange(t *testing.T) {
	cc := mustParse(t, "max-age={{jitter(0, 2147483647)}}")
	var low, high int
	for range 100 {
		a := ages(t, cc.String())
		require.GreaterOrEqual(t, a["max-age"], int64(0))
		require.LessOrEqual(t, a["max-age"], int64(maxDeltaSeconds))
		if a["max-age"] < 1<<30 {
			low++
		} else {
			high++
		}
	}
	// The draw spreads over the whole range: a draw stuck at min or max
	// lands all values in one half. By chance that happens once in 2^99 runs.
	require.Positive(t, low)
	require.Positive(t, high)
}

func TestParseCacheControlErrors(t *testing.T) {
	for _, v := range []string{
		"max-age={{jitter(1080, 1200)",
		"max-age={{jitter(1080, 1200)}",
		"max-age={{jitter(1080, 1200}}",
		"max-age={{jitter 1080, 1200}}",
		"max-age={{jiter(1080, 1200)}}",
		"max-age={{ }}",
		"max-age={{1080}}",
		"max-age={{jitter(1080, 1200)x}}",
		"max-age={{jitter(1200)}}",
		// Braces forgotten, or only one of them.
		"max-age=jitter(1080, 1200)",
		"max-age={jitter(1080, 1200)}",
		"max-age={jitter(1080, 1200)}}",
		"max-age=jitter(1080, 1200)}}",
		"max-age={{jitter(1080, 1200)}}, s-maxage=jitter(1080, 1200)",
		"max-age={{jitter(1080, 1200)}}}}",
		"max-age=1200}}",
		"max-age={{jitter(, 1200)}}",
		"max-age={{jitter(1200, )}}",
		"max-age={{jitter(soon, 1200)}}",
		"max-age={{jitter(1080, later)}}",
		"max-age={{jitter(1080.5, 1200)}}",
		"max-age={{jitter(-1, 1200)}}",
		"max-age={{jitter(-0, 1200)}}",
		"max-age={{jitter(+1080, 1200)}}",
		"max-age={{jitter(1080, +1200)}}",
		"max-age={{jitter(1080, - 1200)}}",
		"max-age={{jitter(1_080, 1200)}}",
		"max-age={{jitter(0x10, 1200)}}",
		"max-age={{jitter(0, 2147483648)}}",
		"max-age={{jitter(1200, 1080)}}",
		"max-age={{jitter(1080, 1200, 1300)}}",
		"max-age={{jitter(300, 450)}}, s-maxage={{jitter(1200, 1500)",
	} {
		_, err := parseCacheControl(v)
		require.Error(t, err, v)
	}
}

func TestCacheControlsParseNamesVariable(t *testing.T) {
	saved := config
	t.Cleanup(func() { config = saved })
	config.Find.CacheControlNotFoundHeader = "public, s-maxage={{jitter(1200, 1080)}}"

	var cc cacheControls
	err := cc.parse()
	require.ErrorContains(t, err, `FIND_CACHE_CONTROL_NOT_FOUND_HEADER="public, s-maxage={{jitter(1200, 1080)}}": {{jitter(1200, 1080)}}: min must be at most max`)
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
