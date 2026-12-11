package main

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/nettest"
)

// TestFindCacheControl checks the Cache-Control header the running server
// sends on lookups, with the find headers and jitter set as in production.
func (s *serverTestSuite) TestFindCacheControl() {
	t := s.T()

	saved := config
	t.Cleanup(func() { config = saved })
	config.Find.CacheControlSuccessHeader = "public, s-maxage={{jitter(6480, 7200)}}"
	config.Find.CacheControlNotFoundHeader = "public, s-maxage={{jitter(1080, 1200)}}"
	config.DelegatedRouting.CacheControlSuccessHeader = "public, max-age=300, s-maxage={{jitter(270, 300)}}"
	s.restartServer()

	decoded, err := cid.Decode(testFindCID)
	require.NoError(t, err)

	found := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		writeOneLineJSON(t, w, `
			{
				"MultihashResults": [{
					"Multihash": %[1]q,
					"ProviderResults": [{
						"ContextID": "Y3R4MQ==",
						"Metadata": "gBI=",
						"Provider": {"ID": %[2]q, "Addrs": [%[3]q]}
					}]
				}]
			}`,
			base64.StdEncoding.EncodeToString(decoded.Hash()),
			testProviderID,
			testProviderAddr,
		)
	}
	notFound := func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "", http.StatusNotFound)
	}
	// dropConnection makes the backend request fail in transport, which
	// the JSON path reports as 504.
	dropConnection := func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}

	const (
		json   = "application/json"
		ndjson = "application/x-ndjson"
	)
	type secondsRange struct{ min, max int }
	cidPath := "/cid/" + testFindCID

	for _, tc := range []struct {
		name    string
		method  string
		path    string
		accept  string
		backend http.HandlerFunc
		status  int
		// sMaxAge is the range s-maxage must fall in, both ends included;
		// nil means no Cache-Control header.
		sMaxAge *secondsRange
	}{
		{"cid found json", http.MethodGet, cidPath, json, found, http.StatusOK, &secondsRange{6480, 7200}},
		{"cid found ndjson", http.MethodGet, cidPath, ndjson, found, http.StatusOK, &secondsRange{6480, 7200}},
		{"multihash found", http.MethodGet, "/multihash/" + decoded.Hash().B58String(), json, found, http.StatusOK, &secondsRange{6480, 7200}},
		{"cid not found json", http.MethodGet, cidPath, json, notFound, http.StatusNotFound, &secondsRange{1080, 1200}},
		{"cid not found ndjson", http.MethodGet, cidPath, ndjson, notFound, http.StatusNotFound, &secondsRange{1080, 1200}},
		{"bad cid", http.MethodGet, "/cid/not-a-cid", json, found, http.StatusBadRequest, nil},
		{"backend failed", http.MethodGet, cidPath, json, dropConnection, http.StatusGatewayTimeout, nil},
		{"options", http.MethodOptions, cidPath, json, found, http.StatusAccepted, nil},
		{"head", http.MethodHead, cidPath, json, found, http.StatusMethodNotAllowed, nil},
		{"delegated routing found", http.MethodGet, "/routing/v1/providers/" + testFindCID, json, found, http.StatusOK, &secondsRange{270, 300}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.backendHandler = tc.backend

			req, err := http.NewRequest(tc.method, fmt.Sprintf("http://%s%s", s.srvListener.Addr(), tc.path), nil)
			require.NoError(t, err)
			req.Header.Set("Accept", tc.accept)

			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, tc.status, resp.StatusCode)

			cc := resp.Header.Get("Cache-Control")
			if tc.sMaxAge == nil {
				require.Empty(t, cc)
				return
			}
			require.True(t, strings.HasPrefix(cc, "public, "), cc)
			var sMaxAge int
			for d := range strings.SplitSeq(cc, ",") {
				if v, ok := strings.CutPrefix(strings.TrimSpace(d), "s-maxage="); ok {
					sMaxAge, err = strconv.Atoi(v)
					require.NoError(t, err)
				}
			}
			require.GreaterOrEqual(t, sMaxAge, tc.sMaxAge.min, cc)
			require.LessOrEqual(t, sMaxAge, tc.sMaxAge.max, cc)
		})
	}
}

// TestDelegatedNDJSONNotFoundReplacesSuccessHeader checks that a 404 sent
// after the success header was set carries the not-found setting, also when
// that setting is empty.
func (s *serverTestSuite) TestDelegatedNDJSONNotFoundReplacesSuccessHeader() {
	t := s.T()

	saved := config
	t.Cleanup(func() { config = saved })
	config.DelegatedRouting.CacheControlSuccessHeader = "public, s-maxage=7200"
	config.DelegatedRouting.CacheControlNotFoundHeader = ""
	s.restartServer()

	s.backendHandler = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		writeOneLineJSON(t, w, `{"ContextID":"Y3R4MQ==","Metadata":"gBI=","Provider":{"ID":%q,"Addrs":[%q]}}`,
			testProviderID, testProviderAddr)
	}

	// The filter drops the only provider, so the response becomes a 404
	// after the success header was set for streaming.
	req, err := http.NewRequest(http.MethodGet,
		fmt.Sprintf("http://%s/routing/v1/providers/%s?filter-protocols=no-such-protocol", s.srvListener.Addr(), testFindCID), nil)
	require.NoError(t, err)
	req.Header.Set("Accept", "application/x-ndjson")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Empty(t, resp.Header.Values("Cache-Control"))
}

// TestServeRejectsBadCacheControl checks that a bad Cache-Control setting
// stops the server at startup.
func (s *serverTestSuite) TestServeRejectsBadCacheControl() {
	t := s.T()

	saved := config
	t.Cleanup(func() { config = saved })
	config.DelegatedRouting.CacheControlSuccessHeader = "public, s-maxage={{jitter(7200)}}"

	s.stopServer()
	listener, err := nettest.NewLocalListener("tcp")
	require.NoError(t, err)
	defer listener.Close()
	srv := &server{ctx: t.Context(), listener: listener, metricsListener: listener}

	var errs []error
	for err := range srv.Serve() {
		errs = append(errs, err)
	}
	require.Len(t, errs, 1)
	require.ErrorContains(t, errs[0], "DELEGATED_ROUTING_CACHE_CONTROL_SUCCESS_HEADER")

	// TearDownTest stops a running server.
	config = saved
	s.startServer()
}
