package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ipni/indexstar/metrics"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cli "github.com/urfave/cli/v2"
)

const (
	testAdCid  = "baguqeeramn7wuqr5fbyjw6cd4gz5tl3vsakupprlqkugpc67ekkbhtxiduva"
	testAdCid2 = "baguqeerahy6ojpaphwixuksl2huqmncb7b4bickunaj2rr2faub2okzhcseq"
)

func TestMergeAdStatuses(t *testing.T) {
	early := time.Date(2026, 12, 23, 7, 0, 0, 0, time.UTC)
	late := early.Add(time.Hour)

	indexed := func(at *time.Time) *adStatus {
		return &adStatus{Ad: testAdCid, Indexed: true, IndexedTime: at, State: "indexed"}
	}
	state := func(s string) *adStatus { return &adStatus{Ad: testAdCid, State: s} }
	frozen := &adStatus{Ad: testAdCid, State: "indexed", Frozen: true}
	skipped := &adStatus{Ad: testAdCid, State: "skipped", SkipReason: "decodeErr", SkippedTime: &early}

	withFrozen := func(st *adStatus) *adStatus {
		f := *st
		f.Frozen = true
		return &f
	}
	rejected := &adStatus{Ad: testAdCid, Error: "cannot decode advertisement cid"}

	tests := []struct {
		name      string
		statuses  []*adStatus
		best      *adStatus
		fractions map[string]float64
	}{
		{"all indexed", []*adStatus{indexed(&early), indexed(&late)}, indexed(&early), map[string]float64{"indexed": 1}},
		{"earliest indexed wins", []*adStatus{indexed(&late), indexed(&early)}, indexed(&early), map[string]float64{"indexed": 1}},
		{"a known time wins", []*adStatus{indexed(nil), indexed(&late)}, indexed(&late), map[string]float64{"indexed": 1}},
		{"indexed over resyncing", []*adStatus{state("resyncing"), indexed(&late)}, indexed(&late), map[string]float64{"indexed": 0.5, "resyncing": 0.5}},
		{"resyncing over pending", []*adStatus{state("pending"), state("resyncing")}, state("resyncing"), map[string]float64{"pending": 0.5, "resyncing": 0.5}},
		{"pending over frozen", []*adStatus{frozen, state("pending")}, state("pending"), map[string]float64{"pending": 0.5, "frozen": 0.5}},
		{"indexed over frozen", []*adStatus{frozen, indexed(&late)}, indexed(&late), map[string]float64{"indexed": 0.5, "frozen": 0.5}},
		{"resyncing over frozen", []*adStatus{frozen, state("resyncing")}, state("resyncing"), map[string]float64{"resyncing": 0.5, "frozen": 0.5}},
		{"skipped over frozen", []*adStatus{frozen, skipped}, skipped, map[string]float64{"skipped": 0.5, "frozen": 0.5}},
		{"unknown over frozen", []*adStatus{frozen, state("unknown")}, state("unknown"), map[string]float64{"unknown": 0.5, "frozen": 0.5}},
		{"no answer over frozen", []*adStatus{frozen, nil}, state("unknown"), map[string]float64{"unknown": 0.5, "frozen": 0.5}},
		{"rejected over frozen", []*adStatus{frozen, rejected}, state("unknown"), map[string]float64{"unknown": 0.5, "frozen": 0.5}},
		{"all frozen", []*adStatus{frozen, frozen}, frozen, map[string]float64{"frozen": 1}},
		{"skipped over unknown", []*adStatus{state("unknown"), skipped}, skipped, map[string]float64{"skipped": 0.5, "unknown": 0.5}},
		{"skipped while frozen", []*adStatus{withFrozen(skipped), state("unknown")}, withFrozen(skipped), map[string]float64{"skipped": 0.5, "unknown": 0.5}},
		{"skipped while frozen over frozen", []*adStatus{frozen, withFrozen(skipped)}, withFrozen(skipped), map[string]float64{"skipped": 0.5, "frozen": 0.5}},
		{"pending while frozen", []*adStatus{frozen, withFrozen(state("pending"))}, withFrozen(state("pending")), map[string]float64{"pending": 0.5, "frozen": 0.5}},
		{"resyncing while frozen", []*adStatus{state("pending"), withFrozen(state("resyncing"))}, withFrozen(state("resyncing")), map[string]float64{"pending": 0.5, "resyncing": 0.5}},
		{"no answer counts as unknown", []*adStatus{nil, indexed(&early)}, indexed(&early), map[string]float64{"indexed": 0.5, "unknown": 0.5}},
		{"no answer and unknown", []*adStatus{nil, state("unknown")}, state("unknown"), map[string]float64{"unknown": 1}},
		{"rejected by the first", []*adStatus{rejected, indexed(&early)}, indexed(&early), map[string]float64{"indexed": 0.5, "unknown": 0.5}},
		{"rejected by the last", []*adStatus{state("unknown"), rejected}, state("unknown"), map[string]float64{"unknown": 1}},
		{"rejected by all", []*adStatus{rejected, rejected}, rejected, nil},
		{"rejected by all that answer", []*adStatus{nil, rejected}, rejected, nil},
		{"unfamiliar state counts as unknown", []*adStatus{state("new"), state("pending")}, state("pending"), map[string]float64{"pending": 0.5, "unknown": 0.5}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := *tt.best
			want.StateFractions = tt.fractions
			require.Equal(t, want, mergeAdStatuses(tt.statuses))
		})
	}
}

// startAdStatusServer runs a server made by NewServer from command line flags,
// with the given ad status backends, and returns its URL.
func startAdStatusServer(t *testing.T, backends ...http.HandlerFunc) string {
	t.Helper()
	s, _ := startServerFromFlags(t, nil, backends...)
	return serverURL(s)
}

func serverURL(s *server) string {
	return "http://" + s.listener.Addr().String()
}

// startServerFromFlags runs a server made by NewServer from command line flags:
// extraArgs and the given ad status backends. It returns the server and the
// flags' context, which Reload takes.
func startServerFromFlags(t *testing.T, extraArgs []string, backends ...http.HandlerFunc) (*server, *cli.Context) {
	t.Helper()
	// The server does not start without a providers backend
	providers := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, err := io.WriteString(w, "[]")
		assert.NoError(t, err)
	}))
	t.Cleanup(providers.Close)
	args := []string{
		"indexstar", "--listen=127.0.0.1:0", "--metrics=127.0.0.1:0",
		"--backends=" + providers.URL, "--providersBackends=" + providers.URL,
	}
	args = append(args, extraArgs...)
	for _, h := range backends {
		b := httptest.NewServer(h)
		t.Cleanup(b.Close)
		args = append(args, "--adStatusBackends="+b.URL)
	}

	type startedServer struct {
		srv  *server
		cctx *cli.Context
	}
	started := make(chan startedServer, 1)
	finished := make(chan error, 1)
	go func() {
		finished <- runApp(t.Context(), args, nil, 0, func(c *cli.Context) (serverInterface, error) {
			s, err := NewServer(c)
			if err != nil {
				return nil, err
			}
			started <- startedServer{srv: s.(*server), cctx: c}
			return s, nil
		})
	}()
	select {
	case s := <-started:
		// t.Context is cancelled before cleanups run, which stops the server
		t.Cleanup(func() { assert.NoError(t, <-finished) })
		return s.srv, s.cctx
	case err := <-finished:
		require.FailNow(t, "server did not start", "%v", err)
		return nil, nil
	}
}

// adStatusHandler answers with the given statuses, after checking that it was
// sent a batch request for the advertisements wantAds.
func adStatusHandler(t *testing.T, wantAds []string, statuses string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/sync/status/ad", r.URL.Path)
		var req adStatusRequest
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		assert.Equal(t, wantAds, req.Ads)
		_, err := io.WriteString(w, `{"Statuses":[`+statuses+`]}`)
		assert.NoError(t, err)
	}
}

func failingBackend(w http.ResponseWriter, _ *http.Request) {
	http.Error(w, "", http.StatusInternalServerError)
}

func unusedBackend(t *testing.T) http.HandlerFunc {
	return func(http.ResponseWriter, *http.Request) { assert.Fail(t, "unexpected backend request") }
}

func doRequest(t *testing.T, method, url, body string, header http.Header) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	require.NoError(t, err)
	if header != nil {
		req.Header = header
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, resp.Header, string(bytes.TrimSpace(data))
}

func TestAdStatusGet(t *testing.T) {
	ads := []string{testAdCid}
	url := startAdStatusServer(t,
		adStatusHandler(t, ads, `{"Ad":"`+testAdCid+`","Indexed":false,"State":"unknown","Frozen":false}`),
		adStatusHandler(t, ads, `{"Ad":"`+testAdCid+`","Indexed":true,"IndexedTime":"2026-12-23T07:23:09.542931Z","State":"indexed","Frozen":false}`),
	)

	code, header, body := doRequest(t, http.MethodGet, url+"/sync/status/ad/"+testAdCid, "", nil)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "*", header.Get("Access-Control-Allow-Origin"))
	require.Equal(t, "application/json; charset=utf-8", header.Get("Content-Type"))
	require.JSONEq(t, `{
		"Ad": "`+testAdCid+`",
		"Indexed": true,
		"IndexedTime": "2026-12-23T07:23:09.542931Z",
		"State": "indexed",
		"Frozen": false,
		"StateFractions": {"indexed": 0.5, "unknown": 0.5}
	}`, body)
}

func TestAdStatusWithFrozenIndexer(t *testing.T) {
	ads := []string{testAdCid, testAdCid2}
	const frozen = `"Indexed":false,"State":"indexed","Frozen":true`
	url := startAdStatusServer(t,
		adStatusHandler(t, ads, `{"Ad":"`+testAdCid+`",`+frozen+`},{"Ad":"`+testAdCid2+`",`+frozen+`}`),
		adStatusHandler(t, ads, `{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false},{"Ad":"`+testAdCid2+`","Indexed":false,"State":"unknown","Frozen":false}`),
	)

	code, _, body := doRequest(t, http.MethodPost, url+"/sync/status/ad", `{"Ads":["`+strings.Join(ads, `","`)+`"]}`, nil)
	require.Equal(t, http.StatusOK, code)
	require.JSONEq(t, `{"Statuses":[
		{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false,"StateFractions":{"indexed":0.5,"frozen":0.5}},
		{"Ad":"`+testAdCid2+`","Indexed":false,"State":"unknown","Frozen":false,"StateFractions":{"unknown":0.5,"frozen":0.5}}
	]}`, body)
}

func TestAdStatusBatch(t *testing.T) {
	ads := []string{testAdCid, "not-a-cid", testAdCid2}
	const invalid = `{"Ad":"not-a-cid","Indexed":false,"Frozen":false,"Error":"cannot decode advertisement cid"}`
	url := startAdStatusServer(t,
		adStatusHandler(t, ads, `{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false},`+invalid+`,{"Ad":"`+testAdCid2+`","Indexed":false,"State":"pending","Frozen":false}`),
		adStatusHandler(t, ads, `{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false},`+invalid+`,{"Ad":"`+testAdCid2+`","Indexed":false,"State":"skipped","SkipReason":"decodeErr","Frozen":false}`),
	)

	code, _, body := doRequest(t, http.MethodPost, url+"/sync/status/ad", `{"Ads":["`+strings.Join(ads, `","`)+`"]}`, nil)
	require.Equal(t, http.StatusOK, code)
	require.JSONEq(t, `{"Statuses":[
		{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false,"StateFractions":{"indexed":1}},
		`+invalid+`,
		{"Ad":"`+testAdCid2+`","Indexed":false,"State":"pending","Frozen":false,"StateFractions":{"pending":0.5,"skipped":0.5}}
	]}`, body)
}

func TestAdStatusFullBatch(t *testing.T) {
	ads := make([]string, maxAdStatusBatch)
	statuses := make([]string, maxAdStatusBatch)
	for i := range ads {
		ads[i] = testAdCid
		statuses[i] = `{"Ad":"` + testAdCid + `","Indexed":true,"State":"indexed","Frozen":false}`
	}
	url := startAdStatusServer(t, adStatusHandler(t, ads, strings.Join(statuses, ",")))

	code, _, body := doRequest(t, http.MethodPost, url+"/sync/status/ad", `{"Ads":["`+strings.Join(ads, `","`)+`"]}`, nil)
	require.Equal(t, http.StatusOK, code)
	var resp adStatusResponse
	require.NoError(t, json.Unmarshal([]byte(body), &resp))
	require.Len(t, resp.Statuses, maxAdStatusBatch)
}

func TestAdStatusBackendWithoutAnswer(t *testing.T) {
	config.Server.ResultMaxWait = 100 * time.Millisecond
	t.Cleanup(func() { config.Server.ResultMaxWait = defaultServerResultMaxWait })

	good := `{"Ad":"` + testAdCid + `","Indexed":true,"State":"indexed","Frozen":false}`
	bad := map[string]http.HandlerFunc{
		"error":     failingBackend,
		"not found": http.NotFound,
		"malformed": func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"Statuses":`) },
		"wrong count": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"Statuses":[`+good+`,`+good+`]}`)
		},
		"does not answer": func(_ http.ResponseWriter, r *http.Request) { _, _ = io.Copy(io.Discard, r.Body); <-r.Context().Done() },
	}
	for name, h := range bad {
		t.Run(name, func(t *testing.T) {
			metrics.AdStatusBackendStates.Reset()
			url := startAdStatusServer(t, h, adStatusHandler(t, []string{testAdCid}, good))
			code, _, body := doRequest(t, http.MethodGet, url+"/sync/status/ad/"+testAdCid, "", nil)
			require.Equal(t, http.StatusOK, code)
			require.JSONEq(t, `{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false,"StateFractions":{"indexed":0.5,"unknown":0.5}}`, body)
			require.Equal(t, map[string]float64{"indexed": 1, "unavailable": 1}, readAdStatusStates(t))

			url = startAdStatusServer(t, h)
			code, _, _ = doRequest(t, http.MethodGet, url+"/sync/status/ad/"+testAdCid, "", nil)
			require.Equal(t, http.StatusServiceUnavailable, code)
		})
	}
}

func TestAdStatusBatchWithUnavailableBackend(t *testing.T) {
	metrics.AdStatusBackendStates.Reset()
	ads := []string{testAdCid, testAdCid2}
	url := startAdStatusServer(t, failingBackend, adStatusHandler(t, ads,
		`{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false},{"Ad":"`+testAdCid2+`","Indexed":false,"State":"pending","Frozen":false}`))

	code, _, body := doRequest(t, http.MethodPost, url+"/sync/status/ad", `{"Ads":["`+strings.Join(ads, `","`)+`"]}`, nil)
	require.Equal(t, http.StatusOK, code)
	require.JSONEq(t, `{"Statuses":[
		{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false,"StateFractions":{"indexed":0.5,"unknown":0.5}},
		{"Ad":"`+testAdCid2+`","Indexed":false,"State":"pending","Frozen":false,"StateFractions":{"pending":0.5,"unknown":0.5}}
	]}`, body)
	// Each advertisement counts for the backend that did not answer
	require.Equal(t, map[string]float64{"indexed": 1, "pending": 1, "unavailable": 2}, readAdStatusStates(t))
}

func TestAdStatusClientDisconnect(t *testing.T) {
	metrics.AdStatusBackendStates.Reset()
	ctx, disconnect := context.WithCancel(t.Context())
	defer disconnect()
	s, _ := startServerFromFlags(t, nil, func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		disconnect()
		<-r.Context().Done()
	})

	// Called directly, so that the handler has returned when the metric is read
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/sync/status/ad/"+testAdCid, nil)
	resp := httptest.NewRecorder()
	s.withAdStatusBackends(s.getAdStatus)(resp, req)

	require.Empty(t, resp.Body.String())
	require.Empty(t, readAdStatusStates(t))
}

func TestAdStatusAfterReload(t *testing.T) {
	cfg := filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.WriteFile(cfg, []byte(`["http://find.invalid"]`), 0o600))
	s, cctx := startServerFromFlags(t, []string{"--config=" + cfg},
		adStatusHandler(t, []string{testAdCid}, `{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false}`))

	requireIndexed := func() {
		code, _, body := doRequest(t, http.MethodGet, serverURL(s)+"/sync/status/ad/"+testAdCid, "", nil)
		require.Equal(t, http.StatusOK, code)
		require.JSONEq(t, `{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false,"StateFractions":{"indexed":1}}`, body)
	}
	// Also waits for the server to start: runApp reloads only after that
	requireIndexed()
	require.NoError(t, s.Reload(cctx))
	requireIndexed()
}

// readAdStatusStates returns how many times each state was counted, over all
// backends.
func readAdStatusStates(t *testing.T) map[string]float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 16)
	metrics.AdStatusBackendStates.Collect(ch)
	close(ch)

	states := make(map[string]float64)
	for metric := range ch {
		pb := &dto.Metric{}
		require.NoError(t, metric.Write(pb))
		for _, label := range pb.Label {
			if label.GetName() == metrics.LabelState {
				states[label.GetValue()] += pb.Counter.GetValue()
			}
		}
	}
	return states
}

func TestAdStatusRejectedRequests(t *testing.T) {
	url := startAdStatusServer(t, unusedBackend(t)) + "/sync/status/ad"
	tooMany := `{"Ads":["` + strings.Repeat(`x","`, maxAdStatusBatch) + `x"]}`

	tests := []struct {
		name, method, url, body, accept string
		code                            int
	}{
		{"CID too long", http.MethodGet, url + "/" + strings.Repeat("b", maxAdStatusBodySize), "", "", http.StatusBadRequest},
		{"GET without a CID", http.MethodGet, url, "", "", http.StatusMethodNotAllowed},
		{"POST with a CID", http.MethodPost, url + "/" + testAdCid, "", "", http.StatusMethodNotAllowed},
		{"GET of another media type", http.MethodGet, url + "/" + testAdCid, "", "text/html", http.StatusNotAcceptable},
		{"POST for another media type", http.MethodPost, url, `{"Ads":["x"]}`, "text/html", http.StatusNotAcceptable},
		{"bad Accept", http.MethodGet, url + "/" + testAdCid, "", "/", http.StatusNotAcceptable},
		{"malformed body", http.MethodPost, url, `{"Ads":`, "", http.StatusBadRequest},
		{"no advertisements", http.MethodPost, url, `{}`, "", http.StatusBadRequest},
		{"too many advertisements", http.MethodPost, url, tooMany, "", http.StatusBadRequest},
		{"body too large", http.MethodPost, url, strings.Repeat(" ", maxAdStatusBodySize+1), "", http.StatusBadRequest},
		{"OPTIONS", http.MethodOptions, url, "", "", http.StatusAccepted},
		{"OPTIONS with a CID", http.MethodOptions, url + "/" + testAdCid, "", "", http.StatusAccepted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var header http.Header
			if tt.accept != "" {
				header = http.Header{"Accept": {tt.accept}}
			}
			code, _, _ := doRequest(t, tt.method, tt.url, tt.body, header)
			require.Equal(t, tt.code, code)
		})
	}
}

func TestAdStatusInvalidAdvertisementCid(t *testing.T) {
	const rawCid = "bafkreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy"
	url := startAdStatusServer(t, adStatusHandler(t, []string{rawCid}, `{"Ad":"`+rawCid+`","Indexed":false,"Frozen":false,"Error":"this endpoint expects an advertisement CID"}`))

	code, _, body := doRequest(t, http.MethodGet, url+"/sync/status/ad/"+rawCid, "", nil)
	require.Equal(t, http.StatusBadRequest, code)
	require.Equal(t, "this endpoint expects an advertisement CID", body)
}

func TestAdStatusCidRejectedByOneBackend(t *testing.T) {
	metrics.AdStatusBackendStates.Reset()
	// Not a CID that indexstar can decode
	const newCid = "future-cid"
	ads := []string{newCid}
	url := startAdStatusServer(t,
		adStatusHandler(t, ads, `{"Ad":"future-cid","Indexed":false,"Frozen":false,"Error":"cannot decode advertisement cid"}`),
		adStatusHandler(t, ads, `{"Ad":"future-cid","Indexed":true,"State":"indexed","Frozen":false}`),
	)
	const want = `{"Ad":"future-cid","Indexed":true,"State":"indexed","Frozen":false,"StateFractions":{"indexed":0.5,"unknown":0.5}}`

	code, _, body := doRequest(t, http.MethodGet, url+"/sync/status/ad/"+newCid, "", nil)
	require.Equal(t, http.StatusOK, code)
	require.JSONEq(t, want, body)

	code, _, body = doRequest(t, http.MethodPost, url+"/sync/status/ad", `{"Ads":["future-cid"]}`, nil)
	require.Equal(t, http.StatusOK, code)
	require.JSONEq(t, `{"Statuses":[`+want+`]}`, body)

	require.Equal(t, map[string]float64{"error": 2, "indexed": 2}, readAdStatusStates(t))
}

func TestAdStatusWithoutBackends(t *testing.T) {
	url := startAdStatusServer(t) + "/sync/status/ad"
	// Not found whatever the request, valid or not
	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodOptions} {
		for _, path := range []string{"", "/" + testAdCid} {
			code, _, _ := doRequest(t, method, url+path, "", http.Header{"Accept": {"text/html"}})
			require.Equal(t, http.StatusNotFound, code, "%s %s", method, path)
		}
	}
}

func TestAdStatusBackendsChangedByReload(t *testing.T) {
	cfg := filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.WriteFile(cfg, []byte(`["http://find.invalid"]`), 0o600))
	s, cctx := startServerFromFlags(t, []string{"--config=" + cfg})
	url := serverURL(s) + "/sync/status/ad/" + testAdCid

	code, _, _ := doRequest(t, http.MethodGet, url, "", nil)
	require.Equal(t, http.StatusNotFound, code)

	backend := httptest.NewServer(adStatusHandler(t, []string{testAdCid}, `{"Ad":"`+testAdCid+`","Indexed":true,"State":"indexed","Frozen":false}`))
	t.Cleanup(backend.Close)
	require.NoError(t, cctx.Set(adStatusBackendsArg, backend.URL))
	require.NoError(t, s.Reload(cctx))

	code, _, _ = doRequest(t, http.MethodGet, url, "", nil)
	require.Equal(t, http.StatusOK, code)
}

func TestFindSkipsAdStatusBackends(t *testing.T) {
	url := startAdStatusServer(t, unusedBackend(t))
	for _, accept := range []string{mediaTypeJson, mediaTypeNDJson} {
		for _, path := range []string{"/cid/", "/encrypted/cid/"} {
			// The status does not matter, only that the backend is not asked
			doRequest(t, http.MethodGet, url+path+testAdCid, "", http.Header{"Accept": {accept}})
		}
	}
}
