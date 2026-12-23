package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"time"

	"github.com/ipni/indexstar/metrics"
	"github.com/mercari/go-circuitbreaker"
)

const (
	adStatusPath = "/sync/status/ad"

	// maxAdStatusBatch and maxAdStatusBodySize are the limits storetheindex
	// has on a batch request.
	maxAdStatusBatch    = 128
	maxAdStatusBodySize = 128*maxAdStatusBatch + 64

	// maxAdStatusResponseSize bounds a backend's response. A full batch of
	// skipped advertisements with the longest reasons is under 100 KiB.
	maxAdStatusResponseSize = 1 << 20
)

// Advertisement states, as in the State field of an adStatus. adStateFrozen is
// the name in StateFractions and metrics for the State "indexed" with Frozen
// set: the advertisement was processed without indexing its content. Frozen can
// be set with other states too, which then keep their own name.
const (
	adStateIndexed   = "indexed"
	adStateResyncing = "resyncing"
	adStatePending   = "pending"
	adStateFrozen    = "frozen"
	adStateSkipped   = "skipped"
	adStateUnknown   = "unknown"

	// adStateError and adStateUnavailable are used in metrics only, for a
	// backend that rejected the CID and one that gave no answer. Responses
	// count both as adStateUnknown.
	adStateError       = "error"
	adStateUnavailable = "unavailable"
)

// adStateRank orders the states from the worst to the best. Skipped is low
// because an indexer can skip an advertisement for a reason of its own, such
// as failing to fetch the content, while another still indexes it.
//
// Frozen is the lowest. An indexer freezes to stop its disk filling up, and
// then processes advertisements without indexing their content, often before
// the others get to them. What the others report is what matters then.
var adStateRank = map[string]int{
	adStateFrozen:    0,
	adStateUnknown:   1,
	adStateSkipped:   2,
	adStatePending:   3,
	adStateResyncing: 4,
	adStateIndexed:   5,
}

type (
	adStatusRequest struct {
		Ads []string `json:"Ads"`
	}

	adStatusResponse struct {
		Statuses []adStatus `json:"Statuses"`
	}

	// adStatus is the status of one advertisement: storetheindex's response
	// with StateFractions added.
	adStatus struct {
		Ad          string     `json:"Ad"`
		Indexed     bool       `json:"Indexed"`
		IndexedTime *time.Time `json:"IndexedTime,omitempty"`
		State       string     `json:"State,omitempty"`
		SkipReason  string     `json:"SkipReason,omitempty"`
		SkippedTime *time.Time `json:"SkippedTime,omitempty"`
		Frozen      bool       `json:"Frozen"`
		// StateFractions is the fraction of the indexers that report each
		// state. States that no indexer reports are left out.
		StateFractions map[string]float64 `json:"StateFractions,omitempty"`
		Error          string             `json:"Error,omitempty"`
	}
)

// state returns the state that the status is ranked and counted by.
func (a *adStatus) state() string {
	switch {
	case a.Indexed:
		return adStateIndexed
	case a.State == adStateIndexed && a.Frozen:
		return adStateFrozen
	case a.State == adStateResyncing, a.State == adStatePending, a.State == adStateSkipped:
		return a.State
	default:
		return adStateUnknown
	}
}

// betterThan reports whether a is a better status than b. Of two indexed
// statuses the one indexed earlier is better, as that is when the content
// became available.
func (a *adStatus) betterThan(b *adStatus) bool {
	as, bs := a.state(), b.state()
	if as != bs {
		return adStateRank[as] > adStateRank[bs]
	}
	if as != adStateIndexed || a.IndexedTime == nil {
		return false
	}
	return b.IndexedTime == nil || a.IndexedTime.Before(*b.IndexedTime)
}

// mergeAdStatuses combines the statuses that the backends gave for one
// advertisement into the best one, with the fraction of the backends in each
// state. A nil status is a backend that gave no answer; at least one must not
// be nil.
//
// A backend can reject a CID that another one accepts, for example when it runs
// an older version. The result is an error only when every answer is one.
func mergeAdStatuses(statuses []*adStatus) adStatus {
	var best, rejected *adStatus
	counts := make(map[string]int)
	for _, st := range statuses {
		if st == nil {
			counts[adStateUnknown]++
			continue
		}
		if st.Error != "" {
			counts[adStateUnknown]++
			if rejected == nil {
				rejected = st
			}
			continue
		}
		counts[st.state()]++
		if best == nil || st.betterThan(best) {
			best = st
		}
	}

	if best == nil {
		return adStatus{Ad: rejected.Ad, Error: rejected.Error}
	}

	if best.state() == adStateFrozen && counts[adStateUnknown] > 0 {
		// The backends without an answer may not be frozen
		best = &adStatus{Ad: best.Ad, State: adStateUnknown}
	}

	merged := *best
	merged.StateFractions = make(map[string]float64, len(counts))
	for state, count := range counts {
		merged.StateFractions[state] = float64(count) / float64(len(statuses))
	}
	return merged
}

// withAdStatusBackends calls next with the backends to ask for advertisement
// status. When there are none, every request gets the 404 of an unknown path.
// The backends are looked up for each request, because a reload replaces them.
func (s *server) withAdStatusBackends(next func(http.ResponseWriter, *http.Request, []Backend)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var backends []Backend
		for _, b := range s.backends {
			if _, ok := b.(adStatusBackend); ok {
				backends = append(backends, b)
			}
		}
		if len(backends) == 0 {
			http.Error(w, http.StatusText(http.StatusNotFound), http.StatusNotFound)
			return
		}
		next(w, r, backends)
	}
}

// getAdStatus serves GET /sync/status/ad/<cid>.
func (s *server) getAdStatus(w http.ResponseWriter, r *http.Request, backends []Backend) {
	switch r.Method {
	case http.MethodOptions:
		handleIPNIOptions(w, false)
		return
	case http.MethodGet:
	default:
		w.Header().Set("Allow", http.MethodGet)
		w.Header().Add("Allow", http.MethodOptions)
		http.Error(w, "", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Access-Control-Allow-Origin", "*")
	if !acceptsJSON(w, r) {
		return
	}

	// The backends validate the CID, so that indexstar accepts whatever any of
	// them does.
	body, err := json.Marshal(adStatusRequest{Ads: []string{path.Base(r.URL.Path)}})
	if err != nil {
		log.Errorw("cannot marshal advertisement status request", "err", err)
		http.Error(w, "", http.StatusInternalServerError)
		return
	}
	if len(body) > maxAdStatusBodySize {
		http.Error(w, "advertisement cid is too long", http.StatusBadRequest)
		return
	}

	statuses := s.adStatuses(w, r, backends, body, 1)
	if statuses == nil {
		return
	}
	if statuses[0].Error != "" {
		http.Error(w, statuses[0].Error, http.StatusBadRequest)
		return
	}
	writeAdStatusResponse(w, statuses[0])
}

// batchAdStatus serves POST /sync/status/ad.
func (s *server) batchAdStatus(w http.ResponseWriter, r *http.Request, backends []Backend) {
	switch r.Method {
	case http.MethodOptions:
		handleIPNIOptions(w, true)
		return
	case http.MethodPost:
	default:
		w.Header().Set("Allow", http.MethodPost)
		w.Header().Add("Allow", http.MethodOptions)
		http.Error(w, "method not allowed; use POST for batch or GET /sync/status/ad/<cid> for single advertisement", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Access-Control-Allow-Origin", "*")
	if !acceptsJSON(w, r) {
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxAdStatusBodySize))
	if err != nil {
		if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
			http.Error(w, fmt.Sprintf("request body exceeds %d byte limit", tooLarge.Limit), http.StatusBadRequest)
			return
		}
		http.Error(w, "cannot read request body", http.StatusBadRequest)
		return
	}
	var req adStatusRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "malformed request body", http.StatusBadRequest)
		return
	}
	if len(req.Ads) == 0 {
		http.Error(w, "no advertisement CIDs provided", http.StatusBadRequest)
		return
	}
	if len(req.Ads) > maxAdStatusBatch {
		http.Error(w, fmt.Sprintf("batch size %d exceeds limit of %d", len(req.Ads), maxAdStatusBatch), http.StatusBadRequest)
		return
	}

	statuses := s.adStatuses(w, r, backends, body, len(req.Ads))
	if statuses == nil {
		return
	}
	writeAdStatusResponse(w, adStatusResponse{Statuses: statuses})
}

// adStatuses asks every one of the backends for the statuses of the count
// advertisements in body, a batch request, and returns the merged status of
// each. When there is none to return, it writes the error response and
// returns nil.
func (s *server) adStatuses(w http.ResponseWriter, r *http.Request, backends []Backend, body []byte, count int) []adStatus {
	type answer struct {
		backend  Backend
		statuses []adStatus
	}
	sg := &scatterGather[Backend, answer]{
		backends: backends,
		maxWait:  config.Server.ResultMaxWait,
	}
	ctx := r.Context()
	err := sg.scatter(ctx, func(cctx context.Context, b Backend) (*answer, error) {
		statuses, err := s.fetchAdStatuses(cctx, b, body, count)
		if err != nil {
			return nil, err
		}
		return &answer{backend: b, statuses: statuses}, nil
	})
	if err != nil {
		log.Errorw("Failed to scatter ad status request", "err", err)
		http.Error(w, "", http.StatusInternalServerError)
		return nil
	}

	answers := make(map[Backend][]adStatus, len(backends))
	for a := range sg.gather(ctx) {
		answers[a.backend] = a.statuses
	}
	if ctx.Err() != nil {
		// The client is gone, and backends that were still being asked are
		// not unavailable.
		return nil
	}

	for _, b := range backends {
		statuses, ok := answers[b]
		if !ok {
			metrics.AdStatusBackendStates.WithLabelValues(b.URL().Host, adStateUnavailable).Add(float64(count))
			continue
		}
		for i := range statuses {
			state := statuses[i].state()
			if statuses[i].Error != "" {
				state = adStateError
			}
			metrics.AdStatusBackendStates.WithLabelValues(b.URL().Host, state).Inc()
		}
	}

	if len(answers) == 0 {
		http.Error(w, "advertisement status is temporarily unavailable", http.StatusServiceUnavailable)
		return nil
	}

	merged := make([]adStatus, count)
	perBackend := make([]*adStatus, len(backends))
	for i := range merged {
		// In the configured order, so that ties do not depend on which
		// backend answered first.
		for j, b := range backends {
			perBackend[j] = nil
			if statuses, ok := answers[b]; ok {
				perBackend[j] = &statuses[i]
			}
		}
		merged[i] = mergeAdStatuses(perBackend)
	}
	return merged
}

// fetchAdStatuses sends body, a batch request for count advertisements, to
// one backend and returns its statuses, in request order.
func (s *server) fetchAdStatuses(ctx context.Context, b Backend, body []byte, count int) (_ []adStatus, err error) {
	log := log.With("backend", b.URL().Host)

	errKind := metrics.ErrKindNone
	start := time.Now()
	defer func() {
		switch {
		case errors.Is(err, context.Canceled):
			errKind = metrics.ErrKindRequestCanceled
		case errors.Is(err, context.DeadlineExceeded):
			errKind = metrics.ErrKindRequestDeadline
		}
		metrics.ReportAdStatusBackendLatency(b.URL().Host, errKind, time.Since(start))
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.URL().JoinPath(adStatusPath).String(), bytes.NewReader(body))
	if err != nil {
		errKind = metrics.ErrKindRequestFailed
		return nil, err
	}
	req.Header.Set("Content-Type", mediaTypeJson)
	req.Header.Set("Accept", mediaTypeJson)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		errKind = metrics.ErrKindRequestFailed
		return nil, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxAdStatusResponseSize))
	if err != nil {
		errKind = metrics.ErrKindReadFailed
		return nil, err
	}

	if resp.StatusCode != http.StatusOK {
		errKind = metrics.ErrKindHttpStatus(resp.StatusCode)
		log.Warnw("Ad status request was not successful", "status", resp.StatusCode, "body", string(data[:min(len(data), 1000)]))
		err = fmt.Errorf("status %d response from backend %s", resp.StatusCode, b.URL().Host)
		if resp.StatusCode < http.StatusInternalServerError {
			err = circuitbreaker.MarkAsSuccess(err)
		}
		return nil, err
	}

	var decoded adStatusResponse
	if err = json.Unmarshal(data, &decoded); err != nil {
		errKind = metrics.ErrKindUnmarshalFailed
		return nil, circuitbreaker.MarkAsSuccess(err)
	}
	if len(decoded.Statuses) != count {
		errKind = metrics.ErrKindUnmarshalFailed
		return nil, circuitbreaker.MarkAsSuccess(fmt.Errorf("got %d statuses for %d advertisements", len(decoded.Statuses), count))
	}
	return decoded.Statuses, nil
}

// acceptsJSON reports whether the client accepts a JSON response, and writes
// the error response if not.
func acceptsJSON(w http.ResponseWriter, r *http.Request) bool {
	acc, err := getAccepts(r)
	if err != nil {
		http.Error(w, "invalid Accept header", http.StatusNotAcceptable)
		return false
	}
	if acc.acceptHeaderFound && !acc.json && !acc.any {
		http.Error(w, "accept: application/json, */*", http.StatusNotAcceptable)
		return false
	}
	return true
}

func writeAdStatusResponse(w http.ResponseWriter, resp any) {
	data, err := json.Marshal(resp)
	if err != nil {
		log.Errorw("cannot marshal advertisement status", "err", err)
		http.Error(w, "", http.StatusInternalServerError)
		return
	}
	writeJsonResponse(w, http.StatusOK, data)
}
