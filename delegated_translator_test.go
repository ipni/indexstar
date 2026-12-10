package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDelegatedWriteFound(t *testing.T) {
	dt := &delegatedTranslator{}

	t.Run("serialized", func(t *testing.T) {
		rec := httptest.NewRecorder()
		dt.writeFound(rec, &drResp{Providers: []drProvider{{Schema: peerSchema}}})

		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))
		require.JSONEq(t, `{"Providers":[{"Schema":"peer","ID":""}]}`, rec.Body.String())
	})

	t.Run("fails to serialize", func(t *testing.T) {
		rec := httptest.NewRecorder()
		// json.Marshal cannot encode a channel.
		dt.writeFound(rec, make(chan int))

		require.Equal(t, http.StatusInternalServerError, rec.Code)
		// The recorder's header map is live: it would show the JSON
		// Content-Type if the handler went on to write a response after
		// the 500.
		require.Equal(t, "text/plain; charset=utf-8", rec.Header().Get("Content-Type"))
	})
}
