package main

import (
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/ipni/go-libipni/find/model"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multicodec"
	"github.com/stretchr/testify/require"
)

var (
	mdBitswap = []byte{0x80, 0x12}
	mdGateway = []byte{0xa0, 0x12, 0x00}
	mdPiece   = []byte{0xb0, 0x12, 0x00}
	mdACL     = []byte{0xa2, 0x12, 0x00}
	// Graphsync metadata from TestStreamingFind: code followed by DAG-CBOR,
	// with no length prefix.
	mdGraphsync = mustBase64("kBKjaFBpZWNlQ0lE2CpYKAABgeIDkiAgRptffrqqNDd7gUDc3O0yFrSFUNuVqr/JLbTAvzSUCBRsVmVyaWZpZWREZWFs9W1GYXN0UmV0cmlldmFs9Q==")
	// 0x0923 and 0x0940 are not registered transports. Their entries are
	// length-prefixed, so they decode as metadata.Unknown.
	mdUnregisteredEmpty = []byte{0xa3, 0x12, 0x00}
	mdUnregistered      = []byte{0xc0, 0x12, 0x02, 0xde, 0xad}
	// An unregistered transport with a payload length of 2^62. go-libipni
	// before ipni/go-libipni#344 panicked in makeslice on it.
	mdHugeLength = []byte{0xa3, 0x12, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40}
)

const (
	nameBitswap             = "transport-bitswap"
	nameGraphsync           = "transport-graphsync-filecoinv1"
	nameGateway             = "transport-ipfs-gateway-http"
	namePiece               = "transport-filecoin-piece-http"
	nameACL                 = "transport-filecoin-piece-acl"
	nameUnregisteredEmpty   = "Code(2339)"
	nameUnregisteredPayload = "Code(2368)"
)

func mustBase64(s string) []byte {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

func concat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func TestDrProvFromResultProtocols(t *testing.T) {
	tests := []struct {
		name          string
		metadata      []byte
		wantProtocols []string
		wantMetadata  map[string][]byte
	}{
		{
			// go-libipni before ipni/go-libipni#344 dropped the third protocol.
			name:          "three protocols",
			metadata:      concat(mdGateway, mdUnregisteredEmpty, mdPiece),
			wantProtocols: []string{nameGateway, nameUnregisteredEmpty, namePiece},
			wantMetadata: map[string][]byte{
				nameGateway:           mdGateway,
				nameUnregisteredEmpty: mdUnregisteredEmpty,
				namePiece:             mdPiece,
			},
		},
		{
			name:          "four protocols",
			metadata:      concat(mdBitswap, mdGateway, mdUnregisteredEmpty, mdPiece),
			wantProtocols: []string{nameBitswap, nameGateway, nameUnregisteredEmpty, namePiece},
			wantMetadata: map[string][]byte{
				nameBitswap:           mdBitswap,
				nameGateway:           mdGateway,
				nameUnregisteredEmpty: mdUnregisteredEmpty,
				namePiece:             mdPiece,
			},
		},
		{
			name:          "bitswap and graphsync",
			metadata:      concat(mdBitswap, mdGraphsync),
			wantProtocols: []string{nameBitswap, nameGraphsync},
			wantMetadata:  map[string][]byte{nameBitswap: mdBitswap, nameGraphsync: mdGraphsync},
		},
		{
			// Graphsync has no length prefix. go-libipni before
			// ipni/go-libipni#344 read past its CBOR object and failed.
			name:          "protocol after graphsync",
			metadata:      concat(mdBitswap, mdGraphsync, mdPiece),
			wantProtocols: []string{nameBitswap, nameGraphsync, namePiece},
			wantMetadata:  map[string][]byte{nameBitswap: mdBitswap, nameGraphsync: mdGraphsync, namePiece: mdPiece},
		},
		{
			name:          "unregistered code keeps the numeric name",
			metadata:      concat(mdGateway, mdUnregistered),
			wantProtocols: []string{nameGateway, nameUnregisteredPayload},
			wantMetadata:  map[string][]byte{nameGateway: mdGateway, nameUnregisteredPayload: mdUnregistered},
		},
		{
			name:          "same protocol twice is listed once with the first payload",
			metadata:      concat(mdUnregistered, []byte{0xc0, 0x12, 0x01, 0x07}),
			wantProtocols: []string{nameUnregisteredPayload},
			wantMetadata:  map[string][]byte{nameUnregisteredPayload: mdUnregistered},
		},
		{
			name:          "truncated entry after a valid one keeps the valid one",
			metadata:      concat(mdGateway, []byte{0xa3, 0x12, 0x05, 0x01}),
			wantProtocols: []string{nameGateway},
			wantMetadata:  map[string][]byte{nameGateway: mdGateway},
		},
		{
			name:          "invalid entry after a valid one keeps the valid one",
			metadata:      concat(mdBitswap, []byte{0xa0, 0x12, 0x01}),
			wantProtocols: []string{nameBitswap},
			wantMetadata:  map[string][]byte{nameBitswap: mdBitswap},
		},
		{
			name:          "huge payload length after a valid one keeps the valid one",
			metadata:      concat(mdGateway, mdHugeLength),
			wantProtocols: []string{nameGateway},
			wantMetadata:  map[string][]byte{nameGateway: mdGateway},
		},
		{
			// Length 2 GiB: go-libipni before ipni/go-libipni#344 allocated
			// 2 GiB.
			name:     "large payload length gives no protocols",
			metadata: []byte{0xa3, 0x12, 0x80, 0x80, 0x80, 0x80, 0x08},
		},
		{
			name:     "payload length one past the end gives no protocols",
			metadata: []byte{0xa3, 0x12, 0x02, 0x01},
		},
		{
			name:     "truncated payload length gives no protocols",
			metadata: []byte{0xa3, 0x12, 0x80},
		},
		{
			name:     "invalid first entry gives no protocols",
			metadata: []byte{0xa0, 0x12, 0x01},
		},
		{
			name:     "bad varint gives no protocols",
			metadata: []byte{0xff},
		},
		{
			name: "empty metadata gives no protocols",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pid, err := peer.Decode(testProviderID)
			require.NoError(t, err)
			got := drProvFromResult(model.ProviderResult{
				Metadata: tt.metadata,
				Provider: &peer.AddrInfo{ID: pid},
			})
			require.Equal(t, peerSchema, got.Schema)
			require.Equal(t, pid, got.ID)
			require.Equal(t, tt.wantProtocols, got.Protocols)
			require.Equal(t, tt.wantMetadata, got.Metadata)
		})
	}
}

func TestResultStatsCountsDecodeFailures(t *testing.T) {
	pid, err := peer.Decode(testProviderID)
	require.NoError(t, err)
	var rs resultStats
	for _, md := range [][]byte{
		mdBitswap,
		concat(mdBitswap, mdPiece),
		concat(mdBitswap, []byte{0xa0, 0x12, 0x01}),
		mdHugeLength,
		// Empty metadata has no protocols and counts nothing.
		{},
		nil,
	} {
		rs.observeProviderResult(&model.ProviderResult{Metadata: md, Provider: &peer.AddrInfo{ID: pid}})
	}
	require.Equal(t, int64(3), rs.bitswapTransportCount)
	// The piece protocol is not in the switch, so it counts as unknown.
	require.Equal(t, int64(1), rs.unknwonTransportCount)
	// The two entries that failed to decode.
	require.Equal(t, int64(2), rs.invalidMetadataCount)
}

// routingV1Lines requests /routing/v1/providers/{cid} as NDJSON and returns
// the response lines.
func (s *serverTestSuite) routingV1Lines(cidStr, query string) []string {
	t := s.T()
	req, err := http.NewRequest(http.MethodGet,
		fmt.Sprintf("http://%s/routing/v1/providers/%s%s", s.srvListener.Addr(), cidStr, query), nil)
	require.NoError(t, err)
	req.Header.Set("Accept", "application/x-ndjson")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return strings.Split(strings.TrimSpace(string(data)), "\n")
}

type backendRecord struct {
	ctx, provider string
	md            []byte
}

// serveRecords makes the test backend answer /cid/{cidStr} with records as
// NDJSON.
func (s *serverTestSuite) serveRecords(cidStr string, records []backendRecord) {
	t := s.T()
	s.backendHandler = func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, `/cid/`+cidStr, r.URL.Path)
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		for _, rec := range records {
			writeOneLineJSON(t, w, `{"ContextID":%q,"Metadata":%q,"Provider":{"ID":%q,"Addrs":["/ip4/1.2.3.4/tcp/4001"]}}`,
				base64.StdEncoding.EncodeToString([]byte(rec.ctx)),
				base64.StdEncoding.EncodeToString(rec.md),
				rec.provider)
		}
	}
}

func (s *serverTestSuite) TestRoutingV1MaliciousMetadata() {
	t := s.T()

	const cidStr = "bafybeigdyrzt5m6h6g5y2l3n4j5s7q4z6w7x8y9z0a1b2c3d4e5f6g7h8i9j0"
	const bitswapProvider = "12D3KooWJ1uSDiYEwk3Z8NAh9BrDQb9nYCChoXc8dsSZBXuH3CUB"
	const httpProvider = "12D3KooWLYDhmYYUnPzqu5nhj7kEuuDKWTdwHdPKUSF41TLXoqsi"
	const maliciousProvider = "12D3KooWHVXoJnv2ifmr9K6LWwJPXxkfvzZRHzjiTZMvybeTnwPy"

	// With go-libipni before ipni/go-libipni#344, decoding the malicious
	// record panicked in the streaming find goroutine and took indexstar
	// down, with the genuine records.
	s.serveRecords(cidStr, []backendRecord{
		{"ctx1", bitswapProvider, mdBitswap},
		{"ctx2", maliciousProvider, mdHugeLength},
		{"ctx3", httpProvider, concat(mdGateway, mdPiece)},
	})

	lines := s.routingV1Lines(cidStr, "")
	require.Len(t, lines, 3)
	require.JSONEq(t, `{
		"ID": "`+bitswapProvider+`",
		"Addrs": ["/ip4/1.2.3.4/tcp/4001"],
		"Protocols": ["transport-bitswap"],
		"Schema": "peer",
		"transport-bitswap": "gBI="
	}`, lines[0])
	// The malicious record comes back without protocols.
	require.JSONEq(t, `{
		"ID": "`+maliciousProvider+`",
		"Addrs": ["/ip4/1.2.3.4/tcp/4001"],
		"Schema": "peer"
	}`, lines[1])
	require.JSONEq(t, `{
		"ID": "`+httpProvider+`",
		"Addrs": ["/ip4/1.2.3.4/tcp/4001"],
		"Protocols": ["transport-ipfs-gateway-http", "transport-filecoin-piece-http"],
		"Schema": "peer",
		"transport-ipfs-gateway-http": "oBIA",
		"transport-filecoin-piece-http": "sBIA"
	}`, lines[2])

	// A protocol filter drops it, as it has no protocols.
	lines = s.routingV1Lines(cidStr, "?filter-protocols=transport-bitswap,transport-ipfs-gateway-http")
	require.Len(t, lines, 2)
	require.Contains(t, lines[0], bitswapProvider)
	require.Contains(t, lines[1], httpProvider)
}

func TestProtocolName(t *testing.T) {
	require.Equal(t, multicodec.Code(0x0922), transportFilecoinPieceAcl)
	require.Equal(t, nameACL, protocolName(transportFilecoinPieceAcl))
	require.Equal(t, nameGateway, protocolName(multicodec.TransportIpfsGatewayHttp))
	require.Equal(t, nameBitswap, protocolName(multicodec.TransportBitswap))
	// Without the internal name, go-multicodec v0.10.0 has no name for 0x0922.
	// Once this fails, use the go-multicodec constant and name instead.
	require.Equal(t, "Code(2338)", transportFilecoinPieceAcl.String(),
		"go-multicodec now knows 0x0922: in metadata.go, replace "+
			"transportFilecoinPieceAcl with multicodec.TransportFilecoinPieceAcl, "+
			"drop transportFilecoinPieceAclName and protocolName (use "+
			"Code.String), then delete this assertion")
}

func TestDrProvFromResultACL(t *testing.T) {
	tests := []struct {
		name          string
		metadata      []byte
		wantProtocols []string
		wantMetadata  map[string][]byte
	}{
		{
			name:          "acl alone",
			metadata:      mdACL,
			wantProtocols: []string{nameACL},
			wantMetadata:  map[string][]byte{nameACL: mdACL},
		},
		{
			name:          "acl with a payload",
			metadata:      []byte{0xa2, 0x12, 0x03, 0x01, 0x02, 0x03},
			wantProtocols: []string{nameACL},
			wantMetadata:  map[string][]byte{nameACL: {0xa2, 0x12, 0x03, 0x01, 0x02, 0x03}},
		},
		{
			name:          "gateway, acl and piece",
			metadata:      concat(mdGateway, mdACL, mdPiece),
			wantProtocols: []string{nameGateway, nameACL, namePiece},
			wantMetadata:  map[string][]byte{nameGateway: mdGateway, nameACL: mdACL, namePiece: mdPiece},
		},
		{
			name:          "acl after graphsync",
			metadata:      concat(mdBitswap, mdGraphsync, mdACL),
			wantProtocols: []string{nameBitswap, nameGraphsync, nameACL},
			wantMetadata:  map[string][]byte{nameBitswap: mdBitswap, nameGraphsync: mdGraphsync, nameACL: mdACL},
		},
		{
			name:          "unregistered code after acl keeps the numeric name",
			metadata:      concat(mdACL, mdUnregistered),
			wantProtocols: []string{nameACL, nameUnregisteredPayload},
			wantMetadata:  map[string][]byte{nameACL: mdACL, nameUnregisteredPayload: mdUnregistered},
		},
		{
			name:          "acl entry with a huge payload length keeps the valid one",
			metadata:      concat(mdGateway, []byte{0xa2, 0x12, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40}),
			wantProtocols: []string{nameGateway},
			wantMetadata:  map[string][]byte{nameGateway: mdGateway},
		},
		{
			name:     "acl payload length one past the end gives no protocols",
			metadata: []byte{0xa2, 0x12, 0x02, 0x01},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pid, err := peer.Decode(testProviderID)
			require.NoError(t, err)
			got := drProvFromResult(model.ProviderResult{
				Metadata: tt.metadata,
				Provider: &peer.AddrInfo{ID: pid},
			})
			require.Equal(t, tt.wantProtocols, got.Protocols)
			require.Equal(t, tt.wantMetadata, got.Metadata)
		})
	}
}

func TestFilterProtocolsACL(t *testing.T) {
	pid, err := peer.Decode(testProviderID)
	require.NoError(t, err)
	aclOnly := drProvFromResult(model.ProviderResult{Metadata: mdACL, Provider: &peer.AddrInfo{ID: pid}})
	public := drProvFromResult(model.ProviderResult{Metadata: concat(mdGateway, mdPiece), Provider: &peer.AddrInfo{ID: pid}})
	mixed := drProvFromResult(model.ProviderResult{Metadata: concat(mdGateway, mdACL, mdPiece), Provider: &peer.AddrInfo{ID: pid}})

	tests := []struct {
		filter                   string
		wantACL, wantPub, wantMx bool
	}{
		{filter: "", wantACL: true, wantPub: true, wantMx: true},
		{filter: nameACL, wantACL: true, wantPub: false, wantMx: true},
		{filter: nameGateway, wantACL: false, wantPub: true, wantMx: true},
		{filter: nameGateway + "," + nameACL, wantACL: true, wantPub: true, wantMx: true},
	}
	for _, tt := range tests {
		t.Run("filter="+tt.filter, func(t *testing.T) {
			q := url.Values{}
			if tt.filter != "" {
				q.Set(filterProtocols, tt.filter)
			}
			req := &http.Request{URL: &url.URL{RawQuery: q.Encode()}}
			flt, err := getFilters(req)
			require.NoError(t, err)
			require.Equal(t, tt.wantACL, flt.apply(aclOnly), "acl only")
			require.Equal(t, tt.wantPub, flt.apply(public), "public")
			require.Equal(t, tt.wantMx, flt.apply(mixed), "public and acl")
		})
	}
}

func TestResultStatsCountsACL(t *testing.T) {
	pid, err := peer.Decode(testProviderID)
	require.NoError(t, err)
	var rs resultStats
	for _, md := range [][]byte{
		mdACL,
		concat(mdBitswap, mdACL, mdPiece),
	} {
		rs.observeProviderResult(&model.ProviderResult{Metadata: md, Provider: &peer.AddrInfo{ID: pid}})
	}
	require.Equal(t, int64(2), rs.aclTransportCount)
	require.Equal(t, int64(1), rs.bitswapTransportCount)
	// The piece protocol.
	require.Equal(t, int64(1), rs.unknwonTransportCount)
}

func TestResultStatsCountsRepeatedProtocolOnce(t *testing.T) {
	pid, err := peer.Decode(testProviderID)
	require.NoError(t, err)
	var rs resultStats
	for _, md := range [][]byte{
		concat(mdBitswap, mdBitswap),
		concat(mdACL, mdBitswap, mdACL),
		concat(mdPiece, mdPiece),
	} {
		rs.observeProviderResult(&model.ProviderResult{Metadata: md, Provider: &peer.AddrInfo{ID: pid}})
	}
	// Each record counts once per protocol, matching /routing/v1.
	require.Equal(t, int64(2), rs.bitswapTransportCount)
	require.Equal(t, int64(1), rs.aclTransportCount)
	require.Equal(t, int64(1), rs.unknwonTransportCount)
}

func (s *serverTestSuite) TestRoutingV1ACLProtocol() {
	t := s.T()

	const cidStr = "bafybeigdyrzt5m6h6g5y2l3n4j5s7q4z6w7x8y9z0a1b2c3d4e5f6g7h8i9j0"
	const aclProvider = "12D3KooWAGjvuFgSMiSdivCnxifF23ovdqb8j8nzYiEcdy6quL6a"
	const mixedProvider = "12D3KooWLYDhmYYUnPzqu5nhj7kEuuDKWTdwHdPKUSF41TLXoqsi"
	const bitswapProvider = "12D3KooWJ1uSDiYEwk3Z8NAh9BrDQb9nYCChoXc8dsSZBXuH3CUB"

	s.serveRecords(cidStr, []backendRecord{
		{"ctx1", aclProvider, mdACL},
		{"ctx2", mixedProvider, concat(mdGateway, mdACL, mdPiece)},
		{"ctx3", bitswapProvider, mdBitswap},
	})

	aclJSON := `{
		"ID": "` + aclProvider + `",
		"Addrs": ["/ip4/1.2.3.4/tcp/4001"],
		"Protocols": ["transport-filecoin-piece-acl"],
		"Schema": "peer",
		"transport-filecoin-piece-acl": "ohIA"
	}`
	mixedJSON := `{
		"ID": "` + mixedProvider + `",
		"Addrs": ["/ip4/1.2.3.4/tcp/4001"],
		"Protocols": ["transport-ipfs-gateway-http", "transport-filecoin-piece-acl", "transport-filecoin-piece-http"],
		"Schema": "peer",
		"transport-ipfs-gateway-http": "oBIA",
		"transport-filecoin-piece-acl": "ohIA",
		"transport-filecoin-piece-http": "sBIA"
	}`

	lines := s.routingV1Lines(cidStr, "")
	require.Len(t, lines, 3)
	require.JSONEq(t, aclJSON, lines[0])
	require.JSONEq(t, mixedJSON, lines[1])

	lines = s.routingV1Lines(cidStr, "?filter-protocols=transport-filecoin-piece-acl")
	require.Len(t, lines, 2)
	require.JSONEq(t, aclJSON, lines[0])
	require.JSONEq(t, mixedJSON, lines[1])

	lines = s.routingV1Lines(cidStr, "?filter-protocols=transport-bitswap,transport-ipfs-gateway-http")
	require.Len(t, lines, 2)
	require.JSONEq(t, mixedJSON, lines[0])
	require.Contains(t, lines[1], bitswapProvider)
}

func TestDrRespDeduplicatesIdenticalRecords(t *testing.T) {
	pid, err := peer.Decode(testProviderID)
	require.NoError(t, err)
	// The dedup key used to range over the Metadata map, whose iteration
	// order is random, so identical records with two or more protocols
	// could get different keys and all be returned.
	out := &drResp{}
	for range 20 {
		out.append(drProvFromResult(model.ProviderResult{
			Metadata: concat(mdGateway, mdUnregisteredEmpty, mdPiece),
			Provider: &peer.AddrInfo{ID: pid},
		}))
	}
	require.Len(t, out.Providers, 1)
}
