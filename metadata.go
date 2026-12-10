package main

import (
	"github.com/ipni/go-libipni/metadata"
	"github.com/multiformats/go-multicodec"
)

// transportFilecoinPieceAcl is HTTP retrieval of an access-controlled
// Filecoin piece: GET {provider-http-address}/download/{pieceCid} with an
// access grant. go-libipni decodes it as metadata.FilecoinPieceAcl.
//
// The code is proposed in https://github.com/multiformats/multicodec/pull/414
// and is not in go-multicodec yet, so go-libipni does not export it and
// multicodec.Code.String has no name for it. Once go-multicodec has it, use
// the go-multicodec constant and drop transportFilecoinPieceAclName and
// protocolName.
var transportFilecoinPieceAcl = (&metadata.FilecoinPieceAcl{}).ID()

const transportFilecoinPieceAclName = "transport-filecoin-piece-acl"

// protocolName returns the name of a metadata transport protocol, as used in
// /routing/v1 responses, filter-protocols and metrics.
func protocolName(code multicodec.Code) string {
	if code == transportFilecoinPieceAcl {
		return transportFilecoinPieceAclName
	}
	return code.String()
}

// decodeMetadata decodes IPNI metadata with metadata.Default.
//
// When a transport fails to decode, it returns the error together with the
// transports decoded before it; the ones after it cannot be found without its
// length. Empty metadata has no transports and is not an error, so it is
// neither logged nor counted as an unknown transport.
func decodeMetadata(data []byte) (metadata.Metadata, error) {
	md := metadata.Default.New()
	if len(data) == 0 {
		return md, nil
	}
	err := md.UnmarshalBinary(data)
	return md, err
}
