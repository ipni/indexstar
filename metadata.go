package main

import (
	"github.com/ipni/go-libipni/metadata"
)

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
