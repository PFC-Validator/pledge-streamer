package relay

import (
	"errors"
	"net/http"
)

// PortalReader exposes the same typed read surface as the peer mesh. The
// caller must require mTLS. It cannot proxy wallet or transaction methods.
func PortalReader(chain, rpcOrigin, feedOrigin string) (http.Handler, error) {
	if chain == "" {
		return nil, errors.New("missing chain")
	}
	node, err := connect(chain, rpcOrigin, feedOrigin, nil)
	if err != nil {
		return nil, err
	}
	// Preserve stale/empty observations so the performance UI can label them.
	return peerHandler(node, node.readSnapshot), nil
}
