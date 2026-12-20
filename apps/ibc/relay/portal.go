package relay

import (
	"context"
	"errors"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"net/http"
)

// PortalReader exposes the same typed read surface as the peer mesh. The
// caller must require mTLS. It cannot proxy wallet or transaction methods.
func PortalReader(chain, rpcOrigin, feedOrigin string) (http.Handler, error) {
	return PortalReaderWithTap(chain, rpcOrigin, feedOrigin, nil)
}

// PortalReaderWithTap lets the bridge reuse validated local observation clocks.
// The callback must not mutate the snapshot or block the feed.
func PortalReaderWithTap(chain, rpcOrigin, feedOrigin string, tap func(ibc.Snapshot)) (http.Handler, error) {
	if chain == "" {
		return nil, errors.New("missing chain")
	}
	node, err := connect(chain, rpcOrigin, feedOrigin, nil)
	if err != nil {
		return nil, err
	}
	// Preserve stale/empty observations so the performance UI can label them.
	return peerHandler(node, func(ctx context.Context) (ibc.Snapshot, error) {
		s, err := node.readSnapshot(ctx)
		if err == nil && tap != nil {
			tap(s)
		}
		return s, err
	}), nil
}
