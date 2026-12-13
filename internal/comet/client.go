package comet

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultRequestTimeout = 20 * time.Second
	defaultRate           = 5
	defaultInFlight       = 4
	maxRPCBody            = 128 << 20
)

var (
	errWrongLane = errors.New("RPC endpoint does not match the lane")
	prunedHeight = regexp.MustCompile(`(?i)lowest height is ([0-9]+)`)
)

// EndpointConfig restricts the heights assigned to a node. An endpoint may use
// a different trusted anchor when its retained blocks exclude the lane default.
type EndpointConfig struct {
	URL               string  `json:"url"`
	WSURL             string  `json:"websocket_url,omitempty"`
	RequestsPerSecond float64 `json:"requests_per_second,omitempty"`
	MaxInFlight       int     `json:"max_in_flight,omitempty"`
	MinHeight         int64   `json:"min_height,omitempty"`
	MaxHeight         int64   `json:"max_height,omitempty"`
	AnchorHeight      int64   `json:"anchor_height,omitempty"`
	AnchorHash        string  `json:"anchor_hash,omitempty"`
}

type Config struct {
	ChainID        string           `json:"chain_id"`
	AnchorHeight   int64            `json:"anchor_height"`
	AnchorHash     string           `json:"anchor_hash"`
	Endpoints      []EndpointConfig `json:"endpoints"`
	RequestTimeout time.Duration    `json:"-"`
}

type Client struct {
	chainID    string
	httpClient *http.Client
	nodes      []*node

	mu   sync.Mutex
	next int
}

type node struct {
	baseURL      *url.URL
	websocketURL string
	label        string
	anchorHeight int64
	anchorHash   string
	minHeight    int64
	maxHeight    int64

	interval time.Duration
	slots    chan struct{}
	pace     chan struct{}
	nextAt   time.Time // guarded by pace
	pending  int       // guarded by Client.mu
	oldest   atomic.Int64
	pause    atomic.Int64

	verifyMu sync.Mutex
	proof    *verification
}

type verification struct {
	done chan struct{}
	err  error // read after done is closed
}

func New(config Config) (*Client, error) {
	if config.ChainID == "" || len(config.Endpoints) == 0 {
		return nil, errors.New("chain ID and at least one RPC endpoint are required")
	}
	if config.AnchorHeight < 1 || !validHex(config.AnchorHash, 32) {
		return nil, errors.New("lane anchor requires a positive height and a 32-byte hexadecimal block hash")
	}
	if config.RequestTimeout < 0 {
		return nil, errors.New("request timeout must be positive")
	}
	if config.RequestTimeout == 0 {
		config.RequestTimeout = defaultRequestTimeout
	}
	client := &Client{
		chainID: config.ChainID,
		httpClient: &http.Client{
			Timeout: config.RequestTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				// Redirects would issue requests outside the configured node's
				// limits and can silently swap the source of a block.
				return http.ErrUseLastResponse
			},
		},
	}
	seen := make(map[string]bool, len(config.Endpoints))
	for i, configEndpoint := range config.Endpoints {
		n, err := newNode(config, configEndpoint)
		if err != nil {
			return nil, fmt.Errorf("RPC endpoint %d: %w", i+1, err)
		}
		key := n.baseURL.String()
		if seen[key] {
			return nil, fmt.Errorf("RPC endpoint %d duplicates another endpoint", i+1)
		}
		seen[key] = true
		client.nodes = append(client.nodes, n)
	}
	return client, nil
}

func newNode(config Config, endpoint EndpointConfig) (*node, error) {
	baseURL, err := url.Parse(endpoint.URL)
	if err != nil || baseURL.Hostname() == "" || baseURL.Fragment != "" ||
		(baseURL.Scheme != "http" && baseURL.Scheme != "https") {
		return nil, errors.New("URL must be an absolute HTTP or HTTPS URL without a fragment")
	}
	baseURL.Path = strings.TrimRight(baseURL.Path, "/")
	baseURL.RawPath = strings.TrimRight(baseURL.RawPath, "/")
	wsURL := endpoint.WSURL
	if wsURL == "" {
		derived := baseURL.JoinPath("websocket")
		if derived.Scheme == "https" {
			derived.Scheme = "wss"
		} else {
			derived.Scheme = "ws"
		}
		wsURL = derived.String()
	}
	ws, err := url.Parse(wsURL)
	if err != nil || ws.Hostname() == "" || ws.Fragment != "" ||
		(ws.Scheme != "ws" && ws.Scheme != "wss") {
		return nil, errors.New("WebSocket URL must be an absolute WS or WSS URL without a fragment")
	}
	if endpoint.MinHeight < 0 || endpoint.MaxHeight < 0 ||
		(endpoint.MaxHeight > 0 && endpoint.MinHeight > endpoint.MaxHeight) {
		return nil, errors.New("invalid endpoint height range")
	}
	anchorHeight, anchorHash := config.AnchorHeight, config.AnchorHash
	if endpoint.AnchorHeight != 0 || endpoint.AnchorHash != "" {
		anchorHeight, anchorHash = endpoint.AnchorHeight, endpoint.AnchorHash
	}
	if anchorHeight < 1 || !validHex(anchorHash, 32) {
		return nil, errors.New("endpoint anchor requires both a positive height and a 32-byte hexadecimal block hash")
	}
	rate, inFlight := endpoint.RequestsPerSecond, endpoint.MaxInFlight
	if rate == 0 {
		rate = defaultRate
	}
	if inFlight == 0 {
		inFlight = defaultInFlight
	}
	if math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 1e-9 || rate > 1e9 || inFlight < 1 || inFlight > 65536 {
		return nil, errors.New("invalid per-node requests_per_second or max_in_flight")
	}
	return &node{
		baseURL: baseURL, websocketURL: wsURL, label: baseURL.Host,
		anchorHeight: anchorHeight, anchorHash: strings.ToUpper(anchorHash),
		minHeight: endpoint.MinHeight, maxHeight: endpoint.MaxHeight,
		interval: time.Duration(math.Ceil(float64(time.Second) / rate)),
		slots:    make(chan struct{}, inFlight), pace: make(chan struct{}, 1),
	}, nil
}

func validHex(value string, size int) bool {
	if len(value) != size*2 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func (n *node) serves(height int64) bool {
	return height == 0 || (height >= n.minHeight && height >= n.oldest.Load() &&
		(n.maxHeight == 0 || height <= n.maxHeight))
}

// selectNode distributes concurrent work by the approximate time it will wait
// for the node's start-rate budget. Round-robin breaks ties among idle nodes.
func (c *Client) selectNode(height int64, attempted map[*node]bool) *node {
	c.mu.Lock()
	defer c.mu.Unlock()
	var best *node
	bestIndex := 0
	bestScore := math.Inf(1)
	now := time.Now()
	for offset := range c.nodes {
		i := (c.next + offset) % len(c.nodes)
		n := c.nodes[i]
		if attempted[n] || !n.serves(height) {
			continue
		}
		score := float64(n.pending) * (2*n.interval.Seconds() + 1/float64(cap(n.slots)))
		if pause := time.Unix(0, n.pause.Load()).Sub(now); pause > 0 {
			score += pause.Seconds()
		}
		if score < bestScore {
			best, bestIndex, bestScore = n, i, score
		}
	}
	if best != nil {
		best.pending++
		c.next = (bestIndex + 1) % len(c.nodes)
	}
	return best
}

func (c *Client) releaseNode(n *node) {
	c.mu.Lock()
	n.pending--
	c.mu.Unlock()
}

func tryNodes[T any](ctx context.Context, c *Client, height int64, call func(*node) (T, error)) (T, error) {
	var zero T
	attempted := make(map[*node]bool, len(c.nodes))
	var failures []error
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		n := c.selectNode(height, attempted)
		if n == nil {
			if len(failures) == 0 {
				return zero, fmt.Errorf("no configured RPC endpoint serves height %d; check min_height, max_height, and node pruning", height)
			}
			return zero, errors.Join(failures...)
		}
		attempted[n] = true
		value, err := call(n)
		c.releaseNode(n)
		if err == nil {
			return value, nil
		}
		failures = append(failures, fmt.Errorf("RPC %s: %w", n.label, err))
	}
}

func (c *Client) verify(ctx context.Context, n *node) error {
	n.verifyMu.Lock()
	proof := n.proof
	if proof != nil {
		n.verifyMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-proof.done:
			return proof.err
		}
	}
	proof = &verification{done: make(chan struct{})}
	n.proof = proof
	n.verifyMu.Unlock()

	block, _, err := c.getBlock(ctx, n, n.anchorHeight)
	if err == nil && block.Hash != n.anchorHash {
		err = fmt.Errorf("%w: anchor block %d has hash %s, expected %s", errWrongLane, n.anchorHeight, block.Hash, n.anchorHash)
	}

	n.verifyMu.Lock()
	if err != nil {
		err = fmt.Errorf("verify anchor at height %d: %w", n.anchorHeight, err)
		// Only a completed proof or a definitive chain mismatch is cached.
		// A timeout, pruning, or shutdown may fail a request transiently.
		if !errors.Is(err, errWrongLane) {
			n.proof = nil
		}
	}
	proof.err = err
	close(proof.done)
	n.verifyMu.Unlock()
	return err
}

func (n *node) admit(ctx context.Context) error {
	select {
	case n.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := n.startRequest(ctx); err != nil {
		<-n.slots
		return err
	}
	return nil
}

func (n *node) startRequest(ctx context.Context) error {
	select {
	case n.pace <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-n.pace }()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		start := n.nextAt
		if pause := time.Unix(0, n.pause.Load()); pause.After(start) {
			start = pause
		}
		if delay := time.Until(start); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
				continue
			}
		}
		n.nextAt = time.Now().Add(n.interval)
		return nil
	}
}

func (n *node) retryAfter(value string) {
	if value == "" {
		return
	}
	now := time.Now()
	until, err := http.ParseTime(value)
	if seconds, parseErr := strconv.ParseInt(value, 10, 32); parseErr == nil {
		until = now.Add(time.Duration(seconds) * time.Second)
		err = nil
	}
	if err != nil || !until.After(now) {
		return
	}
	for previous := n.pause.Load(); previous < until.UnixNano(); previous = n.pause.Load() {
		if n.pause.CompareAndSwap(previous, until.UnixNano()) {
			return
		}
	}
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    string          `json:"-"`
	Payload json.RawMessage `json:"data"`
}

func (e *rpcError) Error() string {
	if e.Data == "" {
		return fmt.Sprintf("CometBFT error %d: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("CometBFT error %d: %s: %s", e.Code, e.Message, e.Data)
}

func (e *rpcError) loadData() {
	if err := json.Unmarshal(e.Payload, &e.Data); err != nil {
		e.Data = string(e.Payload)
	}
}

type envelope struct {
	Result json.RawMessage `json:"result"`
	Error  *rpcError       `json:"error"`
}

func (c *Client) get(ctx context.Context, n *node, route string, height int64) (json.RawMessage, error) {
	if err := n.admit(ctx); err != nil {
		return nil, err
	}
	defer func() { <-n.slots }()
	target := n.baseURL.JoinPath(route)
	if height != 0 {
		query := target.Query()
		query.Set("height", strconv.FormatInt(height, 10))
		target.RawQuery = query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("%s: build request: %w", route, err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		// net/http wraps errors in URL-bearing errors. Omit the URL, which
		// may contain credentials for a hosted RPC provider.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return nil, fmt.Errorf("%s: %w", route, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
		n.retryAfter(resp.Header.Get("Retry-After"))
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxRPCBody+1))
	if err != nil {
		return nil, fmt.Errorf("%s: read response: %w", route, err)
	}
	if len(data) > maxRPCBody {
		return nil, fmt.Errorf("%s: RPC response exceeds %d bytes", route, maxRPCBody)
	}
	var response envelope
	decodeErr := json.Unmarshal(data, &response)
	if decodeErr == nil && response.Error != nil {
		response.Error.loadData()
		n.recordPruned(response.Error.Message + " " + response.Error.Data)
		return nil, fmt.Errorf("%s: %w", route, response.Error)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%s: HTTP status %d", route, resp.StatusCode)
	}
	if decodeErr != nil {
		return nil, fmt.Errorf("%s: invalid RPC response: %w", route, decodeErr)
	}
	if len(response.Result) == 0 || bytes.Equal(response.Result, []byte("null")) {
		return nil, fmt.Errorf("%s: missing RPC result", route)
	}
	return response.Result, nil
}

func (n *node) recordPruned(message string) {
	parts := prunedHeight.FindStringSubmatch(message)
	if len(parts) == 0 {
		return
	}
	oldest, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return
	}
	for previous := n.oldest.Load(); previous < oldest; previous = n.oldest.Load() {
		if n.oldest.CompareAndSwap(previous, oldest) {
			return
		}
	}
}
