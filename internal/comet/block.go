package comet

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Block retains the source RPC result and the original ordered transaction bytes.
type Block struct {
	Raw             json.RawMessage // Original /block result, without the JSON-RPC envelope.
	Height          int64
	Time            time.Time
	Hash            string
	ParentHash      string
	ProposerAddress string
	Header          json.RawMessage
	LastCommit      json.RawMessage
	Results         json.RawMessage
	Transactions    []Transaction
}

type Transaction struct {
	Raw       []byte
	Hash      string
	Code      int64
	GasWanted int64
	GasUsed   int64
	Result    json.RawMessage
}

// integer accepts CometBFT's quoted int64 fields and numeric ABCI result codes.
type integer int64

func (i *integer) UnmarshalJSON(raw []byte) error {
	value := string(raw)
	if len(raw) > 0 && raw[0] == '"' {
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return err
	}
	*i = integer(n)
	return nil
}

type blockID struct {
	Hash string `json:"hash"`
}

type headerFields struct {
	ChainID         string    `json:"chain_id"`
	Height          integer   `json:"height"`
	Time            time.Time `json:"time"`
	LastBlockID     blockID   `json:"last_block_id"`
	ProposerAddress string    `json:"proposer_address"`
}

type blockResponse struct {
	ID    blockID `json:"block_id"`
	Block struct {
		Header     json.RawMessage `json:"header"`
		LastCommit json.RawMessage `json:"last_commit"`
		Data       struct {
			Transactions [][]byte `json:"txs"`
		} `json:"data"`
	} `json:"block"`
}

func (c *Client) getBlock(ctx context.Context, n *node, height int64) (Block, [][]byte, error) {
	result, err := c.get(ctx, n, "block", height)
	if err != nil {
		return Block{}, nil, err
	}
	return decodeBlock(c.chainID, height, result)
}

func decodeBlock(chainID string, height int64, result json.RawMessage) (Block, [][]byte, error) {
	var data blockResponse
	if err := json.Unmarshal(result, &data); err != nil {
		return Block{}, nil, fmt.Errorf("decode block %d: %w", height, err)
	}
	var header headerFields
	if err := json.Unmarshal(data.Block.Header, &header); err != nil {
		return Block{}, nil, fmt.Errorf("decode block %d header: %w", height, err)
	}
	switch {
	case header.ChainID == "":
		return Block{}, nil, fmt.Errorf("missing chain ID at height %d", height)
	case header.ChainID != chainID:
		return Block{}, nil, fmt.Errorf("%w: block %d has chain ID %q, expected %q", errWrongLane, height, header.ChainID, chainID)
	case height != int64(header.Height):
		return Block{}, nil, fmt.Errorf("requested block %d but received height %d", height, header.Height)
	case !validHex(data.ID.Hash, 32):
		return Block{}, nil, fmt.Errorf("invalid block hash at height %d", height)
	case header.LastBlockID.Hash != "" && !validHex(header.LastBlockID.Hash, 32):
		return Block{}, nil, fmt.Errorf("invalid parent hash at height %d", height)
	case header.ProposerAddress != "" && !validHex(header.ProposerAddress, 20):
		return Block{}, nil, fmt.Errorf("invalid proposer address at height %d", height)
	case header.Time.IsZero():
		return Block{}, nil, fmt.Errorf("missing block time at height %d", height)
	}
	lastCommit := data.Block.LastCommit
	if bytes.Equal(lastCommit, []byte("null")) {
		lastCommit = nil
	}
	return Block{
		Raw: result, Height: height, Time: header.Time.UTC(), Hash: strings.ToUpper(data.ID.Hash),
		ParentHash: strings.ToUpper(header.LastBlockID.Hash), ProposerAddress: strings.ToUpper(header.ProposerAddress),
		Header: data.Block.Header, LastCommit: lastCommit,
	}, data.Block.Data.Transactions, nil
}

// Block retrieves the block and results from the same verified node. If either
// response fails checks, both are fetched afresh from an alternative node.
func (c *Client) Block(ctx context.Context, height int64) (Block, error) {
	if height < 1 {
		return Block{}, errors.New("block height must be positive")
	}
	return tryNodes(ctx, c, height, func(n *node) (Block, error) {
		if err := c.verify(ctx, n); err != nil {
			return Block{}, err
		}
		block, transactions, err := c.getBlock(ctx, n, height)
		if err != nil {
			return Block{}, err
		}
		raw, err := c.get(ctx, n, "block_results", height)
		if err != nil {
			return Block{}, err
		}
		return withResults(block, transactions, raw)
	})
}

// DecodeBlock validates a locally captured pair using the same checks as Block.
func DecodeBlock(chainID string, height int64, raw, results json.RawMessage) (Block, error) {
	if height < 1 {
		return Block{}, errors.New("block height must be positive")
	}
	block, transactions, err := decodeBlock(chainID, height, raw)
	if err != nil {
		return Block{}, err
	}
	return withResults(block, transactions, results)
}

func withResults(block Block, transactions [][]byte, raw json.RawMessage) (Block, error) {
	results, err := decodeResults(block.Height, raw, transactions)
	if err != nil {
		return Block{}, err
	}
	block.Results, block.Transactions = raw, results
	return block, nil
}

func decodeResults(height int64, raw json.RawMessage, transactions [][]byte) ([]Transaction, error) {
	var data struct {
		Height  integer           `json:"height"`
		Results []json.RawMessage `json:"txs_results"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, fmt.Errorf("decode results at height %d: %w", height, err)
	}
	if height != int64(data.Height) || len(transactions) != len(data.Results) {
		return nil, fmt.Errorf("block/results mismatch: block %d has %d transactions, results at height %d contain %d entries",
			height, len(transactions), data.Height, len(data.Results))
	}
	results := make([]Transaction, len(transactions))
	for i, tx := range transactions {
		rawResult := data.Results[i]
		if len(rawResult) == 0 || rawResult[0] != '{' {
			return nil, fmt.Errorf("missing transaction result %d at height %d", i, height)
		}
		var result struct {
			Code      integer `json:"code"`
			GasWanted integer `json:"gas_wanted"`
			GasUsed   integer `json:"gas_used"`
		}
		if err := json.Unmarshal(rawResult, &result); err != nil {
			return nil, fmt.Errorf("decode transaction result %d at height %d: %w", i, height, err)
		}
		if result.Code < 0 || result.Code > 1<<32-1 {
			return nil, fmt.Errorf("invalid transaction result code %d at height %d, transaction %d", result.Code, height, i)
		}
		hash := sha256.Sum256(tx)
		results[i] = Transaction{
			Raw: tx, Hash: strings.ToUpper(hex.EncodeToString(hash[:])),
			Code: int64(result.Code), GasWanted: int64(result.GasWanted), GasUsed: int64(result.GasUsed),
			Result: rawResult,
		}
	}
	return results, nil
}

// Tip reads a verified node's status. Consumers still retrieve and validate each
// missing height, so a stale node can only delay progress until the next poll.
func (c *Client) Tip(ctx context.Context) (int64, error) {
	return tryNodes(ctx, c, 0, func(n *node) (int64, error) {
		if err := c.verify(ctx, n); err != nil {
			return 0, err
		}
		raw, err := c.get(ctx, n, "status", 0)
		if err != nil {
			return 0, err
		}
		var status struct {
			NodeInfo struct {
				Network string `json:"network"`
			} `json:"node_info"`
			SyncInfo struct {
				Latest integer `json:"latest_block_height"`
			} `json:"sync_info"`
		}
		if err := json.Unmarshal(raw, &status); err != nil {
			return 0, fmt.Errorf("decode status: %w", err)
		}
		if status.NodeInfo.Network != c.chainID {
			return 0, fmt.Errorf("%w: status network is %q, expected %q", errWrongLane, status.NodeInfo.Network, c.chainID)
		}
		latest := int64(status.SyncInfo.Latest)
		if latest <= 0 {
			return 0, errors.New("status has no latest height")
		}
		if n.maxHeight > 0 && latest > n.maxHeight {
			latest = n.maxHeight
		}
		return latest, nil
	})
}
