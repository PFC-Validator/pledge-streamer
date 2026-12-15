package gqlapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/PFC-Validator/pledge-streamer/internal/txwire"
	"google.golang.org/protobuf/encoding/protowire"
)

// These queries describe top-level transaction messages. Successful submission
// records no decision on the proposal, and repeated votes remain distinct.
const governanceFields = `
 "Submitted governance messages. proposalId is present only for an indexed successful submission."
 proposals(proposalId: String, sender: String, success: Boolean, minHeight: Int, maxHeight: Int, limit: Int, before: String): ProposalPage!
 "Vote history, including weighted votes and revisions. Use next as before until next is empty."
 votes(proposalId: String, voter: String, sender: String, success: Boolean, minHeight: Int, maxHeight: Int, limit: Int, before: String): VotePage!
 "Direct MsgExecuteContract calls. Nested execution events are available through contractEvents."
 contractExecutions(contract: String!, sender: String, success: Boolean, minHeight: Int, maxHeight: Int, limit: Int, before: String): ContractExecutionPage!
`

const actionFields = `
 height: Int!, time: String!, txHash: String!, txIndex: Int!, messageIndex: Int!, cursor: String!,
 typeUrl: String!, sender: String, code: String!, success: Boolean!,
 "Original archived message JSON. Older rows may contain only the type URL."
 body: String,
 "Whether the typed action could be recovered from the projection or the exact TxRaw message."
 decoded: Boolean!
`

const governanceTypes = `
"Filtered pages can be empty. Pass next as before until next is empty."
type ProposalPage { items: [ProposalSubmission!]!, next: String! }
"Filtered pages can be empty. Pass next as before until next is empty."
type VotePage { items: [GovernanceVote!]!, next: String! }
type ContractExecutionPage { items: [ContractExecution!]!, next: String! }
type ProposalSubmission { ` + actionFields + `
 proposalId: String, proposer: String, title: String, summary: String, metadata: String, expedited: Boolean, messageTypes: [String!]!
}
type GovernanceVote { ` + actionFields + `
 proposalId: String, voter: String, metadata: String, option: Int, options: [WeightedVote!]!, weighted: Boolean!
}
type WeightedVote { option: Int!, weight: String! }
type ContractExecution { ` + actionFields + `
 contract: String!, msg: String
}
`

type actionPage struct {
	Items []*actionResult
	Next  string
}

type weightedVote struct {
	Option int32
	Weight string
}

type archiveAction struct {
	Height, TxIndex, MessageIndex             int32
	Time, TxHash, TypeURL, Code, Cursor       string
	Success, Decoded, Weighted                bool
	Sender, Body, ProposalID, Voter, Proposer *string
	Title, Summary, Metadata                  *string
	Expedited                                 *bool
	MessageTypes                              []string
	Option                                    *int32
	Options                                   []weightedVote
	Contract                                  string
	Msg                                       *string
}

type actionResult struct{ archiveAction }

func (x actionResult) Body(ctx context.Context) (*string, error) {
	return textField(ctx, x.archiveAction.Body)
}
func (x actionResult) Metadata(ctx context.Context) (*string, error) {
	return textField(ctx, x.archiveAction.Metadata)
}
func (x actionResult) Summary(ctx context.Context) (*string, error) {
	return textField(ctx, x.archiveAction.Summary)
}
func (x actionResult) Title(ctx context.Context) (*string, error) {
	return textField(ctx, x.archiveAction.Title)
}
func (x actionResult) Msg(ctx context.Context) (*string, error) {
	return textField(ctx, x.archiveAction.Msg)
}
func (x actionResult) MessageTypes(ctx context.Context) ([]string, error) {
	return stringList(ctx, x.archiveAction.MessageTypes)
}

type actionArgs struct {
	ProposalID, Sender, Before  *string
	Success                     *bool
	MinHeight, MaxHeight, Limit *int32
}

func (r *QueryResolver) Proposals(ctx context.Context, args actionArgs) (*actionPage, error) {
	return r.actions(ctx, args, []string{"/cosmos.gov.v1.MsgSubmitProposal", "/cosmos.gov.v1beta1.MsgSubmitProposal"}, nil)
}

func (r *QueryResolver) Votes(ctx context.Context, args struct {
	ProposalID, Voter, Sender, Before *string
	Success                           *bool
	MinHeight, MaxHeight, Limit       *int32
}) (*actionPage, error) {
	if args.Voter != nil {
		if args.Sender != nil && *args.Sender != *args.Voter {
			return nil, errors.New("voter and sender must agree")
		}
		args.Sender = args.Voter
	}
	return r.actions(ctx, actionArgs{args.ProposalID, args.Sender, args.Before, args.Success, args.MinHeight, args.MaxHeight, args.Limit},
		[]string{"/cosmos.gov.v1.MsgVote", "/cosmos.gov.v1beta1.MsgVote", "/cosmos.gov.v1.MsgVoteWeighted", "/cosmos.gov.v1beta1.MsgVoteWeighted"}, nil)
}

func (r *QueryResolver) ContractExecutions(ctx context.Context, args struct {
	Contract                    string
	Sender, Before              *string
	Success                     *bool
	MinHeight, MaxHeight, Limit *int32
}) (*actionPage, error) {
	return r.actions(ctx, actionArgs{nil, args.Sender, args.Before, args.Success, args.MinHeight, args.MaxHeight, args.Limit},
		[]string{"/cosmwasm.wasm.v1.MsgExecuteContract"}, &args.Contract)
}

func actionCursor(raw *string) ([3]int32, error) {
	var out [3]int32
	if raw == nil {
		return out, nil
	}
	if _, err := fmt.Sscanf(*raw, "%d:%d:%d", &out[0], &out[1], &out[2]); err != nil || out[0] <= 0 || out[1] < 0 || out[2] < 0 ||
		fmt.Sprintf("%d:%d:%d", out[0], out[1], out[2]) != *raw {
		return out, errors.New("invalid message cursor")
	}
	return out, nil
}

func proposalNumber(s string) bool {
	v, err := strconv.ParseUint(s, 10, 64)
	return err == nil && v > 0 && strconv.FormatUint(v, 10) == s
}

func (r *QueryResolver) actions(ctx context.Context, a actionArgs, types []string, contract *string) (*actionPage, error) {
	limit, err := pageSize(a.Limit)
	if err != nil {
		return nil, err
	}
	before, err := actionCursor(a.Before)
	if err != nil {
		return nil, err
	}
	if a.ProposalID != nil && !proposalNumber(*a.ProposalID) {
		return nil, errors.New("invalid proposal id")
	}
	for _, addr := range []*string{a.Sender, contract} {
		if addr != nil && (len(*addr) == 0 || len(*addr) > 128 || strings.Trim(*addr, "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz") != "") {
			return nil, errors.New("invalid address")
		}
	}
	if (a.MinHeight != nil && *a.MinHeight < 1) || (a.MaxHeight != nil && *a.MaxHeight < 1) ||
		(a.MinHeight != nil && a.MaxHeight != nil && *a.MinHeight > *a.MaxHeight) {
		return nil, errors.New("invalid height range")
	}

	// Some historical governance projections contain only @type, so apply
	// missing filters after decoding a bounded chunk. Even an empty filtered
	// page can have a continuation. Contract and sender always share one row.
	scanLimit := int(limit)
	if contract == nil && (a.Sender != nil || a.ProposalID != nil) {
		scanLimit = 200
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	rows, err := readPage(ctx, r.db, `
 SELECT m.height,m.tx_index,m.message_index,upper(encode(t.tx_hash,'hex')),b.block_time,
        t.result_code::text,m.type_url,m.sender,coalesce(m.contract_address,''),m.body::text,
        CASE WHEN $3::text IS NULL THEN t.raw_tx END,
        CASE WHEN m.type_url IN ('/cosmos.gov.v1.MsgSubmitProposal','/cosmos.gov.v1beta1.MsgSubmitProposal')
             THEN b.block_results->'txs_results'->m.tx_index->'events' END
 FROM messages m JOIN transactions t USING(incarnation_id,block_month,height,tx_index)
 JOIN blocks b USING(incarnation_id,block_month,height)
 WHERE m.incarnation_id=$1 AND m.type_url=ANY($2::text[])
   AND ($3::text IS NULL OR m.contract_address=$3)
   AND ($4::text IS NULL OR m.sender=$4 OR (m.sender IS NULL AND $3 IS NULL))
   AND ($5::boolean IS NULL OR (t.result_code=0)=$5)
   AND ($6::bigint IS NULL OR m.height>=$6) AND ($7::bigint IS NULL OR m.height<=$7)
   AND ($8::bigint=0 OR (m.height,m.tx_index,m.message_index)<($8,$9::int,$10::int))
   AND ($11::text IS NULL OR m.body->>'proposal_id' IS NULL OR m.body->>'proposal_id'=$11)
 ORDER BY m.height DESC,m.tx_index DESC,m.message_index DESC LIMIT $12`,
		r.id, types, contract, a.Sender, a.Success, a.MinHeight, a.MaxHeight, before[0], before[1], before[2], a.ProposalID, scanLimit+1)
	if err != nil {
		return nil, errArchive
	}
	defer rows.Close()
	page := &actionPage{Items: make([]*actionResult, 0, limit)}
	var last string
	for scanned := 0; rows.Next(); scanned++ {
		if err := chargeRead(ctx, rows); err != nil {
			return nil, err
		}
		if len(page.Items) == int(limit) || scanned == scanLimit {
			page.Next = last
			break
		}
		var x archiveAction
		var when time.Time
		var raw, events []byte
		if err := rows.Scan(&x.Height, &x.TxIndex, &x.MessageIndex, &x.TxHash, &when, &x.Code, &x.TypeURL, &x.Sender, &x.Contract, &x.Body, &raw, &events); err != nil {
			return nil, errArchive
		}
		x.Success = x.Code == "0"
		x.Time = when.UTC().Format(time.RFC3339Nano)
		x.Cursor = fmt.Sprintf("%d:%d:%d", x.Height, x.TxIndex, x.MessageIndex)
		last = x.Cursor
		x.decode(raw, events)
		if a.Sender != nil && (x.Sender == nil || *x.Sender != *a.Sender) {
			continue
		}
		if a.ProposalID != nil && (x.ProposalID == nil || *x.ProposalID != *a.ProposalID) {
			continue
		}
		page.Items = append(page.Items, &actionResult{x})
	}
	if rows.Err() != nil {
		return nil, errArchive
	}
	return page, nil
}

// Read a selected length-delimited protobuf field or varint without importing
// the chain SDK into the API. An absent or malformed envelope is undecoded.
type govWire struct {
	data map[protowire.Number][][]byte
	num  map[protowire.Number]uint64
}

func govFields(raw []byte) govWire {
	f := govWire{map[protowire.Number][][]byte{}, map[protowire.Number]uint64{}}
	for len(raw) > 0 {
		n, kind, size := protowire.ConsumeField(raw)
		if size < 0 {
			return govWire{}
		}
		_, _, start := protowire.ConsumeTag(raw)
		switch kind {
		case protowire.VarintType:
			f.num[n], _ = protowire.ConsumeVarint(raw[start:size])
		case protowire.BytesType:
			v, _ := protowire.ConsumeBytes(raw[start:size])
			f.data[n] = append(f.data[n], v)
		}
		raw = raw[size:]
	}
	return f
}

func (f govWire) last(n protowire.Number) []byte {
	values := f.data[n]
	if len(values) == 0 {
		return nil
	}
	return values[len(values)-1]
}
func (f govWire) text(n protowire.Number) *string {
	b := f.last(n)
	if b == nil || !utf8.Valid(b) {
		return nil
	}
	s := string(b)
	return &s
}

func (x *archiveAction) decode(raw, events []byte) {
	var body struct {
		ProposalID string `json:"proposal_id"`
		Voter      *string
		Option     *int32
		Msg        json.RawMessage
	}
	if x.Body != nil {
		_ = json.Unmarshal([]byte(*x.Body), &body)
	}
	if x.TypeURL == "/cosmwasm.wasm.v1.MsgExecuteContract" {
		if len(body.Msg) > 0 {
			msg := string(body.Msg)
			x.Msg = &msg
		}
		x.Decoded = x.Msg != nil && x.Sender != nil && x.Contract != ""
		return
	}
	submit := strings.HasSuffix(x.TypeURL, ".MsgSubmitProposal")
	x.Weighted = strings.HasSuffix(x.TypeURL, ".MsgVoteWeighted")
	if submit && x.Success {
		x.ProposalID = submittedID(events, x.MessageIndex)
	}
	if !submit && proposalNumber(body.ProposalID) {
		x.ProposalID = &body.ProposalID
		x.Voter, x.Option = body.Voter, body.Option
		x.Decoded = x.Voter != nil && x.Option != nil
	}
	// TxRaw.body_bytes -> TxBody.messages[message_index] -> Any.value.
	msgs := govFields(govFields(raw).last(1)).data[1]
	if x.MessageIndex < 0 || int(x.MessageIndex) >= len(msgs) {
		return
	}
	envelope := govFields(msgs[x.MessageIndex])
	if string(envelope.last(1)) != x.TypeURL {
		return
	}
	f := govFields(envelope.last(2))
	if submit {
		x.Proposer = f.text(3)
		if x.Proposer == nil {
			return
		}
		x.Sender = x.Proposer
		x.Metadata, x.Title, x.Summary = f.text(4), f.text(5), f.text(6)
		if x.TypeURL == "/cosmos.gov.v1.MsgSubmitProposal" {
			expedited := f.num[7] != 0
			x.Expedited = &expedited
		}
		for _, packed := range f.data[1] {
			nested := govFields(packed)
			url := nested.text(1)
			if url == nil {
				return
			}
			x.MessageTypes = append(x.MessageTypes, *url)
			if *url == "/cosmos.gov.v1beta1.TextProposal" {
				content := govFields(nested.last(2))
				x.Title, x.Summary = content.text(1), content.text(2)
			}
		}
		x.Decoded = true
		return
	}
	voter := f.text(2)
	if voter == nil || f.num[1] == 0 {
		return
	}
	id := strconv.FormatUint(f.num[1], 10)
	x.ProposalID, x.Sender, x.Voter, x.Metadata = &id, voter, voter, f.text(4)
	if !x.Weighted {
		option := int32(f.num[3])
		x.Option = &option
		x.Decoded = true
		return
	}
	for _, entry := range f.data[3] {
		opt := govFields(entry)
		weight := opt.text(2)
		if weight == nil {
			return
		}
		*weight = txwire.VoteWeight(x.TypeURL, *weight)
		if *weight == "" {
			return
		}
		x.Options = append(x.Options, weightedVote{int32(opt.num[1]), *weight})
	}
	x.Decoded = len(x.Options) > 0
}

// The submission itself carries no ID. Associate only a committed event with
// the same SDK message index, never a sibling submission or voting-period event.
func submittedID(raw []byte, index int32) *string {
	var events []archivedEvent
	if json.Unmarshal(raw, &events) != nil {
		return nil
	}
	var found *string
	for _, ev := range events {
		if ev.Type != "submit_proposal" {
			continue
		}
		var msg, id string
		for _, a := range ev.Attributes {
			switch a.Key {
			case "msg_index":
				msg = a.Value
			case "proposal_id":
				id = a.Value
			}
		}
		if msg == strconv.Itoa(int(index)) && proposalNumber(id) {
			if found != nil && *found != id {
				return nil
			}
			found = &id
		}
	}
	return found
}
