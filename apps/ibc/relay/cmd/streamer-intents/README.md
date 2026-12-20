# Read-only packet observations

Run one process per network beside a trusted reader. The command has no signing, wallet, simulation or broadcast interface. Use a dedicated mutual TLS CA. Mount ca.crt, tls.crt and tls.key under /tls and set INTENT_CONFIG to JSON. For example at a destination

    {
      "Network":"b-main","Chain":"b-1","RPC":"http://127.0.0.1:8871",
      "Admissions":"http://127.0.0.1:8791",
      "Peers":{"a-main":"reader-a.example.org"},
      "Paths":[{"source_network":"a-main","source_chain":"a-1","source_channel":"channel-8",
                "destination_network":"b-main","destination_chain":"b-1","destination_channel":"channel-2"}]
    }

Configure the same directed path with inverse peer DNS mapping on the source. Omit Admissions for a send-only node. Set External for a pinned reader which exposes results H only after verifying H+1. Restrict destination TCP 8820 to its configured source pods. Each client certificate must match the source service DNS SAN. Both ends must use trusted local RPC and synchronized clocks.

An authenticated hint is unverified. A proof observation requires ICS-23 membership for the original packet at H and the AppHash from H+1. The configured source reader supplies the trusted root over mTLS. The destination verifies membership and the configured channel pair. It does not run an independent consensus client. Compromise of the trusted source invalidates the root guarantee. A commitment does not prove receipt eligibility, freshness of application state, execution success or the destination channel. ACK and receipt events are observations only.

Loopback GET http://127.0.0.1:8819/intents includes sensitive packet bytes and proof material in base64. GET /timings includes metadata only and also shows unmatched admissions and receipts. The window holds at most 256 packets for up to 30 minutes and resets at startup. No history or replay is used to invent arrival times. Logs contain timing metadata only. Track results_height against height, last_tip_at, stream_gaps, proof_errors, delivery_failures, block_gaps and evictions. A stale reader or unavailable subscription cannot establish absence.

Timestamps use the destination clock. First successful local admission of a direct MsgRecvPacket can precede verification. The admission hash identifies a candidate and may differ from the winning transaction. An observed successful recv_packet establishes packet inclusion. committed_at is first local committed-result read, with polling delay. ack_written_at is distinct from observing the source acknowledgement. Missing CheckTx entry, admission, verification and commit times remain null. No provider timestamps or block intervals substitute for them. Positive verified_lead_us means verification preceded the local admission. Report gaps and unpaired rows separately.

Set OBSERVE_ENTRY=1 only with a dedicated local /mempool/entries stream. Entry records the earliest matching CheckTx attempt, including rejected attempts. Admission is independent. Compare transaction hashes before subtracting the times. Each stream has its own gap and connection status. No entry value is inferred for an unsupported reader.

On an IBC-only source, fast_prefetch starts a bounded look-ahead at H. Loopback /ibc/preview observations can be forged by the RPC provider. They may trigger speculative work only. The official feed still checks the next signed header, result root, configured channel pair and ICS-23 proof. The prefetch cache holds at most eight commitment queries per block. Stale heights, wrong providers and invalid proof responses fall back to ordinary verified reads.
