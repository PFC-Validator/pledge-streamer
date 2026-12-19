// Client-only Cosmos SIGN_MODE_DIRECT. Only public chain data and an explicitly
// authorized signed transaction go to the configured chain REST service.
const chains = new Map()
const sessions = new WeakMap()
const reviews = new WeakMap()
const text = new TextEncoder()
const zero = new Uint8Array(64)
const channelType = '/ibc.core.channel.v1.'
const actions = { recv: 'MsgRecvPacket', ack: 'MsgAcknowledgement', timeout: 'MsgTimeout' }

function check(ok, message) {
  if (!ok) throw new Error(message)
}

export function configure(list) {
  chains.clear()
  for (const c of list) {
    check(c.id && !chains.has(c.id), 'Ambiguous chain configuration.')
    const routes = (c.routes || []).map((r) => Object.freeze({ ...r }))
    chains.set(c.id, Object.freeze({ ...c, routes: Object.freeze(routes) }))
  }
}

function chainFor(chain) {
  const c = chains.get(chain?.id || chain)
  check(
    c && c.prefix && c.denom && Number.isInteger(c.decimals) && c.decimals >= 0 && c.decimals <= 18,
    'This chain is unavailable for wallet operations.',
  )
  return c
}

function addressFor(c, address) {
  // Bech32 account address, 20 bytes, lowercase and canonical checksum.
  const alphabet = 'qpzry9x8gf2tvdw0s3jn54khce6mua7l'
  const error = 'Enter a valid ' + c.prefix + ' account address.'
  check(
    typeof address === 'string' &&
      address.startsWith(c.prefix + '1') &&
      address.length === c.prefix.length + 39,
    error,
  )
  const prefix = [...c.prefix].map((l) => l.charCodeAt(0))
  const words = [...address.slice(c.prefix.length + 1)].map((l) => alphabet.indexOf(l))
  let sum = 1
  for (const n of [...prefix.map((v) => v >> 5), 0, ...prefix.map((v) => v & 31), ...words]) {
    check(n >= 0, error)
    const high = sum >>> 25
    sum = ((sum & 33554431) << 5) ^ n
    ;[0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3].forEach((v, i) => {
      if (high & (1 << i)) sum ^= v
    })
  }
  check(sum === 1, error)
  return address
}

function uint(value) {
  check(/^[0-9]{1,20}$/.test(String(value)) && BigInt(value) < 1n << 64n, 'Invalid chain number.')
  return BigInt(value)
}

function units(amount, decimals) {
  check(
    typeof amount === 'string' && /^[0-9]{1,60}(\.[0-9]{1,18})?$/.test(amount),
    'Use a positive decimal amount.',
  )
  const [whole, fraction = ''] = amount.split('.')
  check(fraction.length <= decimals, 'Too many decimal places.')
  const n = BigInt(whole + fraction.padEnd(decimals, '0'))
  check(n > 0n && n < 1n << 256n, 'Amount is out of range.')
  return n
}

function display(value, c) {
  const s = value.toString().padStart(c.decimals + 1, '0')
  if (!c.decimals) return s
  const f = s.slice(-c.decimals).replace(/0+$/, '')
  return s.slice(0, -c.decimals) + (f ? '.' + f : '')
}

function concat(...parts) {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0))
  let i = 0
  for (const p of parts) {
    out.set(p, i)
    i += p.length
  }
  return out
}
function varint(n) {
  let v = uint(n)
  const bytes = []
  while (v > 127n) {
    bytes.push(Number(v & 127n) | 128)
    v >>= 7n
  }
  return Uint8Array.from([...bytes, Number(v)])
}
const num = (field, n) => concat(varint(field * 8), varint(n))
const bytes = (field, b) => concat(varint(field * 8 + 2), varint(b.length), b)
const str = (field, s) => bytes(field, text.encode(s))
const any = (type, data) => concat(str(1, type), bytes(2, data))
const coin = (c, n) => concat(str(1, c.denom), str(2, n.toString()))
const from64 = (s) => Uint8Array.from(atob(s), (c) => c.charCodeAt(0))
function base64(data) {
  let raw = ''
  for (let i = 0; i < data.length; i += 8192) raw += String.fromCharCode(...data.subarray(i, i + 8192))
  return btoa(raw)
}

// Restrict prepared recovery messages to one packet and its client updates.
// Only inspect non-repeating fields of these specific SDK message types.
function fields(data) {
  const result = new Map()
  let i = 0
  function read() {
    let v = 0n
    for (let shift = 0n; shift <= 63n && i < data.length; shift += 7n) {
      const n = data[i++]
      v |= BigInt(n & 127) << shift
      if (n < 128) return uint(v)
    }
    throw new Error('Truncated recovery field.')
  }
  while (i < data.length) {
    const tag = Number(read())
    const f = Math.floor(tag / 8)
    check(f > 0 && f < 32 && !result.has(f), 'Invalid or repeated message field.')
    if (tag % 8 === 0) result.set(f, read())
    else {
      check(tag % 8 === 2, 'Unsupported field encoding.')
      const n = Number(read())
      check(i + n <= data.length, 'Truncated recovery message.')
      result.set(f, data.subarray(i, i + n))
      i += n
    }
  }
  return result
}
function stringAt(map, field) {
  check(map.get(field) instanceof Uint8Array, 'Missing packet field.')
  return new TextDecoder('utf-8', { fatal: true }).decode(map.get(field))
}

function route(c, channel, destination) {
  check(
    /^channel-[0-9]+$/.test(channel) &&
      c.routes.some((r) => r.channel === channel && r.destination === destination),
    'Route is unavailable.',
  )
}

function recovery(c, address, p) {
  const receive = p.action === 'recv'
  const src = chainFor(p.src),
    dst = chainFor(p.dst)
  route(src, p.src_channel, dst.id)
  route(dst, p.dst_channel, src.id)
  check(
    Object.hasOwn(actions, p.action) &&
      c.id === (receive ? dst : src).id &&
      p.chain_id === c.id &&
      p.signer === address &&
      Array.isArray(p.messages) &&
      p.messages.length > 0 &&
      p.messages.length <= 32 &&
      p.messages.length === p.updates + 1 &&
      uint(p.sequence) > 0n,
    'Unexpected recovery path.',
  )
  let size = 0
  return p.messages.map(({ typeUrl, value }, i) => {
    size += value.length
    check(size < 2800000, 'Recovery request too large.')
    const raw = from64(value),
      message = fields(raw)
    if (i < p.updates) {
      check(
        typeUrl === '/ibc.core.client.v1.MsgUpdateClient' &&
          /^07-tendermint-[0-9]+$/.test(p.client_id) &&
          stringAt(message, 1) === p.client_id &&
          stringAt(message, 3) === address &&
          stringAt(fields(message.get(2)), 1) === '/ibc.lightclients.tendermint.v1.Header',
        'Unexpected client update.',
      )
    } else {
      check(
        typeUrl === channelType + actions[p.action] && stringAt(message, receive ? 4 : 5) === address,
        'Unexpected packet operation.',
      )
      const packet = fields(message.get(1))
      check(
        packet.get(1) === uint(p.sequence) &&
          stringAt(packet, 2) === 'transfer' &&
          stringAt(packet, 3) === p.src_channel &&
          stringAt(packet, 4) === 'transfer' &&
          stringAt(packet, 5) === p.dst_channel,
        'Packet does not match review.',
      )
    }
    return any(typeUrl, raw)
  })
}

async function api(c, path, payload, allowMissing = false) {
  const root = new URL(c.rest)
  check(
    root.protocol === 'https:' && !root.username && !root.password && !root.search && !root.hash,
    'Chain REST requires HTTPS.',
  )
  const res = await fetch(root.href.replace(/\/$/, '') + path, {
    signal: AbortSignal.timeout(18000),
    redirect: 'error',
    cache: 'no-store',
    credentials: 'omit',
    ...(payload
      ? {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload),
        }
      : {}),
  })
  if (allowMissing && res.status === 404) return null
  check(res.ok, c.id + ' REST request failed (' + res.status + ').')
  return res.json()
}

async function funds(c, address) {
  const { balance } = await api(
    c,
    '/cosmos/bank/v1beta1/balances/' +
      addressFor(c, address) +
      '/by_denom?denom=' +
      encodeURIComponent(c.denom),
  )
  check(balance?.denom === c.denom && /^\d{1,78}$/.test(balance.amount), 'Balance unavailable.')
  return BigInt(balance.amount)
}
export async function balance(chain, address) {
  const c = chainFor(chain)
  return display(await funds(c, address), c)
}

export async function connect(provider, chain) {
  const c = chainFor(chain)
  check(provider === 'keplr' || provider === 'leap', 'Choose Keplr or Leap.')
  const wallet = globalThis[provider]
  check(
    wallet?.enable && wallet?.getKey && wallet?.signDirect,
    'This wallet needs a browser extension with direct signing.',
  )
  await wallet.enable(c.id)
  const key = await wallet.getKey(c.id)
  check(key.pubKey.length === 33 && [2, 3].includes(key.pubKey[0]), 'Unsupported wallet key type.')
  const session = Object.freeze({
    address: addressFor(c, key.bech32Address),
    provider,
    chain: c,
    publicKey: base64(key.pubKey),
  })
  sessions.set(session, wallet)
  return session
}

async function account(c, session) {
  const data = await api(c, '/cosmos/auth/v1beta1/accounts/' + session.address)
  const a =
    data.account?.base_account || data.account?.base_vesting_account?.base_account || data.account
  check(
    a?.address === session.address && (!a.pub_key || a.pub_key.key === session.publicKey),
    'Account and connected wallet do not match.',
  )
  return { sequence: uint(a.sequence), accountNumber: uint(a.account_number) }
}

function authInfo(c, session, sequence, gas, fee) {
  const pub = any(
    c.id === 'injective-1'
      ? '/injective.crypto.v1beta1.ethsecp256k1.PubKey'
      : '/cosmos.crypto.secp256k1.PubKey',
    bytes(1, from64(session.publicKey)),
  )
  const mode = bytes(1, num(1, 1)) // ModeInfo.Single SIGN_MODE_DIRECT
  const info = concat(bytes(1, pub), bytes(2, mode), num(3, sequence))
  const fees = concat(bytes(1, coin(c, fee)), num(2, gas))
  return concat(bytes(1, info), bytes(2, fees))
}
function tx(body, auth, signature = zero) {
  return concat(bytes(1, body), bytes(2, auth), bytes(3, signature))
}
async function simulate(c, body, auth, packet) {
  const result = await api(c, '/cosmos/tx/v1beta1/simulate', { tx_bytes: base64(tx(body, auth)) })
  if (packet) {
    const responses = result.result?.msg_responses
    const last = responses?.at(-1)
    check(
      responses?.length === packet.messages.length &&
        last?.['@type'] === channelType + actions[packet.action] + 'Response' &&
        (last.result === 'RESPONSE_RESULT_TYPE_SUCCESS' || last.result === 2),
      'Packet simulation could not confirm delivery. Check if it was already relayed.',
    )
  }
  const gas = uint(result.gas_info?.gas_used)
  check(gas > 0n && gas <= 8000000n, 'Unsupported simulated gas.')
  return gas
}

export async function prepare(session, request) {
  const { chain: c, address } = session
  check(sessions.has(session) && chainFor(c) === c, 'Reconnect your wallet.')
  const { kind } = request
  const packet = kind === 'recovery' ? structuredClone(request.packet) : undefined
  const start = Date.now()
  let channel = '',
    destination = c.id,
    recipient = '',
    timeout = 0
  const amount = kind === 'recovery' ? 0n : units(request.amount, c.decimals)
  let messages
  if (kind === 'fund') {
    recipient = addressFor(c, c.feeAddress)
    check(!request.recipient || request.recipient === recipient, 'Funding address changed.')
    messages = [
      any(
        '/cosmos.bank.v1beta1.MsgSend',
        concat(str(1, address), str(2, recipient), bytes(3, coin(c, amount))),
      ),
    ]
  } else if (kind === 'transfer') {
    destination = request.destination
    channel = request.channel
    route(c, channel, destination)
    recipient = addressFor(chainFor(destination), request.recipient)
    timeout = start + 600000
    messages = [
      any(
        '/ibc.applications.transfer.v1.MsgTransfer',
        concat(
          str(1, 'transfer'),
          str(2, channel),
          bytes(3, coin(c, amount)),
          str(4, address),
          str(5, recipient),
          bytes(6, new Uint8Array()),
          num(7, BigInt(timeout) * 1000000n),
        ),
      ),
    ]
  } else {
    check(kind === 'recovery' && packet, 'Unsupported operation.')
    messages = recovery(c, address, packet)
    destination = packet.dst
    channel = packet.src_channel
  }

  const [a, available, tip] = await Promise.all([
    account(c, session),
    funds(c, address),
    api(c, '/cosmos/base/tendermint/v1beta1/blocks/latest'),
  ])
  const header = tip.sdk_block?.header || tip.block?.header
  const age = Date.now() - Date.parse(header?.time)
  check(
    header?.chain_id === c.id && age >= -10000 && age <= 60000,
    'Chain head is stale or on the wrong network.',
  )
  const timeoutHeight = uint(header.height) + 150n
  const body = concat(...messages.map((m) => bytes(1, m)), num(3, timeoutHeight))
  const used = await simulate(c, body, authInfo(c, session, a.sequence, 0n, 1n), packet)
  const gas = (used * 125n + 99n) / 100n
  const factor = 10n ** 18n
  const fee = (gas * units(String(c.gasPrice), 18) + factor - 1n) / factor
  check(!c.maxFee || fee <= BigInt(c.maxFee), 'The fee exceeds the configured maximum.')
  check(amount + fee <= available, 'Insufficient balance for amount and network fee.')
  const auth = authInfo(c, session, a.sequence, gas, fee)
  check((await simulate(c, body, auth, packet)) <= gas, 'Gas changed. Prepare again.')
  const review = Object.freeze({
    kind,
    address,
    chain: c,
    channel,
    destination,
    recipient,
    amount: display(amount, c),
    fee: display(fee, c),
    total: display(amount + fee, c),
    gas: Number(gas),
    timeout,
    expiresAt: start + 60000,
    ...(kind === 'recovery'
      ? {
          action: packet.action,
          sequence: packet.sequence,
          source: packet.src,
          updates: packet.updates,
          client: packet.client_id,
        }
      : {}),
  })
  reviews.set(review, { body, auth, session, ...a })
  return review
}

export async function submit(review) {
  const state = reviews.get(review)
  check(state, 'Review this transaction again before signing.')
  reviews.delete(review)
  const { body, auth, session, accountNumber, sequence } = state
  const { chain: c, address, expiresAt } = review
  const wallet = sessions.get(session)
  const fresh = () =>
    check(chains.get(c.id) === c && Date.now() < expiresAt, 'Review expired. Prepare again.')
  fresh()
  const [key, current] = await Promise.all([wallet.getKey(c.id), account(c, session)])
  check(
    key.bech32Address === address &&
      base64(key.pubKey) === session.publicKey &&
      current.accountNumber === accountNumber &&
      current.sequence === sequence,
    'Wallet or sequence changed. Prepare again.',
  )
  fresh()
  const doc = { chainId: c.id, accountNumber, bodyBytes: body.slice(), authInfoBytes: auth.slice() }
  const { signed, signature } = await wallet.signDirect(c.id, address, doc, {
    preferNoSetFee: true,
    preferNoSetMemo: true,
  })
  fresh()
  check(
    signed?.chainId === c.id &&
      signed.accountNumber.toString() === accountNumber.toString() &&
      base64(signed.bodyBytes) === base64(body) &&
      base64(signed.authInfoBytes) === base64(auth),
    'Wallet changed the reviewed transaction. Nothing was broadcast.',
  )
  const sig = from64(signature.signature)
  check(sig.length === 64, 'Unexpected direct signature.')
  const raw = tx(body, auth, sig)
  const digest = await crypto.subtle.digest('SHA-256', raw)
  const hash = Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0'))
    .join('')
    .toUpperCase()
  let result
  try {
    const data = await api(c, '/cosmos/tx/v1beta1/txs', {
      tx_bytes: base64(raw),
      mode: 'BROADCAST_MODE_SYNC',
    })
    result = data.tx_response
    check(
      result.txhash.toUpperCase() === hash && Number.isInteger(result.code),
      'Unexpected broadcast response.',
    )
  } catch {
    const e = new Error('Broadcast is unconfirmed. Look up ' + hash + ' before retrying.')
    e.hash = hash
    throw e
  }
  check(result.code === 0, 'CheckTx rejected the transaction (code ' + result.code + ').')
  return { hash }
}

export async function lookup(chain, hash) {
  const c = chainFor(chain)
  check(/^[A-Fa-f0-9]{64}$/.test(hash), 'Enter a transaction hash.')
  const data = await api(c, '/cosmos/tx/v1beta1/txs/' + hash.toUpperCase(), null, true)
  if (!data) return { status: 'pending', height: null, code: null }
  const r = data.tx_response
  check(
    r?.txhash?.toUpperCase() === hash.toUpperCase() && Number.isInteger(r.code) && uint(r.height) > 0n,
    'Invalid transaction response.',
  )
  const packet = r.events?.find((e) => e.type === 'send_packet')
  const sequence = packet?.attributes?.find((a) => a.key === 'packet_sequence')?.value
  return {
    status: r.code === 0 ? 'committed' : 'failed',
    height: r.height,
    code: r.code,
    ...(r.code === 0 && sequence ? { sequence } : {}),
  }
}
