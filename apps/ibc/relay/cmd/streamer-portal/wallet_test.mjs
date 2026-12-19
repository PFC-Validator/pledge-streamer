import test from 'node:test'
import assert from 'node:assert/strict'
import { configure, connect, prepare, submit, balance, lookup } from './web/wallet.js'
import { createHash } from 'node:crypto'

const terra = 'terra15nsnjnjaxk7wvl35trdkv8jvf0z4wj5erqt548'
const secret = 'secret120ggdxsesqugazm4dqah9a2ntymq2enps9jl5u'
const a = {
  id: 'phoenix-1',
  rest: 'https://local.invalid',
  prefix: 'terra',
  decimals: 6,
  denom: 'uluna',
  gasPrice: '0.015',
  feeAddress: terra,
  routes: [{ channel: 'channel-3', destination: 'secret-4' }],
}
const b = {
  ...a,
  id: 'secret-4',
  prefix: 'secret',
  feeAddress: secret,
  routes: [{ channel: 'channel-16', destination: 'phoenix-1' }],
}
const transfer = {
  kind: 'transfer',
  destination: b.id,
  channel: 'channel-3',
  recipient: secret,
  amount: '0.01',
}
const pubKey = Uint8Array.of(2, ...new Uint8Array(32))
const key = { bech32Address: terra, pubKey }
const fakeWallet = {
  enable: async () => {},
  getKey: async () => key,
  signDirect: async (_id, _address, doc) => ({
    signed: doc,
    signature: { signature: btoa('x'.repeat(64)) },
  }),
}
async function setup(t, options = {}) {
  configure([a, b])
  const calls = { sign: 0, sims: 0, broadcast: 0 }
  const wallet = {
    ...fakeWallet,
    async signDirect(...args) {
      calls.sign++
      return (options.sign || fakeWallet.signDirect)(...args)
    },
  }
  globalThis.keplr = wallet
  globalThis.leap = wallet
  t.after(() => {
    delete globalThis.keplr
    delete globalThis.leap
  })
  t.mock.method(globalThis, 'fetch', async (url, opt) => {
    assert.equal(new URL(url).host, 'local.invalid')
    const { pathname: path } = new URL(url)
    if (path.includes('/balances/'))
      return Response.json({ balance: { denom: a.denom, amount: '1230000' } })
    if (path.includes('/accounts/'))
      return Response.json({
        account: { address: terra, account_number: '9007199254740993', sequence: options.seq || '15' },
      })
    if (path.endsWith('/blocks/latest'))
      return Response.json({
        block: {
          header: { height: '215', time: new Date().toISOString(), chain_id: options.chain || a.id },
        },
      })
    if (path.endsWith('/simulate')) {
      const raw = Buffer.from(JSON.parse(opt.body).tx_bytes, 'base64')
      assert.equal(
        raw.subarray(-64).every((v) => v === 0),
        true,
      )
      calls.sims++
      return Response.json({
        gas_info: { gas_used: '200000' },
        result: {
          msg_responses: [
            {
              '@type': '/ibc.core.channel.v1.MsgAcknowledgementResponse',
              result: options.simResult || 'RESPONSE_RESULT_TYPE_SUCCESS',
            },
          ],
        },
      })
    }
    if (path.endsWith('/txs')) {
      calls.broadcast++
      if (options.offline) throw new Error('offline')
      const raw = Buffer.from(JSON.parse(opt.body).tx_bytes, 'base64')
      calls.raw = raw
      return Response.json({
        tx_response: { code: 0, txhash: createHash('sha256').update(raw).digest('hex') },
      })
    }
    if (path.includes('/txs/'))
      return Response.json({
        tx_response: {
          code: 0,
          txhash: path.split('/').pop(),
          height: '210',
          events: [{ type: 'send_packet', attributes: [{ key: 'packet_sequence', value: '111' }] }],
        },
      })
    throw new Error(url)
  })
  const session = await connect(options.provider || 'keplr', a)
  return { session, calls }
}

test('two simulations, immutable review, single explicit broadcast and packet lookup', async (t) => {
  const { session, calls } = await setup(t)
  assert.equal(await balance(a, terra), '1.23')
  const review = await prepare(session, transfer)
  assert.deepEqual([review.amount, review.fee, review.total], ['0.01', '0.00375', '0.01375'])
  assert.equal(calls.sims, 2)
  assert.equal(calls.sign, 0)
  assert.equal(calls.broadcast, 0)
  assert.throws(() => {
    review.fee = '0'
  })
  const { hash } = await submit(review)
  assert.equal((await lookup(a, hash)).sequence, '111')
  assert.equal(calls.sign, 1)
  assert.ok(calls.raw.includes('/ibc.applications.transfer.v1.MsgTransfer'))
  assert.ok(calls.raw.includes('channel-3'))
  assert.ok(calls.raw.includes(secret))
  await assert.rejects(submit(review), /Review/)
  assert.equal(calls.broadcast, 1)
})
test('fund only the chain fee address', async (t) => {
  const { session, calls } = await setup(t, { provider: 'leap' })
  await assert.rejects(prepare(session, { kind: 'fund', amount: '1', recipient: secret }), /Funding/)
  const review = await prepare(session, { kind: 'fund', amount: '0.000001' })
  assert.equal(review.recipient, terra)
  await submit(review)
  assert.ok(calls.raw.includes('/cosmos.bank.v1beta1.MsgSend'))
})
test('invalid inputs never reach signing', async (t) => {
  const { session, calls } = await setup(t)
  for (const bad of [
    { amount: '1e-1' },
    { amount: '-2' },
    { amount: '0.0000001' },
    { amount: '0' },
    { channel: 'channel-4' },
    { recipient: terra },
    { recipient: secret.slice(0, -1) + 'l' },
    { amount: '10' },
  ]) {
    await assert.rejects(prepare(session, { ...transfer, ...bad }))
  }
  assert.equal(calls.sign, 0)
})
test('wallet cannot change reviewed bytes', async (t) => {
  const { session, calls } = await setup(t, {
    sign: async (...args) => {
      args[2].bodyBytes[0] ^= 1
      return fakeWallet.signDirect(...args)
    },
  })
  await assert.rejects(submit(await prepare(session, transfer)), /changed/)
  assert.equal(calls.broadcast, 0)
})
test('wrong network is rejected before simulating', async (t) => {
  const { session, calls } = await setup(t, { chain: 'other' })
  await assert.rejects(prepare(session, transfer), /network/)
  assert.equal(calls.sims, 0)
})
test('a pending sequence change requires a new review', async (t) => {
  const opt = {}
  const { session, calls } = await setup(t, opt)
  const review = await prepare(session, transfer)
  opt.seq = '16'
  await assert.rejects(submit(review), /sequence/)
  assert.equal(calls.sign, 0)
})
test('ambiguous broadcast returns deterministic hash and cannot replay', async (t) => {
  const { session, calls } = await setup(t, { offline: true })
  const review = await prepare(session, transfer)
  await assert.rejects(submit(review), (e) => /^[A-F0-9]{64}$/.test(e.hash))
  await assert.rejects(submit(review))
  assert.equal(calls.broadcast, 1)
})
test('recovery checks IBC type, wallet and packet match', async (t) => {
  const options = {}
  const { session, calls } = await setup(t, options)
  function field(n, s) {
    return String.fromCharCode(n * 8 + 2, s.length) + s
  }
  const raw =
    field(
      1,
      '\x08\x05' +
        field(2, 'transfer') +
        field(3, 'channel-3') +
        field(4, 'transfer') +
        field(5, 'channel-16'),
    ) + field(5, terra)
  const value = btoa(raw)
  const packet = {
    src: a.id,
    dst: b.id,
    src_channel: 'channel-3',
    dst_channel: 'channel-16',
    sequence: '5',
    action: 'ack',
    chain_id: a.id,
    signer: terra,
    updates: 0,
    messages: [{ typeUrl: '/ibc.core.channel.v1.MsgAcknowledgement', value }],
  }
  for (const mismatch of [
    { sequence: '7' },
    { signer: secret },
    { messages: [{ typeUrl: '/cosmos.bank.v1beta1.MsgSend', value }] },
  ]) {
    await assert.rejects(prepare(session, { kind: 'recovery', packet: { ...packet, ...mismatch } }))
  }
  assert.equal(calls.sims, 0)
  const review = await prepare(session, { kind: 'recovery', packet })
  assert.equal(review.amount, '0')
  assert.equal(review.total, review.fee)
  options.simResult = 'RESPONSE_RESULT_TYPE_NOOP'
  await assert.rejects(prepare(session, { kind: 'recovery', packet }), /already relayed/)
  assert.equal(calls.sign, 0)
})
