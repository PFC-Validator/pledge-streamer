import test from 'node:test'
import assert from 'node:assert/strict'
import { operationPanel, flowURL, channelRows, readReport, reportURL, chainReport, chainLinks } from './web/chain-report.js'

const path = {
  source: 'a',
  destination: 'b',
  source_channel: 'channel-1',
  destination_channel: 'channel-2',
  source_port: 'transfer',
  destination_port: 'transfer',
  receive: { count: 3 },
  ack: { count: 2 },
}
const pair = {
  a: { chain: 'a', channel: 'channel-1' },
  b: { chain: 'b', channel: 'channel-2' },
  measured: true,
  relay_on: 'b',
}
const data = {
  feeds: [{ chain: 'b', slug: 'fork-b', discovery_status: 'unsupported' }],
  paths: [path],
  discovered: [
    { ...path, destination_port: 'wasm.contract' },
    { ...path, source_port: 'wasm.other', destination_port: 'wasm.contract' },
    { ...path, source_port: 'other' },
  ],
  relay_comparison: { channels: [pair], by_chain: { b: {} } },
}

test('share links retain window, leg, scope and sort and reject arbitrary query values', () => {
  const opts = { scope: 'contracts', leg: 'ack', sort: 'p50_ms', period: '6h' }
  const url = reportURL('fork-b', opts, opts.period)
  assert.deepEqual(readReport(url.split('?')[1]), opts)
  assert.deepEqual(readReport('window=forever&sort=no&leg=no&scope=no'), readReport(''))
  assert.match(chainLinks(data.feeds, String), /href="\/chains\/fork-b"/)
})

test('channel number alone does not establish contract or relay coverage', () => {
  assert.deepEqual(
    channelRows(data, 'b', 'receive', 'relay').map((r) => r.p),
    [path],
  )
  assert.deepEqual(
    channelRows(data, 'b', 'receive', 'transfers').map((r) => r.p),
    [path],
  )
  assert.deepEqual(channelRows(data, 'a', 'ack', 'relay'), [])
  assert.deepEqual(
    channelRows(data, 'a', 'receive', 'contracts').map((r) => r.count),
    [0, 0],
  )
  assert.deepEqual(
    channelRows(data, 'a', 'ack', 'contracts').map((r) => [r.count, r.relay]),
    [
      [2, false],
      [2, false],
    ],
  )
})

test('missing coverage, untimed observations and unknown software stay visible', () => {
  const contracts = { Unknown: { receive: { count: 6, samples: 0 } } }
  const html = chainReport(
    data,
    { chain: 'b', contracts, market: contracts },
    readReport('scope=contracts'),
    String,
    () => '/test',
    () => true,
    false,
  )
  for (const part of [
    'does not support route discovery',
    '0 of 6',
    'Awaiting timed wins',
    'Unknown',
    'contract ↔ transfer',
    'contract ↔ contract',
  ])
    assert.ok(html.includes(part), part)
  assert.doesNotMatch(html, /NaN|undefined|Infinity/)
})

test('default shows all port pairs and counts only local legs across both directions', () => {
  const reverse = {
    ...path,
    source: 'b',
    destination: 'a',
    source_channel: 'channel-2',
    destination_channel: 'channel-1',
    receive: { count: 20 },
    ack: { count: 8 },
  }
  const all = { ...data, paths: [reverse, path] }
  const recv = channelRows(all, 'b', 'receive', 'all')
  assert.equal(recv.length, 4)
  assert.equal(recv[0].count, 3)
  assert.equal(recv.filter((r) => r.relay).length, 1)
  assert.deepEqual(
    channelRows(all, 'b', 'ack', 'all').map((r) => r.count),
    [8, 0, 0, 0],
  )
  assert.equal(
    channelRows(all, 'a', 'receive', 'all').some((r) => r.relay),
    false,
  )
  const stats = (count) => ({ receive: { count, samples: 0 } })
  const d = {
    ...all,
    relay_comparison: {
      ...all.relay_comparison,
      by_chain: { b: { Streamer: stats(2), Unknown: stats(1) } },
    },
  }
  const r = { chain: 'b', market: { Streamer: stats(2), Unknown: stats(10) } }
  for (const query of ['', 'scope=relay', 'scope=contracts']) {
    const view = chainReport(
      d,
      r,
      readReport(query),
      String,
      () => '/test',
      () => true,
      false,
    )
    assert.match(view, /Market share<\/span><strong>16.7%/)
    assert.match(view, /Win rate<\/span><strong>66.7%/)
    if (!query) {
      assert.match(view, /All channels · 4/)
      assert.match(view, /channel-report-row is-relay/)
    }
  }
})

test('a quiet configured channel has no win rate even when other channels have traffic', () => {
  const r = { chain: 'b', market: { Unknown: { receive: { count: 2, samples: 0 } } } }
  const view = chainReport(
    data,
    r,
    readReport(''),
    String,
    () => '/test',
    () => true,
    false,
  )
  assert.match(view, /Market share<\/span><strong>0.0%/)
  assert.match(view, /Win rate<\/span><strong>—/)
  assert.match(view, /No relay receives/)
})

test('relay filter uses the activation window and market keeps the full history', () => {
  const d = {
    ...data,
    relay_comparison: { channels: [{ ...pair, forward: { Streamer: { receive: { count: 1 } } } }] },
  }
  const r = channelRows(d, 'b', 'receive', 'relay')[0]
  assert.deepEqual([r.count, r.won], [1, 1])
  assert.equal(channelRows(d, 'b', 'receive', 'all')[0].count, 3)
})

test('an idle relay stays visible at each signing end without a path URL or a win rate', () => {
  const d = {
    ...data,
    paths: [],
    discovered: [],
    relay_comparison: { channels: [{ ...pair, relay_on: '' }], by_chain: { a: {}, b: {} } },
  }
  for (const id of ['a', 'b']) {
    for (const leg of ['receive', 'ack']) {
      for (const scope of ['all', 'relay', 'transfers']) {
        const rows = channelRows(d, id, leg, scope)
        assert.equal(rows.length, 1)
        const [row] = rows
        assert.equal(row.channel, pair[id].channel)
        assert.equal(row.other, pair[row.peer].channel)
        assert.equal(row.relay, true)
        assert.equal(row.p, null)
        const html = chainReport(
          d, { chain: id }, { scope, leg }, String,
          () => assert.fail('no path to link to'), () => true, false,
        )
        assert.match(html, /channel-report-row is-relay/)
        assert.match(html, /Win rate<\/span><strong>—/)
        assert.match(html, leg === 'ack' ? /No ACKs/ : /No receives/)
        assert.doesNotMatch(html, /0 \/ 0|0\.0%|Full coverage|class="pulse"/)
      }
      assert.deepEqual(channelRows(d, id, leg, 'contracts'), [])
    }
  }
})

test('missing feeds, one-sided signing and unrelated contract paths stay distinct', () => {
  const d = {
    ...data,
    paths: [],
    discovered: [data.discovered[1]],
    relay_comparison: { channels: [{ ...pair, measured: false }] },
  }
  assert.equal(channelRows(d, 'a', 'ack', 'all').length, 1)
  assert.deepEqual(channelRows(d, 'a', 'ack', 'relay'), [])
  assert.deepEqual(channelRows(d, 'b', 'receive', 'all').map((r) => r.relay), [true, false])
  const html = chainReport(d, { chain: 'b' }, readReport('scope=relay'), String, String, () => true, false)
  assert.match(html, /No feed/)
  assert.match(html, /Relay · unscored/)
  const [row] = channelRows(data, 'b', 'ack', 'relay')
  assert.equal(row.p, path)
  assert.equal(row.count, 0)
})

test('peer checks show the affected end and local channel first, outside the signing totals', () => {
  const d = {
    ...data,
    relay_comparison: {
      ...data.relay_comparison,
      gaps: [
        {
          chain: 'c', peer: 'b', channel: 'channel-23', remote_channel: 'channel-88',
          client: '07-tendermint-49', reason: 'expired_client', checked_on: '2026-12-21',
        },
        { chain: 'd', peer: 'b', reason: 'no_channel', checked_on: '2026-12-21' },
      ],
    },
  }
  const html = chainReport(d, { chain: 'b' }, readReport('scope=relay'), String, String, () => true, false)
  assert.match(html, /channel-88 ↔ channel-23 · Expired client <bdi>07-tendermint-49<\/bdi> on c/)
  assert.match(html, /Checked 2026-12-21/)
  assert.match(html, /No direct transfer channel found/)
  assert.match(html, /Relay channels · 1/)
  assert.equal(channelRows(d, 'b', 'ack', 'relay').length, 1)
})

test('preview shows all local signing peers, combining parallel channels only once', () => {
  const channels = ['a', 'c', 'd', 'e', 'f', 'a'].map((peer, i) => ({
    a: { chain: peer, channel: 'channel-' + (i + 1) },
    b: { chain: 'b', channel: 'channel-' + (i + 2) },
    measured: true,
  }))
  channels.push({ a: { chain: 'g', channel: 'channel-9' }, b: pair.b, relay_on: 'g' })
  const d = {
    ...data,
    paths: [path, { ...path, source_channel: 'channel-6', destination_channel: 'channel-7' }],
    relay_comparison: { channels },
  }
  const html = chainReport(d, { chain: 'b' }, readReport(''), String, () => '#test', () => true, false)
  const preview = html.split('class="report-lanes"')[1].split('class="scope-caption"')[0]
  assert.equal(preview.match(/class="report-lane is-relay"/g).length, 5)
  assert.match(preview, /2 channels/)
  assert.match(preview, /0 \/ 6/)
  assert.equal(preview.match(/class="pulse"/g).length, 1)
  assert.match(preview, /5 signing peers/)
  assert.equal(html.match(/class="channel-report-row is-relay"/g).length, 6)
})

test('flow links use the destination reader slug and keep remote peers on the dashboard', () => {
  const f = { chain: 'xion-mainnet-1', slug: 'verona' }
  assert.equal(flowURL(f, f.chain, '24h'), '/chains/verona')
  assert.equal(flowURL(f, f.chain, '6h', 'partial'), '/chains/verona?window=6h#chain/xion-mainnet-1/partial')
  assert.equal(flowURL(f, f.chain, '1h', 'peer', 'a/b'), '/chains/verona?window=1h#chain/xion-mainnet-1/peer/a%2Fb')
  assert.equal(flowURL(null, 'remote-1', '24h'), '/#chain/remote-1')
})

test('batch observations separate unavailable positions from zero and never average chain medians', () => {
  const c = {receive:{count:3}, ack:{count:1}, timeouts:1, operations:{
    indexed_legs:0, batches:0, streamer_batches:0, batched_legs:0, timeout_age:{samples:1,p50_ms:1600}
  }}
  assert.equal(operationPanel([{}]), '')
  assert.match(operationPanel([c]), /No transaction positions/)
  c.operations.indexed_legs = 2
  assert.match(operationPanel([c]), /Observed batches<\/span><b>0/)
  assert.match(operationPanel([c]), /Median 1.6s/)
  assert.match(operationPanel([c,c]), /4 of 8 legs located/)
  assert.doesNotMatch(operationPanel([c,c]), /Median/)
})
