import test from 'node:test'
import assert from 'node:assert/strict'
import { channelRows, readReport, reportURL, chainReport, chainLinks } from './web/chain-report.js'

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
