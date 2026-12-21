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
  assert.deepEqual(channelRows(data, 'a', 'receive', 'contracts'), [])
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
    { chain: 'b', contracts },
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
