import test from 'node:test'
import assert from 'node:assert/strict'
import { compareRows, relayBoard, pathBoard, compareLink } from './web/comparison.js'

const stats = (count, p50_ms = null, p95_ms = null) => ({
  count,
  samples: p50_ms == null ? 0 : count,
  p50_ms,
  p95_ms,
})
const both = {
  Streamer: { receive: stats(4, 1200, 3100), ack: stats(1, 800, 800) },
  Hermes: { receive: stats(1, 1000, 1000), ack: stats(5, 900, 1700) },
  Unknown: { receive: stats(2), ack: stats(0) },
}
const a = { chain: 'a', channel: 'channel-1' }
const b = { chain: 'b', channel: 'channel-2' }
const d = {
  relay_comparison: { all: both, channels: [{ a, b, measured: true, both, forward: both, reverse: {} }] },
}
const state = { pair: 'all', direction: 'both', leg: 'receive', sort: 'count' }
const render = (s, data = d, fresh = true) =>
  relayBoard(
    data,
    { ...state, ...s },
    (x) => x,
    () => fresh,
  )

test('unidentified packets stay in the denominator and missing timings sort last', () => {
  assert.match(compareLink(d.relay_comparison), /4 of 7 transfers/)
  assert.match(render({}), /200 ms slower/)
  assert.match(render({ leg: 'ack' }), /1 of 6 ACKs/)
  assert.match(render({ leg: 'ack' }), /100 ms faster/)
  assert.deepEqual(
    compareRows(both, 'receive', 'count').map((r) => r.software),
    ['Streamer', 'Unknown', 'Hermes'],
  )
  assert.deepEqual(
    compareRows(both, 'receive', 'p50_ms').map((r) => r.software),
    ['Hermes', 'Streamer', 'Unknown'],
  )
  assert.match(render({}, d, false), /stale/)
})

test('quiet, unavailable and absent profiles remain distinct', () => {
  const pair = 'a/channel-1/b/channel-2'
  assert.match(render({ pair, direction: 'reverse' }), /No receives observed/)
  const gap = structuredClone(d)
  gap.relay_comparison.channels[0].measured = false
  assert.match(render({ pair }, gap), /Excluded from measured totals/)
  assert.equal(render({}, {}), '')
  assert.equal(compareLink(null), '')
})

test('path includes signerless legs without inventing latency or changing API data', () => {
  const path = {
    receive: stats(10),
    software: Object.entries(both).map(([software, v]) => ({ software, ...v })),
  }
  const html = pathBoard(path, state, true)
  assert.match(html, /4 of 10 transfers/)
  assert.match(html, /50.0%/)
  assert.equal(both.Unknown.receive.count, 2)
  assert.doesNotMatch(html, /NaN|undefined/)
})
