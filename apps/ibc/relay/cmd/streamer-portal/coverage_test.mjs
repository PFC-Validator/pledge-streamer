import test from 'node:test'
import assert from 'node:assert/strict'
import {
  routeID,
  countAt,
  channels,
  matches,
  routeTotals,
  routeList,
  observedPanel,
} from './web/coverage.js'
import { chainFlow, orbit, esc } from './web/visuals.js'

const row = {
  source: 'osmosis-1',
  destination: 'unknown',
  source_channel: 'channel-4',
  destination_channel: 'channel-6',
  source_port: 'transfer',
  destination_port: 'transfer',
  coverage: 'partial',
  observed_on: ['osmosis-1'],
  packet_count: 7,
  sent: 5,
  timeouts: 0,
  receive: { count: 0 },
  ack: { count: 4 },
  roundtrip: { count: 4, samples: 4, p50_ms: 3131 },
}
const inbound = {
  ...row,
  source: 'unknown',
  destination: 'osmosis-1',
  source_channel: 'channel-6',
  destination_channel: 'channel-4',
  sent: 0,
  receive: { count: 7 },
  ack: { count: 0 },
  roundtrip: { count: 0 },
}
const full = { ...row, coverage: 'full', destination: 'phoenix-1', source_channel: 'channel-255' }

test('coverage keeps unknown counts distinct from observed zero and counts inbound packets once', () => {
  assert.equal(countAt(row, 'receive'), null)
  assert.equal(countAt(row, 'timeouts'), 0)
  assert.equal(countAt(row, 'ack'), 4)
  assert.equal(countAt(inbound, 'packet_count'), 7)
  assert.equal(countAt(inbound, 'receive'), 7)
  for (const field of ['sent', 'ack', 'roundtrip', 'timeouts'])
    assert.equal(countAt(inbound, field), null)
  assert.equal(countAt(full, 'receive'), 0)
  assert.deepEqual(routeTotals([row, inbound, full]), { all: 3, full: 1, partial: 2 })
})
test('route details give local round-trip timing and link only monitored readers', () => {
  const html = observedPanel(
    row,
    esc,
    (l, v) => l + ' ' + v,
    () => 'stale',
  )
  assert.match(html, /href="#chain\/osmosis-1"/)
  assert.doesNotMatch(html, /href="#chain\/unknown"/)
  assert.match(html, /Reader · stale/)
  assert.match(html, /3.13 s P50/)
  assert.match(html, /No reader coverage/)
  assert.match(html, /CC BY 4.0/)
})
test('route keys include escaped ports and support chain, channel and port searches', () => {
  const other = { ...row, source_port: 'wasm.<a>#' }
  assert.notEqual(routeID(row), routeID(other))
  assert.doesNotMatch(routeID(other), /[#<>]/)
  assert.match(channels(other), /wasm\.&lt;a&gt;#/)
  for (const text of ['WASM', 'channel-6', 'osmosis']) assert.ok(matches(other, 'partial', text, esc))
  assert.ok(!matches(row, 'full', '', esc))
})
test('discovery pagination keeps every route accessible and limits drawn lanes', () => {
  const rows = Array.from({ length: 100 }, (_, i) => ({ ...row, source_channel: 'channel-' + i }))
  const opts = {
    metric: 'p50_ms',
    buttons: () => '',
    href: routeID,
    name: esc,
    pair: () => '',
    toggle: '',
  }
  const table = routeList(
    rows,
    { filter: 'partial', search: '', page: 8, sort: 'packet_count', direction: -1 },
    opts,
  )
  assert.equal(table.match(/<tr>/g).length, 5)
  assert.match(table, /channel-99/)
  const map = chainFlow('osmosis-1', rows, esc, routeID, false, 33)
  assert.match(map, /channel-99/)
  assert.doesNotMatch(map, /animateMotion/)
  assert.match(map, /stroke-dasharray="5 4"/)
  assert.equal(map.match(/class="lane"/g).length, 1)
})
test('overview groups each reader’s external channels, keeps configured links, and respects paused motion', () => {
  const map = orbit(
    [{ chain: 'osmosis-1' }, { chain: 'phoenix-1' }],
    [row, inbound, full],
    3,
    esc,
    routeID,
    false,
  )
  assert.match(map, /href="#chain\/osmosis-1\/partial"/)
  assert.match(map, /2 partial routes/)
  assert.match(map, /channel-255/)
  assert.doesNotMatch(map, /animateMotion|NaN/)
})
