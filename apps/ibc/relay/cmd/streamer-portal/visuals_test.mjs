import test from 'node:test'
import assert from 'node:assert/strict'
import { chainFlow, remoteChains, logo } from './web/visuals.js'

const send = (source, destination, sent, source_channel, destination_channel) => ({
  source,
  destination,
  sent,
  source_channel,
  destination_channel,
})
const draw = (rows, animate = true) =>
  chainFlow(
    'phoenix-1',
    rows,
    (id) => id,
    (p) => '#path/' + p.source + '/' + p.source_channel,
    animate,
  )

test('flow counts only sends touching the selected chain and links grouped routes to the peer filter', () => {
  const rows = [
    send('phoenix-1', 'secret-4', 7, 3, 16),
    send('secret-4', 'phoenix-1', 11, 16, 3),
    send('secret-4', 'phoenix-1', 2, 20, 5),
    send('osmosis-1', 'secret-4', 100, 1, 88),
  ]
  const svg = draw(rows)
  assert.match(svg, /← 13<\/b> Inbound/)
  assert.match(svg, /Outbound <b class="gold">7 →/)
  assert.match(svg, /#chain\/phoenix-1\/peer\/secret-4/)
  assert.match(svg, /#path\/phoenix-1\/3/)
  assert.doesNotMatch(svg, /osmosis-1/)
  assert.equal(svg.match(/<animateMotion/g).length, 2)
  assert.doesNotMatch(draw(rows, false), /<animateMotion/)
})

test('empty routes and zero volume do not generate moving dots', () => {
  assert.match(draw([]), /No routes/)
  const svg = draw([send('phoenix-1', 'secret-4', 0, 3, 16)])
  assert.doesNotMatch(svg, /animateMotion|NaN/)
  assert.match(svg, /0 →/)
})

test('one Hub entry across ports, directions and pages with local logos and separate packet totals', () => {
  const id = 'cosmoshub-4'
  const rows = [
    send(id, 'phoenix-1', 9, 1, 2),
    send('phoenix-1', id, 7, 2, 1),
    { ...send(id, 'phoenix-1', 2, 3, 4), source_port: 'wasm.app', packet_count: 5 },
    send('phoenix-1', 'axelar-dojo-1', 2, 7, 9),
    send('phoenix-1', 'noble-1', 1, 8, 10),
  ]
  const svg = draw(rows)
  assert.equal(svg.match(/Open cosmoshub-4 dashboard/g).length, 1)
  assert.match(svg, /← 14</)
  assert.match(svg, /7 →</)
  assert.doesNotMatch(svg, /Next/)
  assert.match(logo(id), /href="\/logos\/[a-f0-9]+\.png"/)
  assert.doesNotMatch(logo('unknown'), /image/)
  assert.deepEqual(remoteChains([{ chain: 'phoenix-1' }], rows), [
    [id, 21],
    ['axelar-dojo-1', 2],
    ['noble-1', 1],
  ])
  assert.equal(remoteChains([{ chain: 'phoenix-1' }, { chain: id }], rows).length, 2)
})
