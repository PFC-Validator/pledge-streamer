import test from 'node:test'
import assert from 'node:assert/strict'
import { chainFlow } from './web/visuals.js'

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

test('flow counts only sends touching the selected chain and links each source channel', () => {
  const rows = [
    send('phoenix-1', 'secret-4', 7, 3, 16),
    send('secret-4', 'phoenix-1', 11, 16, 3),
    send('secret-4', 'phoenix-1', 2, 20, 5),
    send('osmosis-1', 'secret-4', 100, 1, 88),
  ]
  const svg = draw(rows)
  assert.match(svg, /← 13<\/b> Inbound/)
  assert.match(svg, /Outbound <b class="gold">7 →/)
  assert.match(svg, /#path\/secret-4\/20/)
  assert.match(svg, /#path\/phoenix-1\/3/)
  assert.doesNotMatch(svg, /osmosis-1/)
  assert.equal(svg.match(/<animateMotion/g).length, 3)
  assert.doesNotMatch(draw(rows, false), /<animateMotion/)
})

test('empty routes and zero volume do not generate moving dots', () => {
  assert.match(draw([]), /No routes/)
  const svg = draw([send('phoenix-1', 'secret-4', 0, 3, 16)])
  assert.doesNotMatch(svg, /animateMotion|NaN/)
  assert.match(svg, /0 →/)
})
