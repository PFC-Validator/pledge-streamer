import test from 'node:test'
import assert from 'node:assert/strict'
import { orbit, chainFlow, remoteChains, logo } from './web/visuals.js'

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

test('signing peers stay visible on every page without inventing activity, routes or counts', () => {
  const peers = new Map([['secret-4', true], ['a', true], ['b', true], ['c', true], ['d', false]])
  const paths = [
    send('a', 'hub', 3, 1, 2),
    send('a', 'hub', 4, 4, 5),
    ...['x', 'y', 'z', 'w'].map((peer, n) => send('hub', peer, 100, n, n + 10)),
  ]
  const map = (rows, page) => chainFlow('hub', rows, String, () => '#route', true, page, peers)
  const idle = map([], 0)
  assert.equal(idle.match(/class="idle-lane"/g).length, 5)
  assert.match(idle, /No matched feed/)
  assert.match(idle, /No packets seen/)
  assert.doesNotMatch(idle, /animateMotion|#route|NaN|undefined|Next/)
  assert.match(idle, /← 0<\/b> Inbound/)
  for (const page of [0, 1]) {
    const view = map(paths, page)
    assert.equal(view.match(/class="flow-peer is-signing"/g).length, 5)
    assert.equal(view.match(/class="idle-lane"/g).length, 4)
    assert.equal(view.match(/Open secret-4 dashboard/g).length, 1)
    assert.equal(view.match(/Open a dashboard/g).length, 1)
    assert.match(view, /← 7<\/b> Inbound/)
    assert.match(view, /400 →<\/b>/)
    assert.match(view, /#chain\/hub\/peer\/a/)
    assert.equal(view.match(/<animateMotion/g).length, page ? 2 : 4)
  }
})

test('the outermost lanes still touch the hub with six signing peers and three other links', () => {
  const rows = Array.from({ length: 9 }, (_, i) => send('hub', 'peer' + i, 1, i, i + 1))
  const signing = new Map(rows.slice(0, 6).map((r) => [r.destination, true]))
  const html = chainFlow('hub', rows, String, () => '#path', false, 0, signing)
  const mid = Number(html.match(/viewBox="0 0 374 (\d+)"/)[1]) / 2
  const origins = [...html.matchAll(/M67 ([\d.]+) C162/g)]
  assert.ok(origins.length >= 9)
  for (const [, y] of origins) assert.ok(Math.abs(Number(y) - mid) < 33)
})

test('overview connects idle signing pairs once without faking observed traffic or masking routes', () => {
  const ids = ['hub', 'secret', 'xion-mainnet-1']
  const channels = [
    { a: {chain: 'hub'}, b: {chain: 'secret'} },
    { a: {chain: 'secret'}, b: {chain: 'hub'} },
    { a: {chain: 'hub'}, b: {chain: 'xion-mainnet-1'}, relay_on: 'xion-mainnet-1' },
  ]
  const paths = [send('hub', 'secret', 3, 1, 2), send('secret', 'hub', 1, 2, 1)]
  const html = orbit(ids.map(chain => ({ chain })), paths, 2, String,
    p => '#path/' + p.source_channel, true, (id, filter, peer) =>
      ['/chains', id === 'xion-mainnet-1' ? 'verona' : id, filter, peer].filter(Boolean).join('/'), channels)
  assert.match(html, /href="\/chains\/verona"/)
  assert.match(html, /href="\/chains\/verona\/signing\/hub"/)
  assert.equal(html.match(/class="connection idle"/g).length, 1)
  assert.equal(html.match(/<animateMotion/g).length, 2)
  assert.match(html, /href="#path\/1"/)
  assert.match(html, /href="#path\/2"/)
  assert.match(html, /aria-label="2 packet routes/)
  assert.doesNotMatch(html, /NaN|undefined/)
  const idle = orbit(ids.map(chain => ({ chain })), [], 0, String, () => '#bad', true, undefined, channels)
  assert.equal(idle.match(/class="connection idle"/g).length, 2)
  assert.doesNotMatch(idle, /animateMotion|#bad/)
})

test('multiple directional routes use the right reader and peer while the single reverse keeps its channel', () => {
  const paths = [send('a', 'b', 5, 1, 2), send('b', 'a', 1, 2, 1), send('a', 'b', 3, 3, 4)]
  const html = orbit([{chain: 'a'}, {chain: 'b'}], paths, 3, String, p => '#path/' + p.source_channel)
  assert.match(html, /href="#chain\/a\/peer\/b" aria-label="a → b · 8 packets/)
  assert.match(html, /href="#path\/2"/)
  assert.doesNotMatch(html, /#path\/[13]/)
})
