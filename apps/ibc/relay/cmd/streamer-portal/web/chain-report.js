import { esc, fmt, logo, tint, icon } from './visuals.js'
import { toggle, totals, percent, results } from './comparison.js'
import { softwareColor } from './software.js'

export function reportURL(slug, state = {}, period = '24h') {
  const q = new URLSearchParams()
  if (period !== '24h') q.set('window', period)
  if (state.scope) q.set('scope', state.scope)
  if (state.leg === 'ack') q.set('leg', 'ack')
  if (['p50_ms', 'p95_ms'].includes(state.sort)) q.set('sort', state.sort)
  return '/chains/' + encodeURIComponent(slug) + (q.size ? '?' + q.toString() : '')
}

// Only reader slugs have server-rendered pages. A remote chain stays on the
// dashboard, and the filter fragment always belongs to the selected chain.
export function flowURL(reader, id, period, filter, peer) {
  const query = period === '24h' ? '' : '?window=' + encodeURIComponent(period)
  const base = reader?.slug ? reportURL(reader.slug, {}, period) : '/' + query
  if (reader?.slug && !filter) return base
  return base + '#chain/' + [id, filter, peer].filter(Boolean).map(encodeURIComponent).join('/')
}

export function readReport(search) {
  const q = new URLSearchParams(search)
  const field = (k, choices, fallback) => (choices.includes(q.get(k)) ? q.get(k) : fallback)
  return {
    period: field('window', ['1h', '6h', '7d'], '24h'),
    scope: field('scope', ['all', 'relay', 'transfers', 'contracts'], ''),
    leg: field('leg', ['ack'], 'receive'),
    sort: field('sort', ['p50_ms', 'p95_ms'], 'count'),
  }
}

export function chainLinks(feeds, name) {
  return `<div class="report-links" role="navigation" aria-label="Chain reports"><b>Chain reports</b>${feeds
    .map((f) => `<a href="${reportURL(f.slug)}">${logo(f.chain)}${name(f.chain)}</a>`)
    .join('')}</div>`
}

export function relayChannels(d, chain) {
  return (d.relay_comparison?.channels || []).filter(
    (c) => [c.a.chain, c.b.chain].includes(chain) && (!c.relay_on || c.relay_on === chain),
  )
}

export function channelRows(d, chain, leg, scope) {
  const wanted = leg === 'receive' ? 'destination' : 'source'
  // Signing scope exists independently of packet history. A missing path has no detail URL.
  const pairs = new Map()
  const rows = new Map()
  for (const pair of scope === 'contracts' ? [] : relayChannels(d, chain)) {
    const [here, there] = pair.a.chain === chain ? [pair.a, pair.b] : [pair.b, pair.a]
    const key = JSON.stringify(['transfer', here.channel, there.chain, 'transfer', there.channel])
    pairs.set(key, pair)
    rows.set(key, {
      p: null,
      peer: there.chain,
      channel: here.channel,
      other: there.channel,
      port: 'transfer',
      otherPort: 'transfer',
      relay: true,
      measured: !!pair.measured,
      count: 0,
      won: 0,
    })
  }
  for (const p of [...d.paths, ...(d.discovered || [])]) {
    const standard = p.source_port === 'transfer' && p.destination_port === 'transfer'
    const contract = [p.source_port, p.destination_port].some((v) => v?.startsWith('wasm.'))
    if ((scope === 'contracts' && !contract) || (['transfers', 'relay'].includes(scope) && !standard))
      continue
    // The channel inventory is bidirectional. Only the selected leg on the local chain earns credit.
    for (const local of ['source', 'destination']) {
      if (p[local] !== chain) continue
      const remote = local === 'source' ? 'destination' : 'source'
      const channel = p[local + '_channel'],
        peer = p[remote],
        other = p[remote + '_channel']
      const port = p[local + '_port'],
        otherPort = p[remote + '_port']
      const key = JSON.stringify([port, channel, peer, otherPort, other])
      const pair = pairs.get(key)
      if (scope === 'relay' && !pair) continue
      const matches = local === wanted
      if (!matches && rows.get(key)?.p) continue
      const eligible =
        scope === 'relay' && pair?.measured && (p.source === pair.a.chain ? pair.forward : pair.reverse)
      const count = matches ? (eligible ? totals(eligible, leg) : p[leg].count) : 0
      const won = matches
        ? (eligible
            ? eligible.Streamer?.[leg].count
            : (p.software || []).find((s) => s.software === 'Streamer')?.[leg].count) || 0
        : 0
      rows.set(key, {
        p,
        peer,
        channel,
        other,
        port,
        otherPort,
        relay: !!pair,
        measured: !!pair?.measured,
        count,
        won,
      })
    }
  }
  return [...rows.values()].sort(
    (a, b) =>
      Number(b.relay) - Number(a.relay) ||
      b.count - a.count ||
      Number(!!b.p) - Number(!!a.p) ||
      a.channel.localeCompare(b.channel, 'en', { numeric: true }),
  )
}

function relayLabel(r) {
  if (!r.relay) return 'Observed only'
  return r.measured ? 'Streamer relay' : 'Relay · unscored'
}

function gauge(id, scope, leg, n) {
  let start = 0
  const arcs = Object.entries(scope)
    .sort((a, b) => b[1][leg].count - a[1][leg].count)
    .map(([software, row]) => {
      const size = n ? (100 * row[leg].count) / n : 0
      if (!size) return ''
      const arc = `<circle cx="64" cy="64" r="53" pathLength="100" stroke="${softwareColor({ software })}" stroke-dasharray="${size} ${100 - size}" stroke-dashoffset="${-start}"/>`
      start += size
      return arc
    })
    .join('')
  return `<div class="report-ring" aria-hidden="true"><svg viewBox="0 0 128 128" fill="none" stroke-width="8"><circle cx="64" cy="64" r="53" stroke="#2c3c50"/><g transform="rotate(-90 64 64)">${arcs}</g><circle cx="64" cy="64" r="62" stroke="var(--accent)" stroke-opacity=".55" stroke-width="2" stroke-dasharray="1 5"/></svg>${logo(id)}</div>`
}

function channelTag(r, className, href) {
  const classes = className + (r.relay ? ' is-relay' : '')
  const attrs = `class="${classes}" data-peer="${esc(r.peer)}"`
  return r.p ? `<a ${attrs} href="${href(r.p)}">` : `<div ${attrs}>`
}

function channelScore(r, leg) {
  if (r.count) return fmt(r.won) + ' / ' + fmt(r.count)
  if (!r.p && !r.measured) return 'No feed'
  return leg === 'ack' ? 'No ACKs' : 'No receives'
}

function lanes(rows, id, name, leg, href) {
  // Aggregate the selected local leg across parallel signing channels.
  // An aggregate must not link to just one of the underlying paths.
  const peers = new Map()
  for (const row of rows) {
    if (!row.relay) continue
    const group = peers.get(row.peer)
    if (!group) {
      peers.set(row.peer, { ...row, size: 1 })
      continue
    }
    group.size++
    group.won += row.won
    group.count += row.count
    group.measured &&= row.measured
    group.p = null
  }
  const chosen = peers.size
    ? [...peers.values()].sort((a, b) => b.count - a.count)
    : rows.slice(0, 3)
  if (!chosen.length) return ''
  return `<div class="report-lanes">
    <div class="lane-label">Streamer wins / total ${rows.length > chosen.length || rows.length > 3 ? '<button class="link" data-action="all-channels">View all ' + fmt(rows.length) + ' channels ↓</button>' : ''}</div>
    ${chosen
      .map(
        (r) => `${channelTag(r, 'report-lane', href)}
       <span>${name(id)}<small>${r.size > 1 ? fmt(r.size) + ' channels' : esc(r.channel)}</small></span>
       <svg class="lane-stream" viewBox="0 0 160 36" preserveAspectRatio="none" aria-hidden="true">
       ${[-1, 0, 1].map((i) => `<path d="M0 18 C50 ${18 + 22 * i} 110 ${18 - 22 * i} 160 18" />`).join('')}
       ${r.count ? '<path class="pulse" d="M160 18 C110 18 50 18 0 18"/>' : ''}</svg>
       <span class="lane-peer">${logo(r.peer)}<span>${name(r.peer)}<small>${r.size > 1 ? 'Combined' : esc(r.other)}</small></span></span>
       <span class="lane-count">${channelScore(r, leg)}<small>${relayLabel(r)}</small></span>
     ${r.p ? '</a>' : '</div>'}`,
      )
      .join('')}
     <small>${leg === 'receive' ? 'Packets received on ' : 'ACKs returned to '}${name(id)} · ${peers.size ? fmt(peers.size) + (peers.size === 1 ? ' signing peer' : ' signing peers') : 'Lines show direction'}</small>
   </div>`
}

function portLabel({ port, otherPort }) {
  const kind = (port) => (port.startsWith('wasm.') ? 'contract' : port)
  return esc(kind(port)) + ' ↔ ' + esc(kind(otherPort))
}

function channelList(rows, leg, scope, name, href) {
  if (!rows.length) return ''
  const title = {
    all: 'All channels',
    relay: 'Relay channels',
    transfers: 'Transfer channels',
    contracts: 'Contract channels',
  }[scope]
  const item = (r) => `${channelTag(r, 'channel-report-row', href)}
    <span>${logo(r.peer)}${name(r.peer)}</span>
    <span>${esc(r.channel)} ↔ ${esc(r.other)}<small><b>${relayLabel(r)}</b> · ${portLabel(r)}${r.p ? (r.p.coverage === 'partial' ? ' · Partial coverage' : ' · Full coverage') : ''}</small></span>
    <span>${channelScore(r, leg)}<small>${percent(r.won, r.count)}</small></span>
    ${r.p ? icon('chev') + '</a>' : '</div>'}`
  return `<div class="panel report-details"><div class="heading"><h2>${title} · ${fmt(rows.length)}</h2><small>Streamer wins / ${leg === 'ack' ? 'ACKs' : 'receives'}</small></div>
    <div class="channel-inventory" tabindex="0" role="region" aria-label="${title}">${rows.map(item).join('')}</div></div>`
}

function coverageGaps(d, chain, name) {
  const peers = new Map()
  const dates = new Set()
  for (const gap of d.relay_comparison?.gaps || []) {
    if (gap.chain !== chain && gap.peer !== chain) continue
    dates.add(gap.checked_on)
    const local = gap.chain === chain
    const peer = local ? gap.peer : gap.chain
    if (!peers.has(peer)) peers.set(peer, [])
    const channels = local ? [gap.channel, gap.remote_channel] : [gap.remote_channel, gap.channel]
    const reason =
      gap.reason === 'no_channel'
        ? 'No direct transfer channel found'
        : `${channels.map(esc).join(' ↔ ')} · Expired client <bdi>${esc(gap.client)}</bdi> on ${name(gap.chain)}`
    peers.get(peer).push(`<span>${reason}</span>`)
  }
  if (!peers.size) return ''
  const checked = [...dates].sort().map(esc).join(' · ')
  return `<section class="panel relay-gaps"><div class="heading"><h2>Peers without a relay</h2><small>Checked ${checked}</small></div>
    ${[...peers].map(([peer, reasons]) => `<div class="relay-gap"><b>${logo(peer)}${name(peer)}</b><div>${reasons.join('')}</div></div>`).join('')}</section>`
}

function shareFigures(market, local, leg, id, configured) {
  const observed = totals(market, leg),
    relayed = totals(local || {}, leg)
  const wins = (s) => s?.Streamer?.[leg].count || 0
  const amount = (s, n) => fmt(wins(s)) + ' of ' + fmt(n)
  const label = leg === 'ack' ? 'ACKs' : 'receives'
  const reason = !configured ? 'No relay channels' : !local ? 'No measured channels' : 'No relay ' + label
  return `<div class="report-share">${gauge(id, market, leg, observed)}
    <div class="report-rates">
     <div><span>Market share</span><strong>${percent(wins(market), observed)}</strong>
      <p>${observed ? amount(market, observed) + ' observed ' + label : 'No observed ' + label}</p></div>
     <div><span>Win rate</span><strong>${percent(wins(local), relayed)}</strong>
      <p>${relayed ? amount(local, relayed) + ' on relay channels' : reason}</p></div>
    </div>
  </div>`
}

export function chainReport(d, r, state, name, href, fresh, paused) {
  const id = r.chain,
    leg = state.leg
  const local = d.relay_comparison?.by_chain?.[id]
  const scopeName = state.scope || 'all'
  const market = r.market || {}
  const scopes = { all: market, relay: local, contracts: r.contracts, transfers: r.transfers }
  const scope = scopes[scopeName]
  const channels = relayChannels(d, id)
  const unscored = channels.filter((c) => !c.measured)
  const rows = channelRows(d, id, leg, scopeName)
  const n = totals(scope || {}, leg)
  const received = leg === 'receive'
  const feed = d.feeds.find((f) => f.chain === id)
  const stale =
    !fresh(id) || channels.some((c) => c.measured && !fresh(c.a.chain === id ? c.b.chain : c.a.chain))
  const warnings = []
  if (stale) warnings.push('Reader unavailable or behind. Showing the last observations.')
  if (d.truncated || d.storage_error || feed?.gaps || feed?.rejected)
    warnings.push('Packet history may be incomplete.')
  if (feed?.discovery_status === 'unsupported')
    warnings.push('This reader does not support route discovery. Only configured paths can be counted.')
  else if (
    d.discovery_truncated ||
    feed?.discovery_gaps ||
    feed?.discovery_rejected ||
    !['empty', 'fresh'].includes(feed?.discovery_status)
  )
    warnings.push('Discovery coverage is incomplete. Counts include only observed packets.')
  if (!channels.length) warnings.push('No Streamer relay channels configured on ' + name(id) + '.')
  for (const c of unscored) {
    const [a, b] = c.a.chain === id ? [c.a, c.b] : [c.b, c.a]
    warnings.push(
      esc(a.channel) +
        ' ↔ ' +
        name(b.chain) +
        ' ' +
        esc(b.channel) +
        ' is configured but lacks a matched packet feed.',
    )
  }
  const summary = `<div class="report-hero">
      ${shareFigures(market, local, leg, id, channels.length)}
      ${lanes(rows, id, name, leg, href)}
     </div>`
  const labels = {
    all: 'All channels',
    relay: 'Relay (' + fmt(channels.length) + ')',
    transfers: 'Transfers',
    contracts: 'Contracts',
  }
  const detail = {
    all: 'Observed ports and configured relay channels, including idle channels.',
    relay: 'Configured channels. Win rates use measured packets since activation.',
    transfers: 'Transfer ports on both ends, including transfers that invoke contracts.',
    contracts: 'A wasm port at either end.',
  }
  return `<section class="panel comparison chain-report ${stale || paused ? 'still' : ''}" style="--accent:${tint(id)}" aria-label="Chain performance">
    <div class="report-controls">${toggle('report-scope', scopeName, labels)}
    ${toggle('compare-leg', leg, { receive: 'Receives', ack: 'ACKs' })}</div>
    ${warnings.length ? `<p class="compare-warning">${warnings.join(' ')}</p>` : ''}
    ${summary}
    <div class="scope-caption"><b>${labels[scopeName]} · ${fmt(n)} ${received ? 'receives' : 'ACKs'}</b> ${detail[scopeName]}</div>
    ${n ? results(scope, leg, state.sort, { packets: scopeName === 'contracts' || scopeName === 'all' }) : '<p class="blank">No measured ' + (received ? 'receives' : 'ACKs') + ' for this filter.</p>'}
    <div class="compare-notes">
    <p>${received ? 'Send to receive on ' : 'ACK write to acknowledgement on '}${name(id)}. Market share covers all observed channels. Win rate covers measured Streamer relay channels, from activation, including packets we did not attempt. Channel filters change the breakdown below the rates.</p>
    <p>Memos identify software. Unknown stays in the total. Median times use different packets, with the busiest timed alternative as the comparison.</p>
    <button class="link" data-action="method">How we measure</button>
    <button class="link report-motion" data-action="motion">${paused ? 'Resume' : 'Pause'} animation</button></div>
    </section>${channelList(rows, leg, scopeName, name, href)}${scopeName === 'contracts' ? '' : coverageGaps(d, id, name)}`
}

// Positions are local to a block and a chain. Only the server groups them.
// Summing per-chain results keeps the overview independent of packet pagination.
export function operationPanel(chains) {
  const rows = chains.filter(c => c.operations)
  if (!rows.length) return ''
  const sum = fn => rows.reduce((n, c) => n + fn(c), 0)
  const indexed = sum(c => c.operations.indexed_legs)
  const legs = sum(c => c.receive.count + c.ack.count)
  const batches = sum(c => c.operations.batches)
  const batched = sum(c => c.operations.batched_legs)
  const streamer = sum(c => c.operations.streamer_batches)
  const timeouts = sum(c => c.timeouts)
  const age = rows.length === 1 ? rows[0].operations.timeout_age : null
  const timed = sum(c => c.operations.timeout_age.samples)
  const block = (label, value, note) => `<div><span>${label}</span><b>${value}</b><small>${note}</small></div>`
  return `<section class="panel box operations"><h2>Batches and timeouts</h2>
    <div class="op-grid">
      ${block('Observed batches', indexed ? fmt(batches) : '—', indexed ? fmt(batched) + ' receives and ACKs grouped' : 'No transaction positions')}
      ${block('Streamer batches', indexed ? fmt(streamer) : '—', 'All grouped legs attributed to Streamer')}
      ${block('Transaction coverage', legs ? percent(indexed, legs) : '—', fmt(indexed) + ' of ' + fmt(legs) + ' legs located')}
      ${block('Timeouts', fmt(timeouts), age?.samples ? 'Median ' + fmt(age.p50_ms / 1000) + 's from send · ' + fmt(timed) + ' timed' : fmt(timed) + ' with a known send time')}
    </div>
    <small>Each batch is one committed transaction with at least two observed receives or ACKs. Missing positions can hide batches. Timeouts cover all operators on the sending chain.</small>
  </section>`
}
