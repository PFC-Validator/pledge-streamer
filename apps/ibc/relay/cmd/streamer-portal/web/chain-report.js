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

export function readReport(search) {
  const q = new URLSearchParams(search)
  const field = (k, choices, fallback) => (choices.includes(q.get(k)) ? q.get(k) : fallback)
  return {
    period: field('window', ['1h', '6h', '7d'], '24h'),
    scope: field('scope', ['relay', 'transfers', 'contracts'], ''),
    leg: field('leg', ['ack'], 'receive'),
    sort: field('sort', ['p50_ms', 'p95_ms'], 'count'),
  }
}

export function chainLinks(feeds, name) {
  return `<div class="report-links" role="navigation" aria-label="Chain reports"><b>Chain reports</b>${feeds
    .map((f) => `<a href="${reportURL(f.slug)}">${logo(f.chain)}${name(f.chain)}</a>`)
    .join('')}</div>`
}

export function channelRows(d, chain, leg, scope) {
  const local = leg === 'receive' ? 'destination' : 'source'
  const remote = leg === 'receive' ? 'source' : 'destination'
  const pairs = (d.relay_comparison?.channels || []).filter(
    (c) => [c.a.chain, c.b.chain].includes(chain) && (!c.relay_on || c.relay_on === chain),
  )
  const rows = []
  for (const p of [...d.paths, ...(d.discovered || [])]) {
    if (p[local] !== chain) continue
    const standard = p.source_port === 'transfer' && p.destination_port === 'transfer'
    const contract = [p.source_port, p.destination_port].some((v) => v?.startsWith('wasm.'))
    if (scope === 'contracts' ? !contract : !standard) continue
    const channel = p[local + '_channel'],
      peer = p[remote],
      other = p[remote + '_channel']
    const relay =
      standard &&
      pairs.some((c) => {
        const [here, there] = c.a.chain === chain ? [c.a, c.b] : [c.b, c.a]
        return here.channel === channel && there.chain === peer && there.channel === other && c.measured
      })
    if (scope === 'relay' && !relay) continue
    const count = p[leg].count
    if (!count && !relay && p.coverage === 'partial' && !p.observed_on?.includes(chain)) continue
    const won = (p.software || []).find((s) => s.software === 'Streamer')?.[leg].count || 0
    rows.push({ p, peer, channel, other, relay, count, won })
  }
  return rows.sort(
    (a, b) => Number(b.relay) - Number(a.relay) || b.count - a.count || a.channel.localeCompare(b.channel),
  )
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

function lanes(rows, id, name, leg, href) {
  const chosen = rows.slice(0, 3)
  if (!chosen.length) return ''
  return `<div class="report-lanes">
    <div class="lane-label">Channels · Streamer wins / total${rows.length > 3 ? ' · showing 3 of ' + fmt(rows.length) : ''}</div>
    ${chosen
      .map(
        (r) => `<a class="report-lane" href="${href(r.p)}">
       <span>${name(id)}<small>${esc(r.channel)}</small></span>
       <svg class="lane-stream" viewBox="0 0 160 36" preserveAspectRatio="none" aria-hidden="true">
       ${[-1, 0, 1].map((i) => `<path d="M0 18 C50 ${18 + 22 * i} 110 ${18 - 22 * i} 160 18" />`).join('')}
       ${r.count ? '<path class="pulse" d="M160 18 C110 18 50 18 0 18"/>' : ''}</svg>
       <span class="lane-peer">${logo(r.peer)}<span>${name(r.peer)}<small>${esc(r.other)}</small></span></span>
       <span class="lane-count">${fmt(r.won)} / ${fmt(r.count)}<small>${r.relay ? 'Relay channel' : 'Observed only'}</small></span>
     </a>`,
      )
      .join('')}
     <small>${leg === 'receive' ? 'Packets received on ' : 'ACKs returned to '}${name(id)} · Lines show direction</small>
   </div>`
}

function portLabel(p, leg) {
  const kind = (port) => (port.startsWith('wasm.') ? 'contract' : port)
  const local = leg === 'receive' ? p.destination_port : p.source_port
  const remote = leg === 'receive' ? p.source_port : p.destination_port
  return esc(kind(local)) + ' ↔ ' + esc(kind(remote))
}

function channelList(rows, leg, scope, name, href) {
  if (!rows.length || (scope === 'relay' && rows.length <= 3)) return ''
  const first = rows.slice(0, 8)
  const item = (r) => `<a href="${href(r.p)}" class="channel-report-row">
     <span>${logo(r.peer)}${name(r.peer)}</span>
     <span>${esc(r.channel)} ↔ ${esc(r.other)}<small>${r.relay ? 'Relay channel' : 'Observed only'} · ${scope === 'contracts' ? portLabel(r.p, leg) + ' · ' : ''}${r.p.coverage === 'partial' ? 'Partial' : 'Full'} coverage</small></span>
     <span>${fmt(r.won)} / ${fmt(r.count)}<small>${percent(r.won, r.count)}</small></span>
     ${icon('chev')}</a>`
  return `<div class="panel report-details"><div class="heading"><h2>${scope === 'contracts' ? 'Contract' : 'Transfer'} channels</h2><small>Streamer wins / ${leg === 'ack' ? 'ACKs' : 'receives'}</small></div>
    ${first.map(item).join('')}
    ${rows.length > 8 ? `<details id="more-channels"><summary>Show ${fmt(rows.length - 8)} more channels</summary>${rows.slice(8).map(item).join('')}</details>` : ''}</div>`
}

export function chainReport(d, r, state, name, href, fresh, paused) {
  const id = r.chain,
    leg = state.leg
  const local = d.relay_comparison?.by_chain?.[id]
  const scopeName = state.scope || (local ? 'relay' : 'transfers')
  const scope = scopeName === 'relay' ? local : scopeName === 'contracts' ? r.contracts : r.transfers
  const channels = (d.relay_comparison?.channels || []).filter(
    (c) => [c.a.chain, c.b.chain].includes(id) && (!c.relay_on || c.relay_on === id),
  )
  const unscored = channels.filter((c) => !c.measured)
  const rows = channelRows(d, id, leg, scopeName)
  const n = totals(scope || {}, leg),
    won = scope?.Streamer?.[leg].count || 0
  const contracts = scopeName === 'contracts'
  const received = leg === 'receive'
  const label = received
    ? contracts
      ? 'contract packets received'
      : 'transfers received'
    : 'ACKs returned'
  const feed = d.feeds.find((f) => f.chain === id)
  const stale = !fresh(id) || (scopeName === 'relay' && rows.some((r) => !fresh(r.peer)))
  const warnings = []
  if (stale) warnings.push('Reader unavailable or behind. Showing the last observations.')
  if (d.truncated || d.storage_error || feed?.gaps || feed?.rejected)
    warnings.push('Packet history may be incomplete.')
  if (scopeName !== 'relay' && feed?.discovery_status === 'unsupported')
    warnings.push('This reader does not support route discovery. Only configured paths can be counted.')
  else if (
    scopeName !== 'relay' &&
    (d.discovery_truncated ||
      feed?.discovery_gaps ||
      feed?.discovery_rejected ||
      !['empty', 'fresh'].includes(feed?.discovery_status))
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
  const summary = scope
    ? `<div class="report-hero">
      <div class="report-share">${gauge(id, scope, leg, n)}
      <div><span>Streamer share · ${contracts ? 'contract ports' : scopeName === 'relay' ? 'relay channels' : 'transfer ports'}</span><strong>${percent(won, n)}</strong><p>${n ? fmt(won) + ' of ' + fmt(n) + ' ' + label : 'No ' + label + ' in this window'}</p></div></div>
      ${lanes(rows, id, name, leg, href)}
     </div>`
    : ''
  const alternative =
    scopeName === 'relay'
      ? 'Configured endpoints only.'
      : 'All observed channels can have different traffic mixes.'
  return `<section class="panel comparison chain-report ${stale || paused ? 'still' : ''}" style="--accent:${tint(id)}" aria-label="Chain performance">
    <div class="report-controls">${toggle('report-scope', scopeName, { relay: 'Relay channels', transfers: 'Transfer ports', contracts: 'Contract ports' })}
    ${toggle('compare-leg', leg, { receive: 'Receives', ack: 'ACKs' })}</div>
    ${warnings.length ? `<p class="compare-warning">${warnings.join(' ')}</p>` : ''}
    ${summary}
    ${n ? results(scope, leg, state.sort, { contracts }) : ''}
    <div class="compare-notes">
    <p>${received ? 'Send to receive on ' : 'ACK write to acknowledgement on '}${name(id)}. ${alternative} ${contracts ? 'Includes packets with a wasm port at either end.' : 'Transfer ports on both ends, including transfers that invoke contracts.'}</p>
    <p>Memos identify software. Unknown stays in the total. Median times use different packets, with the busiest timed alternative as the comparison.</p>
    <button class="link" data-action="method">How we measure</button>
    <button class="link report-motion" data-action="motion">${paused ? 'Resume' : 'Pause'} animation</button></div>
    </section>${channelList(rows, leg, scopeName, name, href)}`
}
