import { logo, esc, fmt, clock, dur, labels, legs } from './visuals.js'

// Port and channel pairs are both required. Multiple remote networks may
// legitimately have the same channel number or no mapped chain name yet.
const fields = [
  'source',
  'destination',
  'source_channel',
  'destination_channel',
  'source_port',
  'destination_port',
]
export const routeID = (p) => fields.map((k) => encodeURIComponent(p[k])).join('/')
export const partial = (p) => p.coverage === 'partial'
export const observed = (p, chain) => !partial(p) || p.observed_on?.includes(chain)
export function countAt(p, field) {
  if (field === 'packet_count') return p.packet_count
  if (!observed(p, field === 'receive' ? p.destination : p.source)) return null
  return p[field]?.count ?? p[field]
}
export function routeTotals(rows) {
  const one = rows.filter(partial).length
  return { all: rows.length, full: rows.length - one, partial: one }
}
export function badge(p) {
  const one = partial(p)
  return `<span class="coverage ${one ? 'partial' : 'full'}">${one ? 'Partial' : 'Full'}</span>`
}
export function channels(p) {
  const end = (side) => {
    const port = p[side + '_port']
    return (port && port !== 'transfer' ? esc(port) + '/' : '') + esc(p[side + '_channel'])
  }
  return end('source') + ' → ' + end('destination')
}
export function matches(p, filter, query, name) {
  if (filter !== 'all' && filter !== (partial(p) ? 'partial' : 'full')) return false
  if (!query) return true
  const text = [...fields.map((k) => p[k]), name(p.source), name(p.destination)].join(' ').toLowerCase()
  return text.includes(query.trim().toLowerCase())
}

export function observedPanel(p, name, step, status) {
  const endpoint = (side) => {
    const id = p[side],
      monitored = observed(p, id)
    const health = monitored ? status(id) : ''
    const title =
      id !== 'unknown' ? `<a href="#chain/${encodeURIComponent(id)}" class="link">${name(id)}</a>` : name(id)
    return `<div class="endpoint"><small>${side === 'source' ? 'Source' : 'Destination'}</small>
      <h2 class="coin">${logo(id)}${title}</h2><div>${esc(id === 'unknown' ? 'Chain ID unavailable' : id)}</div>
      <div class="muted">${esc(p[side + '_port'])}/${esc(p[side + '_channel'])}</div>
      <p class="${health === 'fresh' ? 'mint' : 'gold'}">${monitored ? 'Reader · ' + esc(health) : 'No reader coverage'}</p></div>`
  }
  const leg = (l, i) => {
    const value = countAt(p, l)
    const timing = p[l]
    return step(
      labels[i],
      value == null
        ? '—'
        : fmt(value) +
            (timing.samples
              ? `<br><small>${fmt(timing.samples)} timed · ${dur(timing.p50_ms)} P50</small>`
              : '<br><small>No matched timing</small>'),
    )
  }
  return `<div class="hero observed-detail"><section class="panel box"><h2>Route coverage</h2>
    <div class="endpoint-pair">${endpoint('source')}${endpoint('destination')}</div>
    ${step('Packets seen', fmt(p.packet_count))}${step('Last observation', p.last_seen_ms ? clock(p.last_seen_ms, true) : '—')}
    <p>Events observed on ${p.observed_on.map(name).join(' and ')}. ${partial(p) ? 'A dash marks events outside reader coverage. Timing requires both matching observations.' : 'Both ends have readers. Counts include only observed events.'}</p>
    ${p.estimated_packets ? '<p>' + fmt(p.estimated_packets) + ' packets include a reconstructed commit time and are excluded from latency.</p>' : ''}
    <p>Wallets are credited on the side that executed each receive or acknowledgement. Packet recovery requires a configured route.</p><small>${attribution}</small>
    </section><section class="panel box"><h2>Packet observations</h2>${step('Sent', fmt(countAt(p, 'sent')))}${legs.map(leg).join('')}${step('Timeouts', fmt(countAt(p, 'timeouts')))}</section></div>`
}

const attribution =
  '<a class="link" href="https://github.com/cosmos/chain-registry/tree/1272e2600e84517771b3b64b3e8e6b1599e1a8a8">Logos and channel labels from Cosmos Chain Registry</a> (<a class="link" href="https://creativecommons.org/licenses/by/4.0/">CC BY 4.0</a>). Remote identities are estimates.'
export function routeList(rows, state, { metric, buttons, href, name, pair, toggle }) {
  const totals = routeTotals(rows)
  const { sort, direction, filter, search } = state
  const units = { p50_ms: 'P50', p95_ms: 'P95', mean_ms: 'Avg' }[metric]
  const headings = {
    packet_count: 'Packets',
    active_relayers: 'Relayers',
    sent: 'Sends',
    receive: 'Receives',
    ack: 'Acks',
    'receive.time': 'Receive ' + units,
    'ack.time': 'Ack ' + units,
    'roundtrip.time': 'Trip ' + units,
    last_seen_ms: 'Last event',
  }
  const value = (p, k) =>
    k === 'active_relayers' ? p.active_relayers || null : k.endsWith('.time') ? p[k.split('.')[0]][metric] : k === 'last_seen_ms' ? p[k] || null : countAt(p, k)
  const sorted = rows
    .filter((p) => matches(p, filter, search, name))
    .sort((a, b) => {
      const x = value(a, sort),
        y = value(b, sort)
      return x == null ? Number(y != null) : y == null ? -1 : (x - y) * direction
    })
  const pages = Math.max(1, Math.ceil(sorted.length / 12))
  const page = Math.max(0, Math.min(state.page, pages - 1))
  const columns = Object.keys(headings)
  const pct = Math.max(1, ...sorted.map((p) => p.packet_count || 0))
  function cell(p, k) {
    const n = value(p, k)
    if (k === 'active_relayers' && n == null) return '—'
    if (k === 'last_seen_ms') return n ? clock(n, true) : '—'
    if (k.endsWith('.time')) return dur(n)
    if (k === 'packet_count')
      return `<span class="barval"><i style="--tint:${partial(p) ? 'var(--gold)' : 'var(--mint)'};--w:${(100 * (n || 0)) / pct}%"></i>${fmt(n)}</span>`
    return fmt(n)
  }
  return `<section class="panel board routes"><div class="heading"><h2>Route dashboard</h2>${toggle}</div>
    <div class="filters">${buttons({ all: 'All ' + totals.all, full: 'Full ' + totals.full, partial: 'Partial ' + totals.partial }, filter, 'coverage')}<input type="search" class="route-search" aria-label="Filter routes" placeholder="Chain, channel or port" value="${esc(search)}"></div>
    <div id="route-results">
    <div class="scroll" tabindex="0"><table><thead><tr><th class="left">Route · coverage</th>
    ${columns.map((k) => `<th aria-sort="${k === sort ? (direction === 1 ? 'ascending' : 'descending') : 'none'}"><button class="${k === sort ? 'on' : ''}" data-action="route-sort" data-val="${k}">${headings[k]}${k === sort ? (direction === 1 ? ' ↑' : ' ↓') : ''}</button></th>`).join('')}</tr></thead><tbody>
    ${sorted
      .slice(page * 12, page * 12 + 12)
      .map(
        (p) =>
          `<tr><td class="left"><a href="${href(p)}">${pair(p)}<small class="route-meta">${badge(p)} ${channels(p)}</small></a></td>${columns.map((k) => `<td>${cell(p, k)}</td>`).join('')}</tr>`,
      )
      .join('')}
    </tbody></table></div>
    ${sorted.length ? '' : '<p class="blank">No matching routes in this window.</p>'}
    <div class="caption"><span>${fmt(sorted.length)} matching routes</span><div class="group"><button class="link" data-action="route-page" data-val="prev" data-page="${page - 1}" ${page ? '' : 'disabled'}>Previous</button>${page + 1} / ${pages}<button class="link" data-action="route-page" data-val="next" data-page="${page + 1}" ${page + 1 >= pages ? 'disabled' : ''}>Next</button></div></div></div>
    <div class="caption"><span>Full routes have readers at both ends. Partial routes show one side. A dash means an unmonitored event or unavailable timing.</span><button class="link" data-action="method">Measurement guide</button><span>${attribution}</span></div></section>`
}
