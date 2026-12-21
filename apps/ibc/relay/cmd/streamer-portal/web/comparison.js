import { esc, fmt, dur, logo, icon } from './visuals.js'
import { softwareColor } from './software.js'

const empty = { count: 0, samples: 0 }
export const percent = (n, total) =>
  total ? (n && n / total < 0.001 ? '&lt;0.1%' : ((100 * n) / total).toFixed(1) + '%') : '—'
const title = (leg) => (leg === 'receive' ? 'Transfers' : 'ACKs')
export const totals = (scope, leg) => Object.values(scope).reduce((sum, s) => sum + s[leg].count, 0)
const pairID = (c) => [c.a.chain, c.a.channel, c.b.chain, c.b.channel].join('/')
export const toggle = (action, selected, values) =>
  '<div class="switch">' +
  Object.entries(values)
    .map(
      ([id, text]) =>
        `<button class="${id === selected ? 'on' : ''}" data-action="${action}" data-val="${id}" aria-pressed="${id === selected}">${text}</button>`,
    )
    .join('') +
  '</div>'

export function compareRows(scope, leg, sort) {
  const rows = Object.entries(scope)
    .map(([software, stats]) => ({ software, ...stats[leg] }))
    .filter((r) => r.count)
  const byCount = (a, b) => b.count - a.count || a.software.localeCompare(b.software)
  return rows.sort((a, b) => {
    if (sort === 'count') return byCount(a, b)
    return (a[sort] ?? Infinity) - (b[sort] ?? Infinity) || byCount(a, b)
  })
}

function summary(scope, leg, rows, chain) {
  const n = totals(scope, leg)
  const sw = scope.Streamer?.[leg] || empty
  const rival = rows
    .filter((r) => !['Streamer', 'Unknown'].includes(r.software) && r.samples)
    .sort((a, b) => b.count - a.count || a.software.localeCompare(b.software))[0]
  const delta = rival && sw.samples ? rival.p50_ms - sw.p50_ms : null
  const diff =
    delta === null
      ? '—'
      : delta === 0
        ? 'Even'
        : (Math.abs(delta) < 1000 ? fmt(Math.abs(delta)) + ' ms' : dur(Math.abs(delta))) +
          (delta > 0 ? ' faster' : ' slower')
  const detail =
    delta === null
      ? 'Awaiting timed wins for both'
      : `vs ${esc(rival.software)} · ${fmt(rival.samples)} timed`
  return `<div class="compare-stats">
    ${chain?`<div><span>Timed samples</span><strong>${fmt(rows.reduce((sum,r)=>sum+r.samples,0))}</strong><small>of ${fmt(n)} observed · all software</small></div>`:`<div><span>Streamer share</span><strong class="mint">${percent(sw.count, n)}</strong><small>${fmt(sw.count)} of ${fmt(n)} ${leg === 'ack' ? 'ACKs' : 'transfers'}</small></div>`}
    <div><span>Streamer median</span><strong>${dur(sw.p50_ms)}</strong><small>${fmt(sw.samples)} timed · P95 ${dur(sw.p95_ms)}</small></div>
    <div><span>Median difference</span><strong>${diff}</strong><small>${detail}</small></div>
  </div>`
}

export function results(scope, leg, sort, chain) {
  const rows = compareRows(scope, leg, sort)
  const n = totals(scope, leg)
  if (!n)
    return `<p class="compare-empty">No ${leg === 'receive' ? 'receives' : 'ACKs'} observed in this window. Try a longer period or another channel.</p>`
  const max = Math.max(...rows.map((r) => r.p50_ms || 0), 1)
  const head = (k, label) =>
    `<th scope="col" aria-sort="${sort !== k ? 'none' : k === 'count' ? 'descending' : 'ascending'}"><button data-action="compare-sort" data-val="${k}">${label}${sort === k ? (k === 'count' ? ' ↓' : ' ↑') : ''}</button></th>`
  return (
    summary(scope, leg, rows, chain) +
    `<table class="compare-table">
    <caption class="compare-caption">Software by winning transaction memo. Choose a column to rank.</caption>
    <thead><tr><th scope="col">Software</th>${head('count', chain?.packets && leg==='receive' ? 'Receives' : title(leg))}<th scope="col">Share</th>${head('p50_ms', 'Median')}${head('p95_ms', 'P95')}<th scope="col">Timed</th></tr></thead>
    <tbody>${rows
      .map((r) => {
        const tone = softwareColor(r)
        const timed = r.samples > 0
        const rank = sort === 'count' || timed ? rows.findIndex((a) => a[sort] === r[sort]) + 1 : '–'
        return `<tr style="--tone:${tone}"><th scope="row"><span>${rank}</span><i class="bullet"></i>${esc(r.software)}</th>
        <td>${fmt(r.count)}<small>${percent(r.count, n)}</small></td>
        <td><div class="compare-gauge"><i><b style="width:${(100 * r.count) / n}%"></b></i>${percent(r.count, n)}</div></td>
        <td><div class="compare-gauge"><i><b style="width:${(100 * (r.p50_ms || 0)) / max}%"></b></i>${dur(r.p50_ms)}</div><small>${fmt(r.samples)} timed</small></td>
        <td>${dur(r.p95_ms)}</td><td>${fmt(r.samples)}</td></tr>`
      })
      .join('')}</tbody></table>`
  )
}

function comparePanel(scope, state, controls, warning, note) {
  const { leg, sort } = state
  const timing = leg === 'receive' ? 'Send to receive' : 'ACK write to acknowledgement'
  return `<section class="panel comparison" aria-label="Software comparison">
    <div class="heading"><h2>${controls ? 'Streamer relay channels' : 'Software on this route'}</h2>
      ${toggle('compare-leg', leg, { receive: 'Transfers', ack: 'ACKs' })}</div>
    ${controls}
    ${warning ? `<p class="compare-warning">${warning}</p>` : ''}
    ${scope ? results(scope, leg, sort) : ''}
    <div class="compare-notes">${note}
    ${scope ? `<p>${timing} on observed packets. Lower is faster. ${leg === 'receive' ? 'Each receive counts once, including error ACKs.' : 'ACKs are counted separately from transfers.'} Unknown stays in the total. Medians describe different packets. They cannot show who would have won the same race.</p>` : ''}
    <button class="link" data-action="method">How we measure</button></div></section>`
}

export function relayBoard(d, state, name, fresh) {
  const board = d.relay_comparison
  if (!board) return ''
  const selected = board.channels.find((c) => pairID(c) === state.pair)
  const { leg, direction } = state
  const measured = board.channels.filter((c) => c.measured)
  const channels = measured.length
  const tab = (key, label, sub) =>
    `<button data-action="compare-pair" data-val="${esc(key)}" aria-pressed="${(selected ? pairID(selected) : 'all') === key}"><b>${label}</b><small>${sub}</small></button>`
  const list =
    tab(
      'all',
      'All relay channels',
      fmt(channels) + ' of ' + fmt(board.channels.length) + ' measured · wins / total',
    ) +
    board.channels
      .map((c) =>
        tab(
          pairID(c),
          `${logo(c.a.chain)}${name(c.a.chain)} ↔ ${logo(c.b.chain)}${name(c.b.chain)}`,
          esc(c.a.channel) +
            ' / ' +
            esc(c.b.channel) +
            ' · ' +
            (c.measured
              ? !totals(c.both, leg)
                ? 'No traffic'
                : fmt(c.both.Streamer?.[leg].count || 0) +
                  '/' +
                  fmt(totals(c.both, leg)) +
                  ' ' +
                  (leg === 'receive' ? 'transfers' : 'ACKs')
              : 'Unmeasured'),
        ),
      )
      .join('')
  const dir = selected?.measured
    ? toggle('compare-direction', direction, {
        both: 'Both',
        forward: name(selected.a.chain) + ' → ' + name(selected.b.chain),
        reverse: name(selected.b.chain) + ' → ' + name(selected.a.chain),
      })
    : ''
  const controls =
    `<div class="compare-pairs" role="group" aria-label="Relay channels, Streamer wins out of all observed packets">${list}</div>` +
    (dir ? `<div class="compare-dir">${dir}<small>Direction follows the transfer</small></div>` : '')
  const scope = selected ? (selected.measured ? selected[direction] : null) : channels ? board.all : null
  const stale = (selected ? [selected] : measured).some((c) => !fresh(c.a.chain) || !fresh(c.b.chain))
  let message = !scope
    ? 'No matched packet feed for this channel. Excluded from measured totals.'
    : stale
      ? 'Reader data is stale or unavailable. Showing last observations.'
      : ''
  if (d.truncated || d.storage_error) message += ' The selected history may be incomplete.'
  const one = selected?.relay_on
  if (one) message += ' Relay configured on ' + name(one) + ' only.'
  return comparePanel(
    scope,
    state,
    controls,
    message,
    '<p>Relay counts start when each endpoint was enabled. Software comes from transaction memos. The comparison uses the busiest identified alternative with timed wins on the selected channels.</p>',
  )
}

// Route pages use the unabridged per-direction rollup, including unsigned
// observations in the denominator even when no software can be credited.
export function pathBoard(path, state, fresh) {
  const scope = Object.fromEntries((path.software || []).map((s) => [s.software, s]))
  const missing = path[state.leg].count - totals(scope, state.leg)
  if (missing > 0) {
    const old = scope.Unknown?.[state.leg] || empty
    scope.Unknown = { ...scope.Unknown, [state.leg]: { ...old, count: old.count + missing } }
  }
  return comparePanel(
    scope,
    state,
    '',
    fresh ? '' : 'Reader data is stale or unavailable.',
    '<p>This transfer direction only · Software inferred from memos. Median difference compares Streamer with the busiest identified alternative with timed wins.</p>',
  )
}

export function compareLink(board) {
  if (!board?.channels.some((c) => c.measured)) return ''
  const all = totals(board.all, 'receive')
  const won = board.all.Streamer?.receive.count || 0
  return `<a class="compare-link" href="#leaderboard"><strong>Streamer on relay channels</strong>
    <span>${all ? fmt(won) + ' of ' + fmt(all) + ' transfers · ' + percent(won, all) : 'No transfers observed'}</span>
    <b>Compare software ${icon('next')}</b></a>`
}
