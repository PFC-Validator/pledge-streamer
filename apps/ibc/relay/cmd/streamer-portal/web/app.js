import { relayBoard, pathBoard, compareLink } from './comparison.js'
import { operationPanel, chainReport, relayChannels, chainLinks, flowURL, readReport, reportURL } from './chain-report.js'
const sharedChain = document.body.dataset.report
const shared = readReport(location.search)
const compare = {pair:'all',direction:'both',leg:shared.leg,sort:shared.sort,scope:shared.scope}
import { registryEntry } from './registry.js'
import { routeID, badge, channels, routeTotals, matches, observedPanel, routeList } from './coverage.js'
let expandedPeers = false,
  allPaths = [],
  names = new Map(),
  mapPage = 0
const routes = { filter: 'all', search: '', page: 0, sort: 'packet_count', direction: -1 }
import { softwarePanel, softwareDetails, identityDetails, rankLabel } from './software.js'
let grouping = 'operators',
  currentScope,
  ranked
import {
  esc,
  fmt,
  seconds,
  dur,
  clock,
  icon,
  tint,
  logo,
  legs,
  labels,
  inks,
  spark,
  plot,
  orbit,
  chainFlow,
  remoteChains,
} from './visuals.js'
import * as wallet from './actions.js'
const $ = (s) => document.querySelector(s),
  dialog = $('#dialog')
const metrics = { p50_ms: 'P50', p95_ms: 'P95', mean_ms: 'Avg' },
  tabs = { chains: 'Chains', paths: 'Routes' }
let cfg,
  d,
  period = shared.period,
  metric = 'p50_ms',
  tab = 'chains',
  paused = false,
  sort = 'receive.count',
  order = -1,
  hidden = new Set(),
  series,
  offline = true,
  updated = 0,
  req = 0,
  page = 0,
  query = '',
  selected,
  timer
function route() {
  if (sharedChain && !location.hash) return ['chain',sharedChain]
  try {
    return (location.hash.slice(1) || 'overview').split('/').map(decodeURIComponent)
  } catch {
    return ['overview']
  }
}
const name = (id) => esc(names.get(id) || id)
const feed = (id) => d.feeds.find((f) => f.chain === id)
const fresh = (id) => !offline && Date.now() - updated < 30000 && feed(id)?.status === 'fresh'
const coin = (id) => `<span class="coin">${logo(id)}${name(id)}</span>`
const pair = (p) =>
  `<span class="pair">${coin(p.source)} <span class="dim">→</span> ${coin(p.destination)}</span>`
const short = (s) => (!s ? '—' : esc(s.length > 23 ? s.slice(0, 10) + '…' + s.slice(-7) : s))
const href = (p) =>
  p.observed_on || (p.source_port && !p.coverage)
    ? '#observed/' + routeID(p)
    : '#path/' + [p.source, p.destination, p.source_channel].map(encodeURIComponent).join('/')
const step = (l, r) => `<div class="step"><div class="muted">${l}</div><div>${r}</div></div>`
const buttons = (values, current, action, style = 'switch') =>
  `<div class="${style}">${Object.entries(values)
    .map(
      ([id, label]) =>
        `<button class="${current === id ? 'on' : ''}" aria-pressed="${current === id}" data-action="${action}" data-val="${id}">${label}</button>`,
    )
    .join('')}</div>`
function open(title, html) {
  $('#sheet').innerHTML =
    `<div class="heading"><h2 id="dialog-title">${esc(title)}</h2><button class="flat" data-action="close" aria-label="Close">${icon('close')}</button></div>${html}`
  if (!dialog.open) dialog.showModal()
  dialog.scrollTop = 0
}
function toast(s) {
  clearTimeout(timer)
  $('#toast').textContent = s
  $('#toast').hidden = false
  timer = setTimeout(() => ($('#toast').hidden = true), 3500)
}
function chart(r, configured = true) {
  series = r.series || d.series
  return `<section class="panel"><div class="heading"><div class="group"><h2>Packet latency</h2><button class="info" data-action="method" aria-label="Latency definitions">i</button></div>${buttons(metrics, metric, 'metric')}</div>
 <div class="legend">${legs.map((l, i) => `<button data-action="leg" data-val="${l}" title="${fmt(r[l].samples)} latency samples" aria-pressed="${!hidden.has(l)}"><span><i class="bullet" style="color:${inks[i]}"></i>${labels[i]}</span><b>${seconds(r[l][metric])}${r[l].samples ? '<em>s</em>' : ''}</b></button>`).join('')}</div><div id="chart" class="chart"></div>${configured ? '<small class="scope-note">Latency covers configured routes. The map also shows discovered routes.</small>' : ''}</section>`
}
function draw() {
  if ($('#chart')) plot($('#chart'), series, metric, hidden, period)
}
function key(rows, overview = false) {
  const totals = routeTotals(rows)
  return `<div class="map-key">${badge({})} ${fmt(totals.full)} ${badge({ coverage: 'partial' })} ${fmt(totals.partial)}${overview ? '<span class="idle-key" title="Signing connection without an observed route">Idle</span>' : ''}</div>`
}
const chainURL = (id, filter, peer) => flowURL(feed(id), id, period, filter, peer)
const flowRoute = (p) => '/' + (period === '24h' ? '' : '?window=' + period) + href(p)
function flow() {
  return `<section class="panel network"><div class="heading"><h2>Packet flow</h2><a class="link" href="#overview/paths">${fmt(allPaths.length)} routes ${icon('next')}</a></div>
${orbit(d.chains, allPaths, allPaths.length, name, flowRoute, !motion.matches && !paused && !offline, chainURL, d.relay_comparison?.channels)}
${key(allPaths, true)}
<div class="routekey"><span>${!motion.matches ? `<button class="flat" data-action="motion">${paused ? 'Resume' : 'Pause'} animation</button>` : ''}</span><a href="#packets">Inspect packets ${icon('next')}</a></div></section>`
}
function peers() {
  const rows = remoteChains(d.chains, allPaths)
  if (!rows.length) return ''
  return `<section class="panel remotes"><div class="heading"><div class="group"><h2>Remote chains</h2><span class="coverage partial">Partial</span></div>
  ${rows.length > 6 ? `<button class="link" data-action="peers" aria-expanded="${expandedPeers}">${expandedPeers ? 'Show less' : 'Show all ' + fmt(rows.length)}</button>` : ''}</div>
  <div class="peer-grid">${rows
    .slice(0, expandedPeers ? rows.length : 6)
    .map(
      ([id, n]) =>
        `<a href="${chainURL(id)}" title="${esc(id)}">${logo(id)}<span><strong>${name(id)}</strong><small>${fmt(n)} ${n === 1 ? 'packet' : 'packets'}</small></span></a>`,
    )
    .join('')}</div></section>`
}
function touches(id) {
  return allPaths.filter((p) => p.source === id || p.destination === id)
}
function coverageForChain(id) {
  const t = routeTotals(touches(id))
  return `<small class="route-meta">${t.full} full · ${t.partial} partial</small>`
}
function board(kind, rows, title, toggle = false) {
  if (kind === 'paths')
    return routeList(rows, routes, {
      metric,
      buttons,
      href,
      name,
      pair,
      toggle: toggle ? buttons(tabs, kind, 'tab', 'tabs') : '',
    })
  const signer = kind === 'relayers'
  const headers = {
    'receive.count': 'Receives',
    receive: 'Receive',
    'ack.count': 'Acks',
    ack: 'Ack',
    ...(signer ? {} : { roundtrip: 'Round trip' }),
  }
  const key = sort in headers ? sort : 'receive.count'
  const value = (r) => (key.endsWith('.count') ? r[key.split('.')[0]].count : r[key][metric])
  const sorted = [...rows].sort((a, b) =>
    value(a) == null ? Number(value(b) != null) : value(b) == null ? -1 : (value(a) - value(b)) * order,
  )
  if (signer) ranked = sorted
  const max = Object.fromEntries(legs.map((l) => [l, Math.max(1, ...rows.map((r) => r[l]?.count ?? 0))]))
  const count = (r, l, i) =>
    `<td><span class="barval"><i style="--tint:${inks[i]};--w:${(r[l].count / max[l]) * 100}%"></i>${fmt(r[l].count)}</span></td>`
  const ms = (r, l) => `<td title="${fmt(r[l].samples)} latency samples">${dur(r[l][metric])}</td>`
  return `<section class="panel board"><div class="heading"><h2>${title}</h2>${toggle ? buttons(tabs, kind, 'tab', 'tabs') : signer ? buttons({ operators: 'Operator', groups: 'Memo', relayers: 'Wallet' }, grouping, 'grouping') : ''}</div>
 ${
   rows.length
     ? `<div class="scroll" tabindex="0"><table><thead><tr>${signer ? '<th>#</th>' : ''}<th class="left">${signer ? (grouping === 'operators' ? 'Operator / wallets' : grouping === 'groups' ? 'Memo / wallets' : 'Wallet / chain') : 'Chain'}</th>
 ${Object.entries(headers)
   .map(
     ([k, h]) =>
       `<th aria-sort="${k === key ? (order === 1 ? 'ascending' : 'descending') : 'none'}"><button class="${k === key ? 'on' : ''}" data-action="sort" data-val="${k}">${h}${k.includes('.') ? '' : ' ' + metrics[metric]}${k === key ? (order === 1 ? ' ↑' : ' ↓') : ''}</button></th>`,
   )
   .join('')}
 ${signer ? '' : '<th>Trend · ' + period + '</th><th></th>'}</tr></thead><tbody>${sorted
   .map((r, i) => {
     const url = signer ? '' : reportURL(feed(r.chain).slug, {}, period)
     const status = feed(r.chain)?.status
     return `<tr>${signer ? `<td class="rank">${String(i + 1).padStart(2, '0')}</td>` : ''}<td class="left">${signer ? rankLabel(r, i, name) : `<a href="${url}">${coin(r.chain)}</a>${coverageForChain(r.chain) + (status !== 'fresh' ? '<small class="gold">' + esc(status) + '</small>' : '')}`}</td>
 ${count(r, 'receive', 0)}${ms(r, 'receive')}${count(r, 'ack', 1)}${ms(r, 'ack')}
 ${signer ? '' : ms(r, 'roundtrip') + `<td>${spark(r.series, tint(r.chain || r.source), metric)}</td><td><a class="muted" href="${url}" aria-label="View details">${icon('chev')}</a></td>`}</tr>`
   })
   .join('')}</tbody></table></div>`
     : '<p class="blank">No ' + (signer ? 'attributed winners' : 'observations') + ' in this window.</p>'
 }
 <div class="caption"><span>${signer ? grouping === 'operators' ? 'Select an operator to inspect its signing wallets. Unlisted wallets appear separately.' : 'Memos are self-reported. Shared or changing memos can merge or split operators. Select a row label for details.' : 'Chain totals include locally observed discovery events. Latency requires matching events.'}</span><button class="link" data-action="method">Measurement guide</button></div></section>`
}
const motion = matchMedia('(prefers-reduced-motion: reduce)')
motion.addEventListener('change', () => {
  if (d && ['overview', 'chain'].includes(route()[0])) render()
})
function chainPanel(id, paths) {
  paths = paths.filter((p) => matches(p, routes.filter, routes.search, name))
  // Match transfer endpoints against the same controls as observed paths.
  // Keep configuration separate so it cannot inflate route or packet totals.
  const signing = new Map()
  for (const { a, b, measured } of relayChannels(d, id)) {
    const [here, there] = a.chain === id ? [a, b] : [b, a]
    const endpoints = {
      source: id, destination: there.chain,
      source_channel: here.channel, destination_channel: there.channel,
      source_port: 'transfer', destination_port: 'transfer',
    }
    if (!matches(endpoints, routes.filter, routes.search, name)) continue
    signing.set(there.chain, !!measured || !!signing.get(there.chain))
  }
  const canMove = !motion.matches && !offline && paths.some((p) => p.packet_count || p.sent)
  return `<section class="panel network chain-flow"><div class="heading"><h2>Packet flow</h2>${canMove ? `<button data-action="motion" class="flat">${paused ? 'Resume' : 'Pause'} animation</button>` : ''}</div>
 ${key(paths)}${routes.filter !== 'all' || routes.search ? '<button class="link reset-map" data-action="reset-map">Show all routes</button>' : ''}${chainFlow(id, paths, name, flowRoute, canMove && !paused, mapPage, signing, chainURL)}</section>`
}
function chainStats(r) {
  return `<div class="panel chain-summary"><span>Observed here</span><span>Sent <b>${fmt(r.sent)}</b></span>${legs.map((l, i) => `<span>${labels[i]} <b>${fmt(r[l].count)}</b> · ${fmt(r[l].samples)} timed</span>`).join('')}<span>Timeouts <b>${fmt(r.timeouts)}</b></span></div>`
}
function summary(r) {
  return `<section class="panel box"><h2>Packet observations</h2>${step('Sent', fmt(r.sent))}${legs.map((l, i) => step(labels[i], fmt(r[l].count) + '<br><small>' + fmt(r[l].samples) + ' timed</small>')).join('')}${step('Timeouts', fmt(r.timeouts))}</section>`
}
function packets() {
  const rows = d.packets.filter((p) =>
    [
      p.sequence,
      p.source,
      p.destination,
      name(p.source),
      name(p.destination),
      p.recv_signer,
      p.ack_signer,
      p.recv_memo,
      p.ack_memo,
      p.source_channel,
    ]
      .join(' ')
      .toLowerCase()
      .includes(query.toLowerCase()),
  )
  page = Math.max(0, Math.min(page, Math.ceil(rows.length / 12) - 1))
  return `<section class="panel board"><div class="heading"><h2>Recent packets</h2><input value="${esc(query)}" class="search" type="search" aria-label="Filter recent packets" placeholder="Sequence, chain, signer or memo"></div><div id="results">
 <div class="scroll"><table><thead><tr><th>Sequence</th><th class="left">Route</th><th>Receive</th><th>Received by</th><th>Ack</th><th>Ack by</th><th>Round trip</th><th>Last event</th></tr></thead><tbody>
 ${rows
   .slice(page * 12, page * 12 + 12)
   .map(
     (p) =>
       `<tr><td><button class="link" data-action="packet" data-val="${d.packets.indexOf(p)}">#${esc(p.sequence)}</button></td><td class="left"><a href="${href(p)}">${pair(p)}</a></td><td>${dur(p.receive)}</td><td>${short(p.recv_signer)}</td><td>${dur(p.ack)}</td><td>${short(p.ack_signer)}</td><td>${p.timeout_ms ? 'Timeout' : dur(p.roundtrip)}</td><td>${clock(Math.max(p.send_ms, p.recv_ms, p.write_ack_ms, p.ack_ms, p.timeout_ms), true)}</td></tr>`,
   )
   .join('')}</tbody></table></div>
 ${rows.length ? '' : '<p class="blank">No matching packets.</p>'}
 <div class="caption"><span>${rows.length} matches in latest ${d.packets.length} of ${fmt(d.packet_count)} packets</span><div class="group"><button class="link" data-action="prev" ${page ? '' : 'disabled'}>Previous</button> ${page + 1} / ${Math.max(1, Math.ceil(rows.length / 12))} <button class="link" data-action="next" ${rows.length > 12 * (page + 1) ? '' : 'disabled'}>Next</button></div></div></div></section>`
}
function inspect(p) {
  selected = p
  const when = (t) => (t ? esc(new Date(t).toLocaleString()) : 'Unobserved')
  const eligible =
    !cfg.demo && [p.source, p.destination].every((id) => cfg.recovery?.includes(id) && fresh(id))
  let actions = ''
  if (!p.ack_ms && !p.timeout_ms) {
    const kinds = p.write_ack_height ? ['ack'] : p.send_height && !p.recv_ms ? ['recv', 'timeout'] : []
    actions =
      kinds.length && eligible
        ? kinds
            .map(
              (k) =>
                `<button data-action="recover" data-val="${k}">Check ${{ recv: 'receive', ack: 'acknowledgement', timeout: 'timeout' }[k]}</button>`,
            )
            .join('')
        : '<p>Recovery needs two fresh proof readers, a packet height and a connected wallet. A missing observation alone does not prove a packet is stuck.</p>'
  }
  open(
    'Packet #' + p.sequence,
    `<a href="${href(p)}">${pair(p)}</a><small>${esc(p.source_channel)} → ${esc(p.destination_channel)}</small>
 ${step('Send', when(p.send_ms))}${step('Receive · ' + dur(p.receive), when(p.recv_ms) + (p.recv_estimated ? '<br><small class="gold">Estimated commit time</small>' : ''))}${step('Receive signer', esc(p.recv_signer) || 'Unknown')}${p.recv_memo ? step('Memo', '<bdi>' + esc(p.recv_memo) + '</bdi>') : ''}
 ${step('Ack written', when(p.write_ack_ms))}${step('Ack · ' + dur(p.ack), when(p.ack_ms) + (p.ack_estimated ? '<br><small class="gold">Estimated commit time</small>' : ''))}${step('Ack signer', esc(p.ack_signer) || 'Unknown')}${p.ack_memo ? step('Memo', '<bdi>' + esc(p.ack_memo) + '</bdi>') : ''}
 ${step('Round trip', dur(p.roundtrip))}${p.timeout_ms ? step('Timeout', when(p.timeout_ms)) : ''}${p.ack_result ? step('Result', esc(p.ack_result)) : ''}<div class="actions">${actions}</div>`,
  )
}
function readerInfo() {
  open(
    'Reader status',
    (cfg.demo ? '<p>Illustrative data only. No readers connected.</p>' : '') +
      d.feeds
        .map((f) =>
          step(
            coin(f.chain) +
              `<small>${esc(f.slug)} · ${esc(f.mode)}<br>${fmt(f.race_ready)} / ${fmt(f.race_feeds)} race feeds<br>Route discovery${f.discovery_source ? ' · ' + esc(f.discovery_source) : ''}<br>${esc(f.discovery_status || 'unsupported')} · ${fmt(f.discovery_gaps || 0)} gaps<br>${fmt(f.discovery_rejected || 0)} rejected · ${fmt(f.discovery_evicted || 0)} evicted<br>${fmt(f.discovery_repair_pending || 0)} blocks pending replay<br>${fmt(d.chains.find((row) => row.chain === f.chain)?.legs_without_height || 0)} legacy legs without height</small>`,
            `<span class="${f.status === 'fresh' ? 'mint' : 'gold'}">${esc(f.status)}</span><br><small>${f.height ? 'Block ' + fmt(f.height) : 'No block'} · ${f.seen_ms ? clock(f.seen_ms, true) : 'Unseen'}<br>${f.gaps} gaps · ${f.rejected} rejected · ${f.evicted} evicted</small>`,
          ),
        )
        .join(''),
  )
}
function method() {
  open(
    'How latency is measured',
    `<div class="stack"><p>Times use Streamer observation clocks. They include block production, propagation and reader delay. They do not measure a relayer’s signing or broadcast speed.</p>
 <div><h3 class="mint">Receive</h3><p>Send on A to receipt on B. Counted on B.</p></div>
 <div><h3 class="purple">Acknowledgement</h3><p>Ack written on B to acknowledgement on A. Counted on A.</p></div>
 <div><h3 class="gold">Round trip</h3><p>Send to acknowledgement on A for the same packet. Counted on A. The trend column shows round trips.</p></div>
 <p>Each leg counts when observed. Older winners recovered from retained race records count at estimated commit times. These estimates never contribute to latency samples. Only matched timestamps in order contribute to latency. A dash means no timed sample. P50 is the median and P95 is the 95th percentile. Each summary pools individual samples across the selected window.</p>
 <p>Operator rankings use exact chain and wallet matches from SmartStake and operator configuration. Active estimates group registered wallets first, then unlisted wallets with a single distinctive shared memo. Missing or generic memos and conflicting labels leave wallets separate. The memo leaderboard shows every label, so one wallet can appear in several rows. Software is inferred from memo text. Chain icons mark where wallets using each label signed receive or acknowledgement messages.</p>
 <p>Route arrows follow the send. The chain diagram counts distinct packets observed in each direction. Dots show direction. Dashed circles on the overview count partial routes per reader. Full coverage means both ends have readers. Reader status shows current freshness. Discovery adds observed routes to maps and route tables. Chain charts include discovered routes. On chain pages, market share includes all observed ports. Win rate uses measured Streamer relay channels, even when Streamer did not attempt a packet. Both include unknown software. Network-wide rankings include all observed routes. Successful IBC messages identify wallets by packet coordinates and message index, even on partial routes. Software remains unknown without memo evidence. Overview latency and the packet explorer cover configured routes. Open a chain or route for timed sample counts. Signers appear only when Streamer can attribute a leg.</p></div>`,
  )
}
function discoveryGaps() {
  return d.discovery_truncated || d.feeds.some((f) => f.discovery_gaps || f.discovery_rejected)
}
function status(report) {
  const stale = d.feeds.filter((f) => f.status !== 'fresh'),
    issues = []
  if (offline)
    issues.push('Refresh failed. Showing saved observations from ' + clock(d.generated_ms, true) + '.')
  if (stale.length)
    issues.push(
      stale.map((f) => name(f.chain) + ' · ' + esc(f.status)).join(' / ') + '. Coverage is partial.',
    )
  if (d.truncated || d.feeds.some((f) => f.gaps || f.rejected))
    issues.push('History has gaps or excluded observations.')
  if (!report && discoveryGaps())
    issues.push('Route discovery has gaps.')
  const missing = d.feeds.filter(
    (f) => f.discovery_status && !['fresh', 'empty'].includes(f.discovery_status),
  )
  if (missing.length)
    issues.push(
      'Route discovery · ' +
        missing.map((f) => name(f.chain) + ' ' + esc(f.discovery_status)).join(', ') +
        '.',
    )
  if (d.storage_error) issues.push('History could not be saved.')
  if (d.feeds.some((f) => f.race_ready < f.race_feeds)) issues.push('Some race feeds are unavailable.')
  $('#notice').innerHTML = issues.length
    ? `<div class="notice">${issues.join(' ')} <button class="link" data-action="feeds">Reader status</button></div>`
    : ''
  return `<div class="ticker"><button data-action="feeds"><i class="bullet ${cfg.demo || stale.length || offline ? 'gold' : 'mint'}"></i>${cfg.demo ? 'Demo data' : esc(cfg.environment) + ' · ' + (d.feeds.length - stale.length) + '/' + d.feeds.length + ' fresh'}</button> · ${d.chains.length} readers · Updated ${clock(d.generated_ms)}</div>`
}
// Render outside the table's scrolling area while keeping the description
// associated with its button for screen readers, even when visually hidden.
let sourceTip
function hideSource() {
  if (sourceTip) sourceTip.hidden = true
  sourceTip = null
}
function showSource(e) {
  const button = e.target.closest('.rank-label[aria-describedby]')
  if (!button || e.pointerType === 'touch') return
  const tip = document.getElementById(button.getAttribute('aria-describedby'))
  if (tip === sourceTip) return
  hideSource()
  sourceTip = tip
  tip.hidden = false
  const box = button.getBoundingClientRect()
  const top = box.top - tip.offsetHeight - 6
  tip.style.left = Math.max(8, Math.min(box.left, innerWidth - tip.offsetWidth - 8)) + 'px'
  tip.style.top = (top < 8 ? box.bottom + 6 : top) + 'px'
}
for (const event of ['pointerover', 'focusin']) $('#view').addEventListener(event, showSource)
for (const event of ['pointerout', 'focusout']) {
  $('#view').addEventListener(event, (e) => {
    const button = e.target.closest('.rank-label')
    if (button && !button.contains(e.relatedTarget)) hideSource()
  })
}
addEventListener('scroll', hideSource, true)
addEventListener('resize', hideSource)
document.addEventListener('click', hideSource)
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') hideSource()
})
function render(quiet = false) {
  const [kind, a, b, c] = route(),
    form = ['transfer', 'fund'].includes(kind),
    detail = ['chain', 'path', 'observed'].includes(kind)
  allPaths = [...d.paths, ...(d.discovered || [])]
  names = new Map()
  for (const p of d.discovered || []) {
    names.set(p.source, registryEntry(p.source)?.[0] || p.source_name)
    names.set(p.destination, registryEntry(p.destination)?.[0] || p.destination_name)
  }
  for (const ch of cfg.chains) names.set(ch.id, ch.name)
  const observedID = kind === 'observed' && route().slice(1).map(encodeURIComponent).join('/')
  const r =
    kind === 'observed'
      ? d.discovered?.find((p) => routeID(p) === observedID)
      : kind === 'chain'
        ? d.chains.find((x) => x.chain === a)
        : d.paths.find((x) => x.source === a && x.destination === b && (!c || x.source_channel === c))
  const title =
    {
      overview: 'Interchain dashboard',
      leaderboard: 'Relayer leaderboard',
      packets: 'Packet explorer',
      transfer: 'IBC transfer',
      fund: 'Fund relayers',
      chain: name(a),
      observed: name(a) + ' → ' + name(b),
      path: name(a) + ' → ' + name(b),
    }[kind] || 'Interchain dashboard'
  document
    .querySelectorAll('nav a')
    .forEach((el) => el.classList.toggle('current', el.hash === '#' + (detail ? 'overview' : kind)))
  const report = kind === 'chain' && r && feed(a)
  const copy = report ? '<button class="report-copy" data-action="copy-report">Copy link</button>' : ''
  document.title = report ? feed(a).name + ' IBC performance · Streamer' : 'ibc.pfc.zone · Streamer IBC'
  $('#top').innerHTML =
    `<div class="headline"><div>${detail ? `<a class="crumb" href="#overview/${kind === 'chain' ? 'chains' : 'paths'}">← ${kind === 'chain' ? 'Chain' : 'Route'} dashboard</a>` : ''}<h1>${report?title+' IBC performance':title}</h1>${status(report)}${report?'<small class="report-id">'+esc(a)+'</small>':''}</div><div class="tools">${copy}${form ? '' : buttons({ '1h': '1h', '6h': '6h', '24h': '24h', '7d': '7d' }, period, 'window')}<button class="square" data-action="refresh" aria-label="Refresh">${icon('refresh')}</button></div></div>`
  if (report && sharedChain && sharedChain !== a && !b) {
    // Repair old cross-chain bookmarks with the wrong page metadata.
    location.replace(chainURL(a))
    return
  }
  if (report && sharedChain && !location.hash) {
    history.replaceState(null,'',reportURL(report.slug,compare,period))
  }
  if (quiet && form) {
    wallet.refreshEligibility()
    return
  }
  if (quiet && dialog.open) return
  const focus = quiet && $('#view').contains(document.activeElement) ? document.activeElement.dataset : null
  currentScope = detail ? r : d
  const leaderboard = () =>
    board('relayers', currentScope[grouping] || [], detail ? 'Relayer leaderboard' : 'Rankings')
  let html = ''
  if (form) html = wallet.page(kind)
  else if (kind === 'chain' && !r && a !== 'unknown' && touches(a).length) {
    const paths = touches(a)
    html =
      `<div class="hero"><section class="panel remote-detail"><div class="group">${coin(a)}${badge({ coverage: 'partial' })}</div>
      <p>${esc(a)} has no local reader. Counts come from its monitored peers.</p>
      ${step('Observed packets', fmt(paths.reduce((n, p) => n + p.packet_count, 0)))}
      ${step('Connected readers', fmt(new Set(paths.map((p) => (p.source === a ? p.destination : p.source))).size))}
      ${step('Directional routes', fmt(paths.length))}</section>${chainPanel(a, paths)}</div>` +
      board('paths', paths, 'Route dashboard')
  } else if (detail && !r) html = '<p class="blank">No matching chain or route in this window.</p>'
  else if (detail) {
    const paths = touches(a)
    const rev = paths.find(
      (p) =>
        p.source === b &&
        p.destination === a &&
        p.source_channel === r.destination_channel &&
        p.destination_channel === r.source_channel &&
        p.source_port === r.destination_port &&
        p.destination_port === r.source_port,
    )
    html =
      (report
        ? chainReport(d, r, compare, name, href, fresh, paused || motion.matches) +
          '<h2 class="report-activity">Network activity · all observed IBC</h2>' +
          (discoveryGaps() ? '<p class="report-gap">Route discovery has gaps. Some channels or packets may be missing.</p>' : '')
        : '') +
      (kind !== 'chain'
        ? `<div class="group channel">${badge(r)} ${channels(r)} ${rev ? `<a class="link" href="${href(rev)}">${icon('reverse')} Reverse route</a>` : ''}</div>`
        : '') +
      (kind === 'observed'
        ? observedPanel(r, name, step, (id) =>
            offline ? 'offline' : feed(id)?.discovery_status || 'unsupported',
          ) + softwarePanel(r, name) + leaderboard()
        : `<div class="hero">${chart(r, false)}${kind === 'chain' ? chainPanel(a, paths) : summary(r)}</div>` +
          (kind === 'chain' ? chainStats(r) + operationPanel([r]) : '') +
          (kind === 'chain' ? board('paths', paths, 'Route dashboard') : '') +
          (kind === 'path' ? pathBoard(r, compare, fresh(a) && fresh(b)) : '') +
          softwarePanel(currentScope, name) +
          leaderboard() +
          (kind === 'path' ? packets() : ''))
  } else if (kind === 'packets') html = packets()
  else if (kind === 'leaderboard')
    html =
      chainLinks(d.feeds, name) +
      relayBoard(d, compare, name, fresh) +
      `<div class="heading all-routes"><h2>All observed routes</h2>${buttons(metrics, metric, 'metric')}</div>` +
      softwarePanel(d, name) +
      leaderboard()
  else
    html =
      `<div class="hero">${chart(d.total)}${flow()}</div>` +
      operationPanel(d.chains) +
      peers() +
      compareLink(d.relay_comparison) +
      softwarePanel(d, name, true) +
      board(
        tab,
        tab === 'paths' ? allPaths : d[tab],
        tab === 'chains' ? 'Chain dashboard' : 'Route dashboard',
        true,
      )
  hideSource()
  const channelScroll = quiet && $('.channel-inventory')?.scrollTop
  $('#view').innerHTML = html
  if (channelScroll && $('.channel-inventory')) $('.channel-inventory').scrollTop = channelScroll
  if (form) wallet.bind(kind)
  draw()
  if (focus?.action)
    Array.from($('#view').querySelectorAll('[data-action]'))
      .find((x) => x.dataset.action === focus.action && x.dataset.val === focus.val)
      ?.focus({ preventScroll: true })
}
async function get(url) {
  const res = await fetch(url, { signal: AbortSignal.timeout(10000) })
  if (!res.ok) throw Error('Request failed')
  return res.json()
}
async function update(quiet = false) {
  const seq = ++req,
    [kind, a, b] = route(),
    args = new URLSearchParams({ window: period })
  if (kind === 'path') {
    args.set('source', a)
    args.set('destination', b)
  }
  try {
    if (!cfg) {
      const config = await get('/api/config')
      if (seq !== req) return
      cfg = config
      wallet.init(cfg, open, toast, fresh)
    }
    const result = await get('/api/stats?' + args)
    if (seq !== req) return
    if (kind === 'path' && route()[3])
      result.packets = result.packets.filter((p) => p.source_channel === route()[3])
    d = result
    updated = Date.now()
    offline = false
  } catch {
    if (seq !== req) return
    offline = true
    if (!d || !quiet) {
      $('#view').innerHTML =
        '<p class="blank">Could not read this view. <button data-action="refresh">Retry</button></p>'
      $('#top').innerHTML = ''
      d = null
      return
    }
  }
  render(quiet)
}
document.addEventListener('click', (e) => {
  const el = e.target.closest('[data-action]')
  if (e.target.closest('dialog a')) dialog.close()
  if (!el) return
  const { action, val } = el.dataset
  switch (action) {
    case 'close':
      return dialog.close()
    case 'refresh':
      return update(!!$('#wallet-form'))
    case 'wallet':
      return cfg && wallet.choose()
    case 'method':
      return method()
    case 'feeds':
      return d && readerInfo()
    case 'window':
      period = val
      page = 0
      return update()
    case 'all-channels': {
      const list = $('.channel-inventory')
      list.focus({ preventScroll: true })
      list.closest('.report-details').scrollIntoView({ block: 'start' })
      return
    }
    case 'copy-report': {
      const url = new URL(reportURL(feed(route()[1]).slug,compare,period),location.origin).href
      navigator.clipboard?.writeText(url).then(()=>toast('Report link copied')).catch(()=>open('Share report','<p class="detail">'+esc(url)+'</p>'))
      if (!navigator.clipboard) open('Share report','<p class="detail">'+esc(url)+'</p>')
      return
    }
    case 'report-scope':
      compare.scope=val
      break
    case 'compare-leg':
      compare.leg = val
      break
    case 'compare-sort':
      compare.sort = val
      break
    case 'compare-pair':
      compare.pair = val
      compare.direction = 'both'
      break
    case 'compare-direction':
      compare.direction = val
      break
    case 'metric':
      metric = val
      break
    case 'motion':
      paused = !paused
      break
    case 'peers':
      expandedPeers = !expandedPeers
      break
    case 'map':
      mapPage = Number(el.dataset.page)
      break
    case 'reset-map':
      routes.search = ''
      routes.filter = 'all'
      routes.page = mapPage = 0
      history.replaceState(null, '', '#chain/' + encodeURIComponent(route()[1]))
      break
    case 'coverage':
      if (route()[0] === 'chain')
        history.replaceState(
          null,
          '',
          '#chain/' + encodeURIComponent(route()[1]) + (val === 'all' ? '' : '/' + val),
        )
      routes.filter = val
      routes.page = mapPage = 0
      break
    case 'route-page':
      routes.page = Number(el.dataset.page)
      break
    case 'route-sort':
      routes.direction =
        routes.sort === val
          ? -routes.direction
          : val.endsWith('_ms') || ['sent', 'packet_count', 'receive', 'ack'].includes(val)
            ? -1
            : 1
      routes.sort = val
      routes.page = 0
      break
    case 'tab':
      history.replaceState(null, '', '#overview/' + val)
      tab = val
      break
    case 'leg':
      if (hidden.has(val)) hidden.delete(val)
      else if (hidden.size < 2) hidden.add(val)
      else return toast('Keep one line visible')
      break
    case 'sort':
      order = sort === val ? -order : val.includes('.') ? -1 : 1
      sort = val
      break
    case 'grouping':
      grouping = val
      break
    case 'identity': {
      const row = ranked[Number(val)]
      return open(
        row.signer ? 'Signing wallet' : row.source ? 'Operator attribution' : 'Relayer memo',
        identityDetails(row, currentScope.groups || [], name),
      )
    }
    case 'software': {
      const row = currentScope.software[Number(val)]
      return open(
        row.software === 'Unknown' ? 'Unknown software' : row.software,
        softwareDetails(row, name, href, currentScope),
      )
    }
    case 'packet':
      return inspect(d.packets[Number(val)])
    case 'recover':
      return wallet.recover(selected, val)
    case 'prev':
      page--
      break
    case 'next':
      page++
      break
    default:
      return
  }
  render()
  if (action === 'route-page') $('.routes')?.scrollIntoView({ block: 'start' })
  Array.from(document.querySelectorAll('[data-action]'))
    .find((x) => x.dataset.action === action && x.dataset.val === val)
    ?.focus({ preventScroll: true })
})
document.addEventListener('input', (e) => {
  if (e.target.matches('.route-search')) {
    routes.search = e.target.value
    routes.page = mapPage = 0
    const [kind, id] = route()
    const rows = kind === 'chain' ? touches(id) : allPaths
    const temp = document.createElement('div')
    temp.innerHTML = board('paths', rows, 'Route dashboard') + (kind === 'chain' ? chainPanel(id, rows) : '')
    $('#route-results').replaceWith(temp.querySelector('#route-results'))
    if (kind === 'chain') {
      $('.chain-flow').replaceWith(temp.querySelector('.chain-flow'))
      draw()
    }
    return
  }
  if (!e.target.matches('.search')) return
  query = e.target.value
  page = 0
  const temp = document.createElement('div')
  temp.innerHTML = packets()
  $('#results').replaceWith(temp.querySelector('#results'))
})
function navigate() {
  dialog.close()
  if (location.hash === '#main') return $('#main').focus()
  const [kind, a] = route()
  if (kind==='chain') {
    const state=readReport(sharedChain && !location.hash ? location.search : '')
    compare.scope = route()[2] === 'signing' ? 'relay' : state.scope
    compare.leg=state.leg
    compare.sort=state.sort
    if(sharedChain && !location.hash) period=state.period
  }
  if (kind === 'leaderboard' && Object.hasOwn(tabs, a)) history.replaceState(null, '', '#overview/' + a)
  tab = Object.hasOwn(tabs, a) ? a : 'chains'
  page = 0
  query = ''
  routes.search = kind === 'chain' && route()[2] === 'peer' ? route()[3] || '' : ''
  routes.page = mapPage = 0
  routes.filter = kind === 'chain' && ['partial', 'full'].includes(route()[2]) ? route()[2] : 'all'
  scrollTo(0, 0)
  $('#main').focus()
  update().then(() => {
    const [, current, filter, peer] = route()
    if (kind === 'chain' && current === a && filter === 'signing') {
      const row = [...document.querySelectorAll('.channel-report-row.is-relay')].find((r) => r.dataset.peer === peer)
      row?.scrollIntoView({ block: 'center' })
    }
    if (
      (kind === 'overview' && a === 'paths' && location.hash === '#overview/paths') ||
      (kind === 'chain' && ['peer', 'partial'].includes(filter))
    )
      $('.routes')?.scrollIntoView({ block: 'start' })
  })
}
$('.skip').onclick = (e) => {
  e.preventDefault()
  $('#main').focus()
}
$('#connect').insertAdjacentHTML('afterbegin', icon('wallet'))
addEventListener('hashchange', navigate)
addEventListener('resize', draw)
setInterval(() => {
  if (
    !document.hidden &&
    !cfg?.demo &&
    (!$('#view').contains(document.activeElement) ||
      $('#wallet-form') ||
      [
        'tab',
        'metric',
        'report-scope',
        'compare-pair',
        'compare-sort',
        'compare-leg',
        'compare-direction',
        'leg',
        'sort',
        'motion',
        'grouping',
        'map',
        'peers',
        'coverage',
        'route-page',
        'route-sort',
      ].includes(document.activeElement.dataset.action))
  )
    update(!!d)
}, 12000)
navigate()
