import { esc, fmt, dur, logo, icon } from './visuals.js'

const palette = new Map([
  ['Hermes', '#79baff'],
  ['Streamer', '#62e4c0'],
  ['Go relayer', '#b29bff'],
  ['TypeScript relayer', '#ffbc76'],
  ['Voyager', '#ff9aca'],
])
export const softwareColor = (row) => palette.get(row.software) || '#94a3b8'
const count = (row) => row.receive.count + row.ack.count
const plural = (n, label) => fmt(n) + ' ' + label + (n === 1 ? '' : 's')
const address = (s) => (s.length > 22 ? s.slice(0, 10) + '…' + s.slice(-7) : s)
const wallets = (r) => r.wallets || []
const caveat = 'Memos are self-reported. Shared or changing memos can merge or split operators.'
const identity = (r) => (r.source ? (r.id ? r.name : address(r.name)) : r.memo ? r.label : address(r.signer || r.label))
const share = (n, total) => (n && n / total < 0.001 ? '<0.1%' : ((100 * n) / total).toFixed(1) + '%')

const candidate = (row) => row.id?.startsWith('candidate-')

function unknownBreakdown(row, details = false) {
  if (!row || row.software !== 'Unknown') return ''
  const reasons = [
    ['Missing memo', row.missing_memo, 'Verified transaction data is unavailable or still being collected.'],
    ['Empty memo', row.empty_memo, 'The verified transaction has no memo text.'],
    ['Unrecognised software', row.unrecognised_software, 'The verified memo names no recognised client or names several.'],
    ['Excluded memo', row.excluded_memo, 'The transaction mixes relay and other messages, or the memo cannot be displayed safely.'],
  ]
  // Earlier feeds cannot distinguish a missing memo from an empty one.
  if (!reasons.some(([, n]) => n)) return ''
  return '<div class="memo-reasons' + (details ? ' expanded' : '') + '">' +
    reasons.filter(([, n], i) => i < 3 || n).map(([label, n, note]) =>
      '<div><span>' + label + '</span><b>' + fmt(n || 0) + '</b>' +
      (details ? '<small>' + note + '</small>' : '') + '</div>',
    ).join('') + '</div>'
}

export function softwarePanel(scope, name, link = false) {
  const rows = scope.software || []
  const total = rows.reduce((n, r) => n + count(r), 0)
  const all = count(scope.total || scope) + (scope.discovered || []).reduce((n, row) => n + count(row), 0)
  const mapped = (scope.operators || []).filter((r) => r.id).reduce((n, r) => n + count(r), 0)
  const candidates = (scope.operators || []).filter(candidate).reduce((n, r) => n + count(r), 0)
  const groups = scope.active_relayers || 0
  const summary =
    '<div class="activity"><span><b>' +
    fmt(groups) +
    '</b> active relayer' +
    (groups === 1 ? '' : 's') +
    '</span><span><b>' +
    fmt(scope.relayers?.length) +
    '</b> signing wallet' +
    (scope.relayers?.length === 1 ? '' : 's') +
    '</span></div>'
  return (
    '<section class="panel board software"><div class="heading"><h2>Relayer software</h2>' +
    summary +
    '</div>' +
    (total
      ? '<p class="scope-note">Share of <b>' + fmt(total) + '</b> receive and ACK legs with identified signers. ' + fmt(mapped - candidates) + ' matched an operator. ' +
        (candidates ? plural(candidates, 'leg') + ' with candidate operators · ' : '') + plural(total - mapped, 'leg') + ' with unlisted wallets · ' + plural(Math.max(0, all - total), 'leg') + ' without a signer.</p><div class="shares" aria-hidden="true">' +
        rows
          .map((r) => '<span style="background:' + softwareColor(r) + ';flex:' + count(r) + '"></span>')
          .join('') +
        '</div>' +
        '<div class="software-list">' +
        rows
          .map(
            (r, i) =>
              '<button data-action="software" data-val="' +
              i +
              '"><span class="software-name"><i class="bullet" style="color:' +
              softwareColor(r) +
              '"></i>' +
              esc(r.software) +
              icon('chev') +
              '</span>' +
              '<span class="share">' +
              esc(share(count(r), total)) +
              '</span><small>' +
              fmt(count(r)) +
              ' legs</small><small class="observed-share">' + esc(share(count(r), all)) + ' of observed</small>' +
              '<span class="where">' +
              (r.chains || [])
                .slice(0, 6)
                .map(
                  (id) =>
                    '<span title="' +
                    name(id) +
                    '" aria-label="' +
                    name(id) +
                    '" role="img">' +
                    logo(id) +
                    '</span>',
                )
                .join('') +
              (r.chains?.length > 6 ? '+' + fmt(r.chains.length - 6) : '') +
              '</span></button>',
          )
          .join('') +
        '</div>' + unknownBreakdown(rows.find((r) => r.software === 'Unknown'))
      : '<p class="list">' +
        (all
          ? 'No signing wallets observed for these legs.'
          : 'No receives or acknowledgements observed.') +
        '</p>') +
    '<div class="caption"><span>' +
    fmt(total) +
    ' of ' +
    fmt(all) +
    ' observed legs have an identified signer. Software labels come from memos.' +
    (scope.discovery_truncated || scope.truncated ? ' Coverage is incomplete.' : '') + '</span>' +
    (link
      ? '<a class="link" href="#leaderboard">View leaderboard →</a>'
      : '<button class="link" data-action="method">Measurement guide</button>') +
    '</div></section>'
  )
}
export function rankLabel(r, i, name) {
  const meta = r.signer
    ? name(r.chain)
    : (r.source ? '' : esc(r.software || 'Unknown') + ' · ') + plural(wallets(r).length, 'wallet')
  const description = r.source ? ` aria-describedby="operator-source-${i}"` : ''
  const tooltip = r.source
    ? `<span id="operator-source-${i}" role="tooltip" class="operator-source" hidden>Source · ${esc(r.source)}</span>`
    : ''
  return `<button class="flat rank-label" data-action="identity" data-val="${i}"${description}><bdi>${esc(identity(r))}</bdi><small>${meta}</small></button>${tooltip}`
}
function timing(r) {
  return ['receive', 'ack']
    .map((k) => {
      const l = r[k]
      return (
        '<div class="step"><div>' +
        (k === 'receive' ? 'Receives' : 'Acks') +
        ' · ' +
        fmt(l.count) +
        '<br><small>' +
        fmt(l.samples) +
        ' timed</small></div><div>P50 ' +
        dur(l.p50_ms) +
        '<br><small>P95 ' +
        dur(l.p95_ms) +
        '</small></div></div>'
      )
    })
    .join('')
}
const walletList = (r, name) =>
  '<h3>Signing wallets</h3>' +
  wallets(r)
    .map(
      (w) =>
        '<div class="step"><span>' +
        name(w.chain) +
        '</span><div class="detail">' +
        esc(w.signer) +
        '</div></div>',
    )
    .join('')
function memo(r) {
  return (
    '<div class="memo"><small>' +
    esc(r.software || 'Unknown') +
    (r.generic ? ' · Shared software label' : '') +
    '</small><div class="detail"><bdi>' +
    esc(r.memo || 'No verified memo · grouped by wallet') +
    '</bdi></div></div>'
  )
}
export function identityDetails(r, groups, name) {
  if (r.source) {
    const evidence = r.source.includes('SmartStake') && /^[a-fA-F0-9]{16}$/.test(r.id)
      ? '<a class="link" target="_blank" rel="noopener" href="https://github.com/SmartStake/relayers/blob/main/relayers/' + r.id + '.json">SmartStake record ↗</a>'
      : ''
    return '<h3>' + esc(r.id ? r.name : 'Unlisted wallet') + '</h3><p>' + esc(r.source) + ' · Exact chain and signing address</p>' + evidence + timing(r) + walletList(r, name) +
      (candidate(r)
        ? '<p>These exact wallets used matching relay memos. The operator claim is provisional and does not establish ownership or identify software on other transactions.</p>'
        : '<p>Directory listings are self-reported. A shared memo alone never assigns a wallet to an operator.</p>')
  }
  if (!r.signer) return memo(r) + timing(r) + walletList(r, name) + '<p>' + caveat + '</p>'
  const labels = groups.filter((g) =>
    wallets(g).some((w) => w.chain === r.chain && w.signer === r.signer),
  )
  return (
    '<div class="detail">' +
    name(r.chain) +
    ' · ' +
    esc(r.signer) +
    '</div>' +
    timing(r) +
    '<h3>Observed memos</h3>' +
    labels.map(memo).join('') +
    '<p>' +
    caveat +
    '</p>'
  )
}
export function softwareDetails(r, name, href, scope = {}) {
  const paths = r.paths || []
  return (
    '<p>' +
    plural(wallets(r).length, 'wallet') +
    ' across ' +
    plural((r.chains || []).length, 'chain') +
    '. ' +
    (r.software === 'Unknown'
      ? 'Counts below cover only legs with an identified signer.'
      : caveat) +
    '</p>' +
    timing(r) +
    unknownBreakdown(r, true) +
    memoSamples(r, name) +
    (r.software === 'Unknown' ? unknownWallets(scope, name) : '') +
    '<h3>Routes</h3>' +
    paths
      .map(
        (p) =>
          '<a class="step" href="' +
          href(p) +
          '"><span>' +
          name(p.source) +
          ' → ' +
          name(p.destination) +
          '<br><small>' +
          esc(p.source_channel) +
          '</small></span><div>' +
          fmt(p.receive.count) +
          ' receives<br><small>' +
          fmt(p.ack.count) +
          ' acks</small></div></a>',
      )
      .join('') +
    walletList(r, name)
  )
}

function unknownWallets(scope, name) {
  // Only the no-memo fallback groups give us per-wallet counts.
  const groups = (scope.groups || [])
    .filter((g) => g.software === 'Unknown' && !g.memo && wallets(g).length === 1)
    .sort((a, b) => count(b) - count(a))
  if (!groups.length) return ''
  const key = (w) => w.chain + '/' + w.signer
  const owners = new Map()
  for (const op of scope.operators || []) {
    if (op.id && !candidate(op)) for (const w of wallets(op)) owners.set(key(w), op.name)
  }
  const named = groups.reduce((n, g) => n + (owners.has(key(g.wallets[0])) ? count(g) : 0), 0)
  const total = groups.reduce((n, g) => n + count(g), 0)
  for (const op of scope.operators || []) {
    if (candidate(op)) for (const w of wallets(op)) owners.set(key(w), op.name)
  }
  return (
    '<section class="memo-samples"><h3>Wallets without a usable memo</h3><p>' +
    fmt(named) + ' of ' + plural(total, 'leg') + ' ' + (total === 1 ? 'matches' : 'match') +
    ' a named operator. Wallet ownership alone cannot identify software.</p>' +
    groups.slice(0, 3).map((g) => {
      const w = g.wallets[0]
      return '<div class="memo-sample"><div class="group"><bdi>' +
        esc(owners.get(key(w)) || 'Unlisted wallet') + '</bdi><small>' +
        name(w.chain) + ' · ' + plural(count(g), 'leg') + '</small></div><bdi class="detail">' +
        esc(w.signer) + '</bdi></div>'
    }).join('') +
    '</section>'
  )
}

function memoSamples(row, name) {
  const samples = row.examples || []
  const missing = row.missing_memo || row.empty_memo || row.excluded_memo || row.unrecognised_software
    ? 0 : row.unavailable || 0
  if (!samples.length && !missing) return ''
  const notes = samples.some((x) => x.rpc)
    ? '<p>Public RPC samples match the winning packet and signer. Streamer could not verify the block locally, so these samples do not affect software counts or wallet grouping.</p>'
    : ''
  const examples = samples
    .map(
      (x) =>
        '<div class="memo-sample"><div class="group"><b class="' +
        (x.rpc ? 'gold' : 'mint') +
        '">' +
        (x.rpc ? 'Public RPC' : 'Verified') +
        '</b><small>' +
        name(x.chain) +
        ' · ' +
        plural(x.count, 'leg') +
        '</small></div><bdi class="detail">' +
        esc(x.text) +
        '</bdi></div>',
    )
    .join('')
  const unavailable = missing
    ? '<p class="sample-gap">No memo text available for ' + plural(missing, 'leg') +
      ' in this feed. A transaction can have a memo even when the reader only collected the signer.</p>'
    : ''
  return (
    '<section class="memo-samples"><h3>Memo samples</h3>' +
    notes +
    examples +
    unavailable +
    '</section>'
  )
}
