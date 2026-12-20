import { esc, fmt, dur, logo, icon } from './visuals.js'

const palette = new Map([
  ['Hermes', '#79baff'],
  ['Streamer', '#62e4c0'],
  ['Go relayer', '#b29bff'],
  ['TypeScript relayer', '#ffbc76'],
  ['Voyager', '#ff9aca'],
])
const color = (row) => palette.get(row.software) || '#94a3b8'
const count = (row) => row.receive.count + row.ack.count
const plural = (n, label) => fmt(n) + ' ' + label + (n === 1 ? '' : 's')
const address = (s) => (s.length > 22 ? s.slice(0, 10) + '…' + s.slice(-7) : s)
const wallets = (r) => r.wallets || []
const caveat = 'Memos are self-reported. Shared or changing memos can merge or split operators.'
const identity = (r) => (r.source ? (r.id ? r.name : address(r.name)) : r.memo ? r.label : address(r.signer || r.label))
const share = (n, total) => (n && n / total < 0.001 ? '<0.1%' : ((100 * n) / total).toFixed(1) + '%')

export function softwarePanel(scope, name, link = false) {
  const rows = scope.software || []
  const total = rows.reduce((n, r) => n + count(r), 0)
  const all = count(scope.total || scope) + (scope.discovered || []).reduce((n, row) => n + count(row), 0)
  const mapped = (scope.operators || []).filter((r) => r.id).reduce((n, r) => n + count(r), 0)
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
      ? '<p class="scope-note">Share of <b>' + fmt(total) + '</b> receive and ACK legs with identified signers. ' + fmt(mapped) + ' matched an operator. ' + plural(total - mapped, 'leg') + ' with unlisted wallets · ' + plural(Math.max(0, all - total), 'leg') + ' without a signer.</p><div class="shares" aria-hidden="true">' +
        rows
          .map((r) => '<span style="background:' + color(r) + ';flex:' + count(r) + '"></span>')
          .join('') +
        '</div>' +
        '<div class="software-list">' +
        rows
          .map(
            (r, i) =>
              '<button data-action="software" data-val="' +
              i +
              '"><span class="software-name"><i class="bullet" style="color:' +
              color(r) +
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
        '</div>'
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
    : esc(r.source || r.software || 'Unknown') + ' · ' + plural(wallets(r).length, 'wallet')
  return (
    '<button class="flat rank-label" data-action="identity" data-val="' +
    i +
    '"><bdi>' +
    esc(identity(r)) +
    '</bdi><small>' +
    meta +
    '</small></button>'
  )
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
      '<p>Directory listings are self-reported. A shared memo alone never assigns a wallet to an operator.</p>'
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
export function softwareDetails(r, name, href) {
  const paths = r.paths || []
  return (
    '<p>' +
    plural(wallets(r).length, 'wallet') +
    ' across ' +
    plural((r.chains || []).length, 'chain') +
    '. ' +
    caveat +
    '</p>' +
    timing(r) +
    memoSamples(r, name) +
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

function memoSamples(row, name) {
  const samples = row.examples || []
  const missing = row.unavailable || 0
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
    ? '<p class="sample-gap">No memo text available for ' + plural(missing, 'leg') + '.</p>'
    : ''
  return (
    '<section class="memo-samples"><h3>Memo samples</h3>' +
    notes +
    examples +
    unavailable +
    '</section>'
  )
}
