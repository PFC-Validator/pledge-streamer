export const esc = (v) =>
  String(v ?? '').replace(
    /[&<>"']/g,
    (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c],
  )
export const fmt = (n) => (n == null ? '—' : n.toLocaleString('en-US'))
export const seconds = (n) => (n == null ? '—' : (n / 1000).toFixed(2))
export const dur = (n) => (n == null ? '—' : seconds(n) + ' s')
export const clock = (t, day = false) =>
  new Date(t).toLocaleTimeString('en-GB', {
    ...(day ? { month: 'short', day: 'numeric' } : {}),
    hour: '2-digit',
    minute: '2-digit',
  })
export const icon = (k) =>
  '<svg class="icon" viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" fill="none" aria-hidden="true"><path d="' +
  ({
    wallet: 'M20 8H5a2 2 0 0 1 0-4h13v4M3 6v12a2 2 0 0 0 2 2h15V8m0 4h-5v4h5m-3-2h.1',
    next: 'M5 12h14m-6-6 6 6-6 6',
    refresh: 'M20 11a8 8 0 1 0-2 6M20 4v7h-7',
    chev: 'm9 6 6 6-6 6',
    close: 'm5 5 14 14M5 19 19 5',
    reverse: 'M3 8h17l-4-4m5 12H4l4 4',
    copy: 'M8 8h12v13H8zM4 16H3V3h12v1',
  }[k] || '') +
  '"/></svg>'
export const colors = {
  'osmosis-1': '#af91ff',
  'phoenix-1': '#ffbf70',
  'injective-1': '#63caff',
  'secret-4': '#68e0c2',
}
export const tint = (id) => colors[id] || '#8baade'
const marks = {
  'osmosis-1':
    '<circle r="17" fill="#5132ac"/><path d="M-3-12H5L4-5C18 3 7 16-5 11S-11-1-3-5Z" fill="#9c6efd" stroke="#e6d9ff" stroke-width="1.4"/><path d="M-9 3Q-5-1 2 2T10 1C8 12-6 15-9 3Z" fill="#da82ff"/><path d="M-5-12H7" stroke="#ffd2ff" stroke-width="3" stroke-linecap="round"/><circle cx="1" cy="6" r="2" fill="#fff"/><circle cx="-4" cy="3" r="1" fill="#fff"/>',
  'phoenix-1':
    '<circle r="17" fill="#183b94"/><path d="M-12-2C-11-12 3-17 11-8Q4-11-3-6L10 1Q4 3-6 0L4 6Q8 9 11 6C2 19-13 10-12-2Z" fill="#ffd15e"/><path d="M-6 0 5 5 10 2 9 7Q4 11-6 0" fill="#ff966b"/>',
  'injective-1':
    '<circle r="17" fill="#082655"/><g stroke-width="3.3" fill="none"><path d="M-10 5Q-15-8-2-10Q3-11 8-5M-8 0Q-5-10 2-5L9 3" stroke="#47e6fa"/><path d="M10-5Q15 8 2 10Q-3 11-8 5M8 0Q5 10-2 5L-9-3" stroke="#4ea1ff"/></g>',
  'secret-4':
    '<circle r="17" fill="#e6edf4"/><circle r="13" stroke="#091326" stroke-width="1.2" fill="none"/><path d="M7-6C3-12-9-9-6-3C-4 1 7-1 7 5C7 11-4 12-8 6M0-12v3M0 9v3" stroke="#101928" stroke-width="3.2" fill="none"/>',
}
export function mark(id) {
  return (
    marks[id] ||
    '<circle r="16" fill="#314a67"/><text text-anchor="middle" fill="white" y="4">' +
      esc(id[0].toUpperCase()) +
      '</text>'
  )
}
export const logo = (id) => '<svg viewBox="-18 -18 36 36" aria-hidden="true">' + mark(id) + '</svg>'
export const legs = ['receive', 'ack', 'roundtrip'],
  labels = ['Receive', 'Acknowledgement', 'Round trip'],
  inks = ['#62e4c0', '#b29bff', '#ffbc76']
function line(points) {
  let d = '',
    prev
  for (let p of points) {
    if (!p) {
      prev = null
      continue
    }
    const [x, y] = p
    if (!prev) d += 'M' + x + ',' + y
    else {
      let a = (x - prev[0]) * 0.35
      d += ' C' + (prev[0] + a) + ' ' + prev[1] + ' ' + (x - a) + ' ' + y + ' ' + x + ' ' + y
    }
    prev = p
  }
  return d
}
export function spark(series, col, key) {
  const vals = series.map((p) => p.roundtrip[key])
  if (!vals.some((v) => v != null)) return '—'
  const max = Math.max(...vals),
    min = Math.min(...vals.filter((v) => v != null)),
    span = max - min || 1
  const pts = vals.map((v, i) => (v == null ? null : [i * 4.5 + 2, 27 - (22 * (v - min)) / span]))
  return (
    '<svg class="spark" viewBox="0 0 108 32" role="img" aria-label="Round trip trend"><path d="' +
    line(pts) +
    '" stroke="' +
    col +
    '" stroke-width="1.75" fill="none"/>' +
    pts
      .map((p) =>
        p ? '<circle cx="' + p[0] + '" cy="' + p[1] + '" r="1.15" fill="' + col + '"/>' : '',
      )
      .join('') +
    '</svg>'
  )
}

export function plot(host, series, key, hidden, period) {
  const w = Math.max(240, host.clientWidth),
    h = w < 450 ? 180 : 210
  const x = (i) => 36 + (i * (w - 46)) / 23
  const vals = series
    .flatMap((p) => legs.filter((l) => !hidden.has(l)).map((l) => p[l][key]))
    .filter((v) => v != null)
  if (!vals.length) {
    host.innerHTML = '<p class="blank">No matched timing samples in this window.</p>'
    return
  }
  const raw = Math.max(...vals) / 4000,
    unit = 10 ** Math.floor(Math.log10(raw || 1)),
    step = (Math.ceil((raw / unit) * 2) / 2 || 1) * unit
  const y = (v) => h - 29 - ((h - 43) * (v / 4000)) / step
  let body =
    '<defs>' +
    inks
      .map(
        (c, i) =>
          '<linearGradient id="shade' +
          i +
          '" x2="0" y2="1"><stop stop-color="' +
          c +
          '" stop-opacity=".15"/><stop offset="1" stop-color="' +
          c +
          '" stop-opacity="0"/></linearGradient>',
      )
      .join('') +
    '</defs>'
  for (let i = 0; i < 5; i++) {
    const v = step * i,
      t = y(v * 1000)
    body +=
      '<path d="M36 ' +
      t +
      'H' +
      (w - 10) +
      '" stroke="#2b3847" stroke-dasharray="3 4"/><text x="0" y="' +
      (t + 4) +
      '">' +
      +v.toPrecision(3) +
      's</text>'
  }
  for (const i of w < 450 ? [0, 8, 16, 23] : [0, 4, 8, 12, 16, 20, 23]) {
    const t = series[i].at_ms
    body +=
      '<text x="' +
      x(i) +
      '" y="' +
      (h - 4) +
      '" text-anchor="' +
      (i === 0 ? 'start' : i === 23 ? 'end' : 'middle') +
      '">' +
      (period === '7d'
        ? new Date(t).toLocaleDateString('en-US', { month: 'short', day: 'numeric' })
        : clock(t)) +
      '</text>'
  }
  for (let i = 2; i >= 0; i--) {
    if (hidden.has(legs[i])) continue
    const pts = series.map((p, j) => (p[legs[i]][key] == null ? null : [x(j), y(p[legs[i]][key])]))
    const d = line(pts)
    if (pts.every(Boolean))
      body += '<path d="' + d + ' L' + x(23) + ' ' + (h - 29) + ' H36Z" fill="url(#shade' + i + ')"/>'
    body += '<path d="' + d + '" class="plotline" stroke="' + inks[i] + '"/>'
    pts.forEach((p, j) => {
      if (p && (!pts[j + 1] || !pts[j - 1]))
        body += '<circle cx="' + p[0] + '" cy="' + p[1] + '" r="3" fill="' + inks[i] + '"/>'
    })
  }
  host.innerHTML =
    '<svg viewBox="0 0 ' +
    w +
    ' ' +
    h +
    '" aria-label="Latency in seconds. Use left and right arrows to inspect the 24 time buckets." role="group" tabindex="0">' +
    body +
    '<g id="cursor"></g></svg><div class="tooltip" hidden role="status"></div>'
  const svg = host.firstChild,
    tip = host.lastChild,
    g = svg.querySelector('#cursor')
  let idx = 23
  function show(j) {
    idx = Math.max(0, Math.min(j, 23))
    const p = series[idx],
      at = x(idx)
    let s = '<path d="M' + at + ' 6V' + (h - 27) + '" stroke="#67819d" stroke-dasharray="3 3"/>',
      html = clock(p.at_ms, true)
    legs.forEach((l, i) => {
      if (hidden.has(l)) return
      const v = p[l][key]
      if (v != null)
        s +=
          '<circle cx="' +
          at +
          '" cy="' +
          y(v) +
          '" r="4" stroke="#101823" stroke-width="2" fill="' +
          inks[i] +
          '"/>'
      html +=
        '<div><span style="color:' + inks[i] + '">' + labels[i] + '</span><b>' + dur(v) + '</b></div>'
    })
    tip.innerHTML = html
    tip.hidden = false
    tip.style.left =
      Math.max(0, Math.min(w - tip.offsetWidth, at + (at > w * 0.5 ? -tip.offsetWidth - 9 : 9))) + 'px'
    tip.style.top = '16px'
    g.innerHTML = s
  }
  const hide = () => {
    tip.hidden = true
    g.replaceChildren()
  }
  svg.onpointermove = (e) =>
    show(Math.round(((e.clientX - svg.getBoundingClientRect().left - 36) * 23) / (w - 46)))
  svg.onpointerleave = hide
  svg.onblur = hide
  svg.onfocus = () => show(idx)
  svg.onkeydown = (e) => {
    if (['ArrowLeft', 'ArrowRight'].includes(e.key)) {
      e.preventDefault()
      show(idx + (e.key === 'ArrowLeft' ? -1 : 1))
    }
  }
}
export function orbit(chains, paths, total, name) {
  const ids = chains.slice(0, 8).map((c) => c.chain),
    n = ids.length
  let s =
    '<svg class="orbit" viewBox="0 0 380 284" role="group" aria-label="Packet routes by volume"><g transform="translate(190,143)">'
  const pos = (i) => {
    const a = (2 * Math.PI * i) / n - Math.PI / 2
    return [Math.cos(a) * 127, Math.sin(a) * 101]
  }
  const coords = ids.map((_, i) => pos(i))
  for (const r of [66, 88, 109, 134])
    s +=
      '<ellipse rx="' +
      r * 1.17 +
      '" ry="' +
      r * 0.89 +
      '" stroke="#34516a" stroke-opacity=".48" fill="none" stroke-dasharray="' +
      (r === 109 ? '0' : '2 6') +
      '"/>'
  const max = Math.max(...paths.map((p) => p.sent), 1)
  for (const p of paths) {
    let i = ids.indexOf(p.source),
      j = ids.indexOf(p.destination)
    if (i < 0 || j < 0) continue
    const a = coords[i],
      b = coords[j],
      dx = b[0] - a[0],
      dy = b[1] - a[1],
      k = a[0] * b[1] - a[1] * b[0] > 0 ? 0.24 : 0.4
    const d =
      'M' +
      a.join(' ') +
      'Q' +
      [(a[0] + b[0]) * 0.52 - dy * k, (a[1] + b[1]) * 0.52 + dx * k].join(' ') +
      ' ' +
      b.join(' ')
    const color = tint(p.source),
      intensity = p.sent / max
    s +=
      '<a href="#path/' +
      esc(p.source) +
      '/' +
      esc(p.destination) +
      '" aria-label="' +
      name(p.source) +
      ' to ' +
      name(p.destination) +
      ', ' +
      p.sent +
      ' sends"><title>' +
      name(p.source) +
      ' → ' +
      name(p.destination) +
      ' · ' +
      p.sent +
      ' sent</title><path d="' +
      d +
      '" fill="none" stroke="' +
      color +
      '" stroke-opacity="' +
      (p.sent ? 0.45 + intensity * 0.45 : 0.15) +
      '" stroke-width="' +
      (1 + 3 * intensity) +
      '"/><path d="' +
      d +
      '" fill="none" stroke="transparent" stroke-width="11"/>'
    if (p.sent && !matchMedia('(prefers-reduced-motion: reduce)').matches)
      s +=
        '<circle r="2.6" fill="' +
        color +
        '"><animateMotion dur="' +
        (5 - intensity * 2.4) +
        's" begin="-' +
        (i + 0.7 * j) +
        's" repeatCount="indefinite" path="' +
        d +
        '"/></circle>'
    s += '</a>'
  }
  s +=
    '<circle r="57" fill="#101a27" stroke="#35485e"/><text class="amount" y="3" text-anchor="middle">' +
    fmt(total) +
    '</text><text y="22" text-anchor="middle">Sent</text>'
  ids.forEach((id, i) => {
    const [x, y] = coords[i],
      c = tint(id),
      rise = y < -45 ? -29 : 36
    s +=
      '<a href="#chain/' +
      esc(id) +
      '" transform="translate(' +
      x +
      ',' +
      y +
      ')" aria-label="' +
      name(id) +
      '"><circle class="ring" r="23" fill="#111e30" stroke="' +
      c +
      '" stroke-opacity=".7"/>' +
      mark(id) +
      '<text class="chainname" text-anchor="middle" y="' +
      rise +
      '">' +
      name(id) +
      '</text></a>'
  })
  return s + '</g></svg>'
}

// Each lane follows the original send, including when both directions share a channel pair.
export function chainFlow(id, paths, name, href, animate) {
  const links = new Map()
  let incoming = 0,
    outgoing = 0
  for (const path of paths) {
    const inbound = path.destination === id
    if (!inbound && path.source !== id) continue
    const peer = inbound ? path.source : path.destination
    const key = JSON.stringify([
      peer,
      inbound ? path.destination_channel : path.source_channel,
      inbound ? path.source_channel : path.destination_channel,
    ])
    if (!links.has(key)) links.set(key, { peer })
    links.get(key)[inbound ? 'in' : 'out'] = path
    if (inbound) incoming += path.sent
    else outgoing += path.sent
  }
  if (!links.size) return '<p class="blank">No routes configured for this chain.</p>'
  const rows = [...links.values()].sort((a, b) => name(a.peer).localeCompare(name(b.peer)))
  const height = Math.max(264, rows.length * 88),
    mid = height / 2
  const peak = Math.max(1, ...paths.map((p) => p.sent))
  function lane(p, y, inbound, index) {
    if (!p) return ''
    const offset = inbound ? -13 : 13,
      end = y + offset,
      start = mid + offset * 0.64 + (y - mid) * 0.17
    const path = inbound
      ? `M301 ${end} H236 C165 ${end} 162 ${start} 67 ${start}`
      : `M67 ${start} C162 ${start} 165 ${end} 236 ${end} H301`
    const color = inbound ? inks[0] : inks[2]
    const label = `${name(p.source)} → ${name(p.destination)} · ${fmt(p.sent)} sent · ${esc(p.source_channel)}`
    const strength = p.sent / peak
    return `<a href="${href(p)}" aria-label="${label}" class="lane"><title>${label}</title>
  <path d="${path}" stroke="transparent" stroke-width="21" fill="none"/>
  <path d="${path}" stroke="${color}" stroke-opacity="${p.sent ? 0.48 + 0.35 * strength : 0.22}" stroke-width="${1 + 2 * strength}" fill="none"/>
  ${animate && p.sent ? `<circle r="3" fill="${color}"><animateMotion dur="3.6s" begin="-${index * 0.78 + (inbound ? 0.25 : 1.65)}s" repeatCount="indefinite" path="${path}"/></circle>` : ''}
  <g transform="translate(244 ${end})"><rect x="-32" y="-10" width="64" height="20" rx="6" fill="#101c29"/>
  <text text-anchor="middle" y="4" style="fill:${color}">${inbound ? '← ' : ''}${fmt(p.sent)}${inbound ? '' : ' →'}</text></g></a>`
  }
  const nodes = rows
    .map(({ peer, in: inc, out }, i) => {
      const y = ((i + 0.5) * height) / rows.length - 8
      return (
        lane(inc, y, true, i) +
        lane(out, y, false, i) +
        `<a href="#chain/${encodeURIComponent(peer)}" transform="translate(314 ${y})" aria-label="Open ${name(peer)} dashboard">
  <circle class="ring" r="22" stroke="${tint(peer)}" fill="#111e30"/>${mark(peer)}
  <text class="chainname" text-anchor="middle" y="39">${name(peer)}</text></a>`
      )
    })
    .join('')
  return `<div class="chain-map"><svg class="orbit" viewBox="0 0 374 ${height}" style="height:${height}px" role="group" aria-label="Packets sent to and from ${name(id)}">
 ${nodes}<g transform="translate(62 ${mid})">
 <circle r="43" fill="none" stroke="${tint(id)}" stroke-opacity=".3" stroke-dasharray="2 5"/>
 <circle r="34" fill="#111e30" stroke="${tint(id)}"/><g transform="scale(1.55)">${mark(id)}</g>
 <text class="chainname" y="60" text-anchor="middle">${name(id)}</text></g></svg></div>
 <div class="routekey"><span><b class="mint">← ${fmt(incoming)}</b> Inbound</span><span>Outbound <b class="gold">${fmt(outgoing)} →</b></span></div>`
}
