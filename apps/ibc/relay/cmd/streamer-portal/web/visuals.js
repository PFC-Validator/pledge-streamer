import { registryEntry } from './registry.js'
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
  'cosmoshub-4': '#9aaeff',
}
export const tint = (id) => (Object.hasOwn(colors, id) ? colors[id] : '#8baade')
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
  const entry = registryEntry(id)
  if (entry) {
    const light = ['ssc-1', 'fetchhub-4', 'neutron-1', 'Oraichain', 'crypto-org-chain-mainnet-1'].includes(id)
    const size = light ? 24 : 34
    return (
      (light ? '<circle r="17" fill="#e5ebf6"/>' : '') +
      `<image href="/logos/${entry[1]}" x="${-size / 2}" y="${-size / 2}" width="${size}" height="${size}"/>`
    )
  }
  return Object.hasOwn(marks, id)
    ? marks[id]
    : '<circle r="16" fill="#314a67"/><text text-anchor="middle" fill="white" y="4">' +
        esc(id[0].toUpperCase()) +
        '</text>'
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
      .map((p) => (p ? '<circle cx="' + p[0] + '" cy="' + p[1] + '" r="1.15" fill="' + col + '"/>' : ''))
      .join('') +
    '</svg>'
  )
}

export function plot(host, series, key, hidden, period) {
  const w = Math.max(240, host.clientWidth),
    h = host.closest('.hero:has(.chain-flow)') ? host.clientHeight : w < 450 ? 180 : 210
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
      html += '<div><span style="color:' + inks[i] + '">' + labels[i] + '</span><b>' + dur(v) + '</b></div>'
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
export function orbit(chains, paths, total, name, href, animate = true) {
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
  const volume = (p) => p.packet_count ?? p.sent
  const pairs = new Map()
  const outer = new Map()
  for (const p of paths) {
    if (p.coverage === 'partial') {
      for (const id of p.observed_on) outer.set(id, (outer.get(id) || 0) + 1)
      continue
    }
    const key = JSON.stringify([p.source, p.destination])
    if (!pairs.has(key)) pairs.set(key, { ...p, packet_count: volume(p) })
    else {
      const group = pairs.get(key)
      group.packet_count += volume(p)
      group.multiple = true
    }
  }
  const max = Math.max(...Array.from(pairs.values(), volume), 1)
  for (const p of pairs.values()) {
    let i = ids.indexOf(p.source),
      j = ids.indexOf(p.destination)
    if (i < 0 || j < 0 || p.coverage === 'partial') continue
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
      intensity = volume(p) / max
    s +=
      '<a href="' +
      (p.multiple
        ? '#chain/' + encodeURIComponent(p.source) + '/peer/' + encodeURIComponent(p.destination)
        : href(p)) +
      '" aria-label="' +
      name(p.source) +
      ' to ' +
      name(p.destination) +
      ', ' +
      volume(p) +
      ' packets, full coverage"><title>' +
      name(p.source) +
      ' → ' +
      name(p.destination) +
      ' · ' +
      volume(p) +
      ' packets · Full</title><path d="' +
      d +
      '" fill="none" stroke="' +
      color +
      '" stroke-opacity="' +
      (volume(p) ? 0.45 + intensity * 0.45 : 0.15) +
      '" stroke-width="' +
      (1 + 3 * intensity) +
      '"/><path d="' +
      d +
      '" fill="none" stroke="transparent" stroke-width="11"/>'
    if (volume(p) && animate)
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
    '</text><text y="22" text-anchor="middle">Routes</text>'
  ids.forEach((id, i) => {
    const [x, y] = coords[i],
      c = tint(id),
      rise = y < -45 ? -29 : 36
    const extra = outer.get(id)
    if (extra) {
      // A single indexed fan-out per reader keeps heavily connected hubs legible.
      const a = (2 * Math.PI * (i + 0.5)) / n - Math.PI / 2
      const dx = Math.round(158 * Math.cos(a)),
        dy = Math.round(110 * Math.sin(a))
      const title = name(id) + ' · ' + fmt(extra) + ' partial routes'
      s += `<path d="M${x} ${y} Q${x + dx * 0.58} ${y + dy * 0.58} ${dx} ${dy}" fill="none" stroke="#ffbc76" stroke-width="1.8" stroke-dasharray="4 5"/>
        <a href="#chain/${encodeURIComponent(id)}/partial" class="fan" aria-label="${title}"><title>${title}</title>
        <g transform="translate(${dx} ${dy})"><circle r="19" stroke="#ffbc76" stroke-dasharray="4 3" fill="#30261f"/>
        <text text-anchor="middle" y="4">${fmt(extra)}</text></g></a>`
    }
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
export function chainFlow(id, paths, name, href, animate, page = 0, signing = new Map()) {
  const links = new Map()
  let incoming = 0,
    outgoing = 0
  for (const path of paths) {
    const inbound = path.destination === id
    if (!inbound && path.source !== id) continue
    const peer = inbound ? path.source : path.destination
    // A known network has one node, even across ports or pagination.
    // Unmapped endpoints only have a local/remote port and channel pair.
    const key =
      peer !== 'unknown'
        ? peer
        : JSON.stringify([
            (inbound ? path.destination_port : path.source_port) || 'transfer',
            (inbound ? path.source_port : path.destination_port) || 'transfer',
            inbound ? path.destination_channel : path.source_channel,
            inbound ? path.source_channel : path.destination_channel,
          ])
    if (!links.has(key)) links.set(key, { peer, count: 0 })
    const link = links.get(key)
    const count = path.packet_count ?? path.sent
    const side = inbound ? 'in' : 'out'
    const lane = (link[side] ??= { ...path, packet_count: 0, routes: [] })
    lane.routes.push(path)
    lane.packet_count += count
    if (path.coverage === 'partial') lane.coverage = 'partial'
    link.count += count
    if (inbound) incoming += count
    else outgoing += count
  }
  for (const peer of signing.keys()) {
    if (!links.has(peer)) links.set(peer, { peer, count: 0 })
  }
  if (!links.size) return '<p class="blank">No routes match the current filters.</p>'
  const sorted = [...links.values()].sort(
    (a, b) => b.count - a.count || name(a.peer).localeCompare(name(b.peer)),
  )
  const pinned = sorted.filter((r) => signing.has(r.peer))
  const other = sorted.filter((r) => !signing.has(r.peer))
  const pages = Math.max(1, Math.ceil(other.length / 3))
  page = Math.max(0, Math.min(page, pages - 1))
  const visible = other.slice(page * 3, page * 3 + 3)
  const rows = [...pinned, ...visible]
  const height = Math.max(264, (pinned.length + Math.min(3, other.length)) * 76),
    mid = height / 2
  const peak = Math.max(
    1,
    ...Array.from(links.values(), (l) => Math.max(l.in?.packet_count || 0, l.out?.packet_count || 0)),
  )
  function lane(p, y, inbound, index) {
    if (!p) return ''
    const offset = inbound ? -13 : 13,
      end = y + offset,
      // Keep the origin inside the hub's 34-unit radius even on tall maps.
      start = mid + offset * 0.64 + (y - mid) * (22 / mid)
    const path = inbound
      ? `M301 ${end} H236 C165 ${end} 162 ${start} 67 ${start}`
      : `M67 ${start} C162 ${start} 165 ${end} 236 ${end} H301`
    const color = inbound ? inks[0] : inks[2]
    const count = p.packet_count ?? p.sent
    const one = p.coverage === 'partial'
    const multiple = p.routes.length > 1
    const peer = inbound ? p.source : p.destination
    const url = multiple ? '#chain/' + encodeURIComponent(id) + '/peer/' + encodeURIComponent(peer) : href(p)
    const label = `${name(p.source)} → ${name(p.destination)} · ${fmt(count)} packets · ${multiple ? fmt(p.routes.length) + ' routes' : esc(p.source_channel)} · ${one ? 'Partial' : 'Full'}`
    const strength = count / peak
    return `<a href="${url}" aria-label="${label}" class="lane"><title>${label}</title>
  <path d="${path}" stroke="transparent" stroke-width="21" fill="none"/>
  <path d="${path}" stroke="${color}" ${one ? 'stroke-dasharray="5 4"' : ''} stroke-opacity="${count ? 0.48 + 0.35 * strength : 0.22}" stroke-width="${1 + 2 * strength}" fill="none"/>
  ${animate && count ? `<circle r="3" fill="${color}"><animateMotion dur="3.6s" begin="-${index * 0.78 + (inbound ? 0.25 : 1.65)}s" repeatCount="indefinite" path="${path}"/></circle>` : ''}
  <g transform="translate(244 ${end})"><rect x="-32" y="-10" width="64" height="20" rx="6" fill="#101c29"/>
  <text text-anchor="middle" y="4" style="fill:${color}">${inbound ? '← ' : ''}${fmt(count)}${inbound ? '' : ' →'}</text></g></a>`
  }
  const nodes = rows
    .map(({ peer, in: inc, out }, i) => {
      const y = ((i + 0.5) * height) / rows.length - 8
      const one = [inc, out].some((p) => p?.coverage === 'partial')
      const url = peer === 'unknown' ? href(inc || out) : '#chain/' + encodeURIComponent(peer)
      const title = name(peer)
      const relay = signing.has(peer)
      const idle = !inc && !out
      const status = signing.get(peer) ? 'No packets seen' : 'No matched feed'
      const line = idle
        ? `<g class="idle-lane"><path d="M67 ${mid} C162 ${mid} 165 ${y} 295 ${y}" stroke="#74899f" fill="none"/>
          <rect x="163" y="${y - 11}" width="118" height="22" rx="6" fill="#101c29"/>
          <text x="222" y="${y + 4}" text-anchor="middle">${status}</text></g>`
        : ''
      const display =
        peer === 'unknown'
          ? 'Ch. ' + String(inc?.destination_channel || out.source_channel).replace('channel-', '')
          : title
      return (
        line +
        lane(inc, y, true, i) +
        lane(out, y, false, i) +
        `<a class="flow-peer${relay ? ' is-signing' : ''}" href="${url}" transform="translate(314 ${y})" aria-label="Open ${title} ${peer === 'unknown' ? 'route' : 'dashboard'}${relay ? ' · Signing peer' : ''}${idle ? ' · ' + status : ''}"><title>${title}${relay ? ' · Signing peer' : ''}</title>
  <circle class="ring" r="22" ${one ? 'stroke-dasharray="5 3"' : ''} stroke="${one ? inks[2] : tint(peer)}" fill="#111e30"/>${mark(peer)}
  ${relay ? '<circle cx="16" cy="-14" r="5" fill="var(--mint)" stroke="#101823" stroke-width="2"/>' : ''}
  <text class="chainname" text-anchor="middle" y="39" ${display.length > 13 ? 'textLength="105" lengthAdjust="spacingAndGlyphs"' : ''}>${display}</text></a>`
      )
    })
    .join('')
  return `${pinned.length ? `<div class="signing-key">${fmt(pinned.length)} signing peer${pinned.length === 1 ? '' : 's'}</div>` : ''}<div class="chain-map"><svg class="orbit" viewBox="0 0 374 ${height}" style="aspect-ratio:374/${height};max-height:${height}px" role="group" aria-label="Packets observed to and from ${name(id)}">
 ${nodes}<g transform="translate(62 ${mid})">
 <circle r="43" fill="none" stroke="${tint(id)}" stroke-opacity=".3" stroke-dasharray="2 5"/>
 <circle r="34" fill="#111e30" stroke="${tint(id)}"/><g transform="scale(1.55)">${mark(id)}</g>
 <text class="chainname" y="60" text-anchor="middle">${name(id)}</text></g></svg></div>
 ${pages > 1 ? `<div class="map-nav"><button class="link" data-action="map" data-val="prev" data-page="${page - 1}" ${page ? '' : 'disabled'}>Previous</button><span>${pinned.length ? 'Other links' : 'Links'} ${page * 3 + 1}–${page * 3 + visible.length} of ${other.length}</span><button class="link" data-action="map" data-val="next" data-page="${page + 1}" ${page === pages - 1 ? 'disabled' : ''}>Next</button></div>` : ''}
 <div class="routekey"><span><b class="mint">← ${fmt(incoming)}</b> Inbound</span><span>Outbound <b class="gold">${fmt(outgoing)} →</b></span></div>`
}

// Only named endpoints without a local reader belong in the remote index.
export function remoteChains(chains, paths) {
  const local = new Set(chains.map((c) => c.chain))
  const counts = new Map()
  for (const p of paths) {
    for (const id of [p.source, p.destination]) {
      if (id === 'unknown' || local.has(id)) continue
      counts.set(id, (counts.get(id) || 0) + (p.packet_count ?? p.sent))
    }
  }
  return [...counts].sort(([a, x], [b, y]) => y - x || a.localeCompare(b))
}
