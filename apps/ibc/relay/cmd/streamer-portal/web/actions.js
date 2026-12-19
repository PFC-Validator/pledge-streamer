import * as wallet from './wallet.js'
import { esc, logo } from './visuals.js'

let cfg, open, toast, fresh, session, refresh
const $ = (s) => document.querySelector(s)
const chain = (id) => cfg.chains.find((c) => c.id === id)
const option = (id, label) => '<option value="' + esc(id) + '">' + esc(label) + '</option>'
const coin = (c) => '<span class="coin">' + logo(c.id) + esc(c.name) + '</span>'
const line = (label, value) =>
  '<div class="step"><span class="muted">' +
  esc(label) +
  '</span><div class="detail">' +
  esc(value) +
  '</div></div>'
const btn = (id, label, primary = false) =>
  '<button type="button" data-wallet="' +
  id +
  '" class="' +
  (primary ? 'primary' : '') +
  '">' +
  esc(label) +
  '</button>'
const note = '<p class="bad" role="alert" data-wallet="error"></p>'
const state = (id) =>
  cfg.demo
    ? 'Demo mode · Wallet actions are disabled.'
    : !fresh(id)
      ? 'Waiting for fresh observations on ' + id + '.'
      : ''
const button = (id) => $('#sheet [data-wallet="' + id + '"]')
const names = { recv: 'Receive packet', ack: 'Relay acknowledgement', timeout: 'Relay timeout' }
function guard(...ids) {
  for (const id of ids) if (state(id)) throw new Error(state(id))
}
function update(s) {
  session = s
  $('#connect').textContent = s ? s.address.slice(0, 9) + '…' + s.address.slice(-5) : 'Connect wallet'
  refresh?.()
}
export function init(config, show, notify, ready) {
  cfg = config
  open = show
  toast = notify
  fresh = ready
  wallet.configure(cfg.chains || [])
  for (const event of ['keplr_keystorechange', 'leap_keystorechange'])
    window.addEventListener(event, () => {
      if (session) {
        update(null)
        $('#dialog').close()
        toast('Account changed. Reconnect your wallet.')
      }
    })
}
function run(b, fn) {
  b.onclick = async () => {
    const err = button('error')
    if (err) err.textContent = ''
    b.disabled = true
    try {
      await fn()
    } catch (e) {
      if (err?.isConnected) err.textContent = e.message
      else toast(e.message)
    } finally {
      b.disabled = false
    }
  }
}
function picker(preferred, done) {
  if (cfg.demo)
    return open(
      'Wallet preview',
      '<p>Wallet actions are off in this demo. Use a connected portal to sign with Keplr or Leap.</p>',
    )
  const list = cfg.chains.filter((c) => c.rest && c.gasPrice && (!preferred || preferred.id === c.id))
  open(
    'Connect wallet',
    '<div class="stack"><p>Choose an extension and approve access to your public account. Every payment needs a separate signature.</p>' +
      (list.length
        ? '<label>Network · ' +
          esc(cfg.environment) +
          '<select data-wallet="chain">' +
          list.map((c) => option(c.id, c.name + ' · ' + c.id)).join('') +
          '</select></label><div class="duo">' +
          btn('keplr', 'Keplr') +
          btn('leap', 'Leap') +
          '</div>'
        : '<p>No wallet networks configured.</p>') +
      (session
        ? line(session.provider, session.address) + btn('disconnect', 'Disconnect from portal')
        : '') +
      note +
      '</div>',
  )
  if (session)
    button('disconnect').onclick = () => {
      update(null)
      $('#dialog').close()
    }
  if (!list.length) return
  for (const name of ['leap', 'keplr'])
    run(button(name), async () => {
      const c = chain(button('chain').value)
      guard(c.id)
      const source = button(name)
      const s = await wallet.connect(name, c)
      if (!source.isConnected || !$('#dialog').open) return
      update(s)
      $('#dialog').close()
      if (done) done()
    })
}
export function choose() {
  picker()
}
function usable(c, kind) {
  return kind === 'fund' ? c.feeAddress : c.routes?.length
}
export function page(kind) {
  const fund = kind === 'fund',
    choices = cfg.chains.filter((c) => usable(c, kind))
  return (
    '<div class="split"><section class="panel box stack"><div class="heading"><h2>' +
    (fund ? 'Contribute to relay fees' : 'Send across chains') +
    '</h2><small>' +
    esc(cfg.demo ? 'Demo' : cfg.environment) +
    '</small></div>' +
    (!choices.length && !cfg.demo
      ? '<p>No eligible ' + (fund ? 'fee wallets' : 'transfer paths') + ' configured.</p>'
      : '<form id="wallet-form" class="form"><div class="' +
        (fund ? 'stack' : 'duo') +
        '"><label>' +
        (fund ? 'Fee wallet network' : 'From') +
        '<select name="source">' +
        (choices.length ? choices : cfg.chains).map((c) => option(c.id, c.name)).join('') +
        '</select></label>' +
        (fund ? '' : '<label>To<select name="route"></select></label>') +
        '</div>' +
        '<div id="wallet-path" class="stack"></div><label>Amount<input required name="amount" inputmode="decimal" autocomplete="off" placeholder="0.00"></label>' +
        '<small id="wallet-balance"></small>' +
        (fund
          ? ''
          : '<label>Recipient address<input required name="recipient" autocomplete="off" spellcheck="false"></label>') +
        '<p role="status" id="wallet-message" class="gold"></p><button type="submit" data-wallet="prepare" class="primary">Connect wallet</button></form>') +
    '</section><section class="panel box stack">' +
    (fund
      ? '<h2>Relayer balances</h2><p>Your contribution goes directly to the listed fee account. The operator controls these funds. Contributions are final.</p><div>' +
        (cfg.demo ? cfg.chains : choices)
          .map(
            (c) =>
              '<div class="step">' +
              coin(c) +
              '<div class="detail" data-balance="' +
              esc(c.id) +
              '">' +
              (cfg.demo ? 'Demo only' : fresh(c.id) ? 'Loading…' : 'Unavailable') +
              '</div></div>',
          )
          .join('') +
        '</div>'
      : '<h2>Transfer timeline</h2><div>' +
        line('01 · Send', 'Sign on the source chain') +
        line('02 · Receive', 'Delivered by a relayer') +
        line('03 · Acknowledge', 'Recorded on the source') +
        '</div><p>Send the native asset on the selected channel. The destination receives an IBC voucher. If delivery expires after 10 minutes, a timeout proof is required to refund the transfer.</p>') +
    '<a class="link" href="#packets">Explore packets →</a></section></div>'
  )
}
export function bind(kind) {
  const form = $('#wallet-form')
  refresh = null
  if (!form) return
  const fund = kind === 'fund',
    f = form.elements
  const source = () => chain(f.source.value)
  const route = () => source()?.routes?.[Number(f.route?.value)]
  const error = $('#wallet-message')
  let version = 0
  if (session && [...f.source.options].some((o) => o.value === session.chain.id))
    f.source.value = session.chain.id
  if (fund && !cfg.demo)
    for (const node of document.querySelectorAll('[data-balance]')) {
      const c = chain(node.dataset.balance)
      if (fresh(c.id))
        wallet
          .balance(c, c.feeAddress)
          .then((b) => (node.textContent = b + ' ' + c.symbol))
          .catch(() => (node.textContent = 'Unavailable'))
    }
  refresh = () => {
    if (!form.isConnected) return
    const c = source(),
      n = ++version
    if (!c) return
    const r = route(),
      d = chain(r?.destination),
      connected = session?.chain.id === c.id
    const message =
      state(c.id) ||
      (!fund && (!d ? 'No route available.' : state(d.id))) ||
      (!c.rest || !c.gasPrice ? 'Wallet service unavailable.' : '')
    error.textContent = message
    $('#wallet-path').innerHTML = fund
      ? line('Fee address', c.feeAddress || 'Unavailable')
      : d
        ? '<div class="step">' +
          coin(c) +
          '<span class="muted">' +
          esc(r.channel) +
          ' →</span>' +
          coin(d) +
          '</div>'
        : ''
    f.amount.placeholder = '0.00 ' + c.symbol
    if (!fund) f.recipient.placeholder = (d?.prefix || '') + '1…'
    const b = form.querySelector('button')
    b.textContent = cfg.demo
      ? 'Demo · Signing disabled'
      : connected
        ? fund
          ? 'Review contribution'
          : 'Review transfer'
        : 'Connect wallet'
    b.disabled = !!message
    b.formNoValidate = !connected
    const label = $('#wallet-balance')
    label.textContent = 'Native asset · ' + c.symbol
    if (connected && !message)
      wallet
        .balance(c, session.address)
        .then((x) => {
          if (n === version) label.textContent = 'Available · ' + x + ' ' + c.symbol
        })
        .catch(() => {
          if (n === version) label.textContent = 'Balance unavailable'
        })
  }
  function setRoutes() {
    if (!fund) {
      f.route.innerHTML = (source()?.routes || [])
        .map((r, i) => option(i, chain(r.destination)?.name || r.destination))
        .join('')
      f.recipient.value = ''
    }
    refresh()
  }
  f.source.onchange = () => {
    f.amount.value = ''
    setRoutes()
  }
  if (!fund)
    f.route.onchange = () => {
      f.recipient.value = ''
      refresh()
    }
  setRoutes()
  form.onsubmit = async (e) => {
    e.preventDefault()
    const c = source(),
      r = route(),
      n = version
    if (cfg.demo || !c) return
    const b = form.querySelector('button')
    try {
      guard(c.id, ...(fund ? [] : [r.destination]))
      if (session?.chain.id !== c.id) return picker(c)
      b.disabled = true
      error.textContent = 'Simulating network fees…'
      const review = await wallet.prepare(session, {
        kind,
        amount: f.amount.value.trim(),
        recipient: f.recipient?.value.trim(),
        destination: r?.destination,
        channel: r?.channel,
      })
      if (n === version && form.isConnected) {
        error.textContent = ''
        confirmReview(review)
      }
    } catch (e) {
      error.textContent = e.message
    } finally {
      if (n === version) b.disabled = Boolean(state(c.id) || (!fund && state(r.destination)))
    }
  }
}
function confirmReview(r) {
  const c = r.chain,
    units = ' ' + c.symbol
  const title =
    r.kind === 'transfer' ? 'Transfer' : r.kind === 'fund' ? 'Contribution' : names[r.action]
  open(
    'Review transaction',
    '<div class="stack"><div>' +
      line(title, cfg.environment) +
      line('Signing network', c.id) +
      line('Account', r.address) +
      (r.channel
        ? line('Path', (r.source || c.id) + ' → ' + r.destination) + line('Source channel', r.channel)
        : '') +
      (r.sequence
        ? line('Packet', '#' + r.sequence) +
          line('Client updates', r.updates) +
          (r.client ? line('Client ID', r.client) : '')
        : line('Recipient', r.recipient) + line('Amount', r.amount + units)) +
      (r.timeout ? line('Delivery deadline', new Date(r.timeout).toLocaleString()) : '') +
      line('Gas limit', r.gas.toLocaleString()) +
      line('Network fee', r.fee + units) +
      line('Total debit', r.total + units) +
      '</div>' +
      '<small>Review expires at ' +
      esc(new Date(r.expiresAt).toLocaleTimeString()) +
      '. Verify the details in your wallet.</small>' +
      note +
      btn('sign', 'Sign and broadcast', true) +
      '</div>',
  )
  const b = button('sign')
  run(b, async () => {
    guard(c.id, r.destination, r.source || c.id)
    if (session?.address !== r.address) throw new Error('Reconnect the original account.')
    try {
      const { hash } = await wallet.submit(r)
      receipt(c, hash, false)
    } catch (e) {
      if (e.hash) receipt(c, e.hash, true)
      else throw e
    } finally {
      b.remove()
    }
  })
}
function receipt(c, hash, unknown) {
  open(
    'Transaction status',
    '<div class="stack"><p data-wallet="status" role="status">' +
      (unknown
        ? 'Broadcast uncertain. Check the hash before retrying.'
        : 'Submitted. Waiting for block inclusion.') +
      '</p>' +
      line(c.name, hash) +
      btn('lookup', 'Check status') +
      note +
      '<a class="link" data-wallet="packets" href="#packets">Explore packets →</a></div>',
  )
  button('packets').onclick = () => $('#dialog').close()
  const status = button('status')
  run(button('lookup'), async () => {
    const r = await wallet.lookup(c, hash)
    status.textContent =
      r.status === 'pending'
        ? 'Not indexed yet. Check again before retrying.'
        : r.status === 'failed'
          ? 'Failed at height ' + r.height + ' with code ' + r.code + '.'
          : 'Committed at height ' + r.height + (r.sequence ? ' · Packet #' + r.sequence : '')
  })
  button('lookup').click()
}

export function recover(p, action) {
  const c = chain(action === 'recv' ? p.destination : p.source)
  if (!c || !Object.hasOwn(names, action)) return
  const id = action === 'ack' ? p.write_ack_height : p.send_height
  const title = names[action]
  const unavailable =
    state(p.source) ||
    state(p.destination) ||
    (!id || ![p.source, p.destination].every((x) => cfg.recovery?.includes(x))
      ? 'Proof service unavailable for this packet.'
      : '')
  if (unavailable) return open(title, '<p>' + esc(unavailable) + '</p>')
  if (session?.chain.id !== c.id) return picker(c, () => recover(p, action))
  open(
    title,
    '<div class="stack">' +
      line('Packet', '#' + p.sequence) +
      line('Route', p.source + ' → ' + p.destination) +
      '<p>You pay the network fee on ' +
      esc(c.name) +
      '. The portal checks the packet proof and prepares an unsigned transaction.</p>' +
      note +
      btn('recover', 'Verify and estimate fee', true) +
      '</div>',
  )
  const b = button('recover')
  run(b, async () => {
    guard(p.source, p.destination)
    const req = {
      action,
      src: p.source,
      dst: p.destination,
      src_channel: p.source_channel,
      dst_channel: p.destination_channel,
      sequence: String(p.sequence),
      height: String(id),
      signer: session.address,
    }
    const res = await fetch('/api/recovery', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(req),
      signal: AbortSignal.timeout(25000),
    })
    const packet = await res.json()
    if (!res.ok) throw new Error(packet.error || 'Proof unavailable.')
    if (!Object.keys(req).every((k) => req[k] === packet[k]))
      throw new Error('Proof response differs from request.')
    const review = await wallet.prepare(session, { kind: 'recovery', packet })
    if (b.isConnected && $('#dialog').open) confirmReview(review)
  })
}

// Recheck reader eligibility without replacing inputs during a refresh.
export function refreshEligibility() {
  refresh?.()
}
