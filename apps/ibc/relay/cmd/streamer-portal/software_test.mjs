import test from 'node:test'
import assert from 'node:assert/strict'
import { softwarePanel, identityDetails, rankLabel, softwareDetails } from './web/software.js'

const leg = (count) => ({ count, samples: 0 })
const w = { chain: 'phoenix-1', signer: 'terra1abc' }
const second = { chain: 'secret-4', signer: 'secret1abc' }
const group = {
  memo: '<relay>',
  label: '<relay>',
  software: 'Hermes',
  wallets: [w, second],
  chains: ['phoenix-1', 'secret-4'],
  receive: leg(2),
  ack: leg(1),
}
const extra = {
  ...group,
  software: 'Unknown',
  wallets: [w],
  memo: '',
  label: w.signer,
  receive: leg(0),
}
const name = (id) => id
test('distinct wallets and groups, signing chain labels and coverage of attributed legs', () => {
  const scope = {
    active_relayers: 2,
    total: { receive: leg(3), ack: leg(2) },
    software: [group, extra],
    groups: [group, extra, { ...group, memo: 'other' }],
    relayers: [w, second],
  }
  const html = softwarePanel(scope, name)
  for (const expected of [
    '75.0%',
    '25.0%',
    '4 of 5',
    '2</b> active relayers',
    '2</b> signing wallets',
    'aria-label="secret-4"',
  ])
    assert.ok(html.includes(expected), expected)
})
test('wallet details include matching memos only, user strings escaped', () => {
  const details = identityDetails(
    { ...w, receive: leg(2), ack: leg(0) },
    [group, extra, { ...group, memo: 'wrong', wallets: [second] }],
    name,
  )
  assert.match(details, /&lt;relay&gt;/)
  assert.match(details, /No verified memo/)
  assert.doesNotMatch(details, /wrong|<relay>/)
  assert.match(rankLabel(group, 1, name), /&lt;relay&gt;/)
  assert.match(identityDetails(group, [], name), /secret1abc/)
  assert.match(
    softwareDetails(
      { ...group, paths: [{ source: 'A', destination: 'B', receive: leg(2), ack: leg(1) }] },
      name,
      () => '#test',
    ),
    /href="#test"/,
  )
})
test('empty and unattributed states differ', () => {
  const html = (n) => softwarePanel({ receive: leg(n), ack: leg(0), groups: [], relayers: [] }, name)
  assert.match(html(0), /No receives/)
  assert.match(html(1), /No signing wallets/)
})
test('memo samples show their provenance, count and missing records without injecting markup', () => {
  const html = softwareDetails(
    {
      ...group,
      software: 'Unknown',
      examples: [
        { chain: 'secret-4', text: '<script>example</script>', rpc: true, count: 5 },
        { chain: 'phoenix-1', text: 'label', rpc: false, count: 1 },
      ],
      unavailable: 2,
    },
    name,
    () => '#',
  )
  for (const expected of [
    'Public RPC',
    'Verified',
    'secret-4 · 5 legs',
    'phoenix-1 · 1 leg',
    '&lt;script&gt;',
    'No memo text available for 2 legs',
  ])
    assert.ok(html.includes(expected), expected)
  assert.doesNotMatch(html, /<script>/)
})

test('signed denominator and observed denominator include different coverage', () => {
  const panel = softwarePanel({ total: {receive: leg(3), ack: leg(2)},
    discovered: [{receive: leg(5), ack: leg(0)}], discovery_truncated: true,
    software:[group,extra], relayers:[w,second] }, name)
  assert.match(panel,/75.0%/)
  assert.match(panel,/30.0% of observed/)
  assert.match(panel,/4 of 10/)
  assert.match(panel,/Coverage is incomplete/)
})
test('operator rows show a directory claim and escape the display name', () => {
  const r = {...group, source:'SmartStake', id:'0123456789ABCDEF', name:'<owner>'}
  assert.match(rankLabel(r,0,name), /&lt;owner&gt;/)
  assert.match(identityDetails(r,[],name), /relayers\/0123456789ABCDEF.json/)
})

test('operator and signer coverage stay separate across passive routes', () => {
  const panel = softwarePanel({ total: {receive: leg(0), ack: leg(0)},
    discovered: [{receive: leg(3), ack: leg(2)}],
    operators: [{...group,id:'listed'}, extra], software:[group,extra], relayers:[w,second] }, name)
  assert.match(panel,/3 matched an operator/)
  assert.match(panel,/1 leg with unlisted wallets/)
  assert.match(panel,/1 leg without a signer/)
  assert.doesNotMatch(panel,/on configured routes/)
})

test('only operator buttons reference hidden, escaped source descriptions', () => {
  const row = { ...group, name: 'PFC', id: 'pfc', source: 'SmartStake + <local>' }
  const html = rankLabel(row, 3, name)
  assert.match(html, /aria-describedby="operator-source-3"/)
  assert.match(html, /<bdi>PFC<\/bdi><small>2 wallets<\/small><\/button>/)
  assert.match(html, /id="operator-source-3" role="tooltip"[^>]* hidden>Source · SmartStake \+ &lt;local&gt;/)
  assert.doesNotMatch(html.split('</button>')[0], /SmartStake/)
  assert.match(rankLabel({ ...row, id: '', source: 'Unlisted wallet' }, 1, name), /hidden>Source · Unlisted wallet/)
  assert.match(rankLabel(group, 1, name), /Hermes · 2 wallets/)
  assert.doesNotMatch(rankLabel(w, 1, name), /aria-describedby/)
})

test('unknown software examples match chain and signer and exclude shared memo counts', () => {
  const scope = {
    groups: [extra, { ...extra, wallets: [second] }, { ...extra, memo: 'unrecognized', receive: leg(20) }],
    operators: [
      { id: 'known', name: '<listed>', wallets: [w] },
      { id: 'other', name: 'Wrong chain', wallets: [{ ...second, chain: w.chain }] },
    ],
  }
  const html = softwareDetails(extra, name, () => '#', scope)
  assert.match(html, /1 of 2 legs match a named operator/)
  assert.match(html, /&lt;listed&gt;/)
  assert.match(html, /Unlisted wallet/)
  assert.doesNotMatch(html, /Wrong chain|<listed>/)
  assert.doesNotMatch(softwareDetails(group, name, () => '#', scope), /Wallets without/)
})

test('unknown reasons distinguish unavailable, verified empty, excluded and unknown labels', () => {
  const row = {...extra, receive: leg(9), missing_memo: 4, empty_memo: 3,
    excluded_memo: 1, unrecognised_software: 2, unavailable: 8}
  const op = {...extra, id:'candidate-one', source:'Relay memo', name:'One (candidate)'}
  const panel = softwarePanel({...row, software:[row], operators:[op]},name)
  for (const [label, count] of [['Missing memo',4],['Empty memo',3],['Unrecognised software',2],['Excluded memo',1]])
    assert.ok(panel.includes(label+'</span><b>'+count+'</b>'))
  assert.match(panel,/0 matched an operator/)
  assert.match(panel,/1 leg with candidate operators/)
  assert.match(identityDetails(op,[],name),/provisional/)
  const dialog = softwareDetails(row,name,()=>'',{groups:[extra],operators:[op]})
  assert.match(dialog,/verified transaction has no memo/)
  assert.doesNotMatch(dialog,/No memo text available for 8/)
  assert.match(dialog,/0 of 1 leg matches/)
})
