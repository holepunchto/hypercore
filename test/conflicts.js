const test = require('brittle')
const b4a = require('b4a')
const crypto = require('hypercore-crypto')
const { MerkleTree } = require('../lib/merkle-tree')
const { create, replicate, unreplicate } = require('./helpers')

test.skip('one forks', async function (t) {
  // NOTE: skipped because this test occasionally (~1/100) flakes
  // because one of the 'conflict' events never emits
  // due to a lifecycle issue (when closing all sessions
  // on a core in reaction to the conflict)
  t.plan(3)

  const a = await create(t)
  await a.append(['a', 'b', 'c', 'd', 'e'])

  a.core.name = 'a'

  const b = await create(t, a.key)
  b.core.name = 'b'

  const c = await create(t, { keyPair: a.core.header.keyPair })
  await c.append(['a', 'b', 'c', 'd', 'f', 'e'])
  c.core.name = 'c'

  const streams = replicate(a, b, t)

  // Note: 'conflict' can be emitted more than once (no guarantees on that)
  c.once('conflict', function (length) {
    t.is(length, 5, 'conflict at 5 seen by c')
  })

  b.once('conflict', function (length) {
    t.is(length, 5, 'conflict at 5 seen by b')
  })

  await b.get(2)

  await unreplicate(streams)

  replicate(c, b, t)

  await t.exception(b.get(4))
})

test('valid proof at a length with missing local roots is not a conflict', async function (t) {
  const keyPair = crypto.keyPair()

  const src = await create(t)
  await src.append('a')

  const manifest = {
    signers: [{ publicKey: keyPair.publicKey }],
    prologue: { hash: b4a.from(await src.core.state.hash()), length: 1 }
  }

  const a = await create(t, { manifest, keyPair })
  await a.append(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'])

  const b = await create(t, { manifest })

  replicate(a, b, t)

  await b.get(0)
  await b.get(7)

  t.is(b.length, 8)

  const state = a.core.state
  const prologue = state.prologue

  // generate the proof without the prologue clamping the upgrade
  state.prologue = null
  const rx = state.storage.read()
  const p = MerkleTree.proof(state, rx, {
    block: null,
    hash: null,
    seek: null,
    upgrade: { start: 0, length: 5 }
  })
  rx.tryFlush()
  const proof = await (await p).settle()
  state.prologue = prologue

  proof.manifest = a.core.header.manifest

  t.is(proof.upgrade.length, 5)
  t.is(await b.core.checkConflict(proof, null), false)
  t.is(b.core.header.frozen, false)

  await b.get(4)
  t.is(await b.core.checkConflict(proof, null), false)
})
