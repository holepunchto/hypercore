const test = require('brittle')
const b4a = require('b4a')
const crypto = require('hypercore-crypto')

const Hypercore = require('../')
const { MerkleTree } = require('../lib/merkle-tree.js')
const { create, createStorage, createStored, replicate, unreplicate } = require('./helpers')

test('atomic - session', async function (t) {
  const core = await create(t)

  await core.append('hello')
  await core.append('world')

  const atom = core.state.storage.createAtom()

  const atomic = core.session({ atom })

  await atomic.append('edits!')

  t.alike(await atomic.get(0), b4a.from('hello'))
  t.alike(await atomic.get(1), b4a.from('world'))
  t.alike(await atomic.get(2), b4a.from('edits!'))
  t.alike(await atomic.seek(11), [2, 1])
  t.alike(atomic.byteLength, 16)
  t.alike(atomic.length, 3)

  await atomic.close()

  // nothing changed as it was atomic session
  t.alike(core.byteLength, 10)
  t.alike(core.length, 2)

  await core.close()
})

test('atomic - checkout session', async function (t) {
  const core = await create(t)

  await core.append('hello')
  await core.append('world')

  let truncates = 0
  let appends = 0

  core.on('append', () => appends++)
  core.on('truncate', () => truncates++)

  const atom = core.state.storage.createAtom()

  const atomic = core.session({ atom, checkout: 1 })
  await atomic.ready()

  await atomic.append('edits!')

  t.alike(await atomic.get(0), b4a.from('hello'))
  t.alike(await atomic.get(1), b4a.from('edits!'))
  t.alike(await atomic.seek(11), [2, 0])
  t.alike(atomic.byteLength, 11)
  t.alike(atomic.length, 2)

  // nothing changed as it was atomic session
  t.alike(core.byteLength, 10)
  t.alike(core.length, 2)

  t.is(appends, 0)
  t.is(truncates, 0)

  await atom.flush()

  t.alike(core.byteLength, 11)
  t.alike(core.length, 2)

  t.is(appends, 1)
  t.is(truncates, 1)

  await atomic.close()
  await core.close()
})

test('atomic - append', async function (t) {
  const core = await create(t)

  await core.append('hello')
  await core.append('world')

  const atom = core.state.storage.createAtom()

  const atomic = core.session({ atom })

  await atomic.append('edits!')

  t.alike(atomic.byteLength, 16)
  t.alike(atomic.length, 3)

  t.alike(core.byteLength, 10)
  t.alike(core.length, 2)

  await atom.flush()

  t.alike(core.byteLength, 16)
  t.alike(core.length, 3)

  await atomic.close()
  await core.close()
})

test('atomic - multiple flushes', async function (t) {
  const core = await create(t)

  await core.append('hello')
  await core.append('world')

  const atom = core.state.storage.createAtom()

  const atomic = core.session({ atom })

  await atomic.append('edits!')

  t.alike(atomic.byteLength, 16)
  t.alike(atomic.length, 3)

  t.alike(core.byteLength, 10)
  t.alike(core.length, 2)

  await atom.flush()

  t.alike(core.byteLength, 16)
  t.alike(core.length, 3)

  await atomic.append('more')

  t.alike(atomic.byteLength, 20)
  t.alike(atomic.length, 4)

  t.alike(core.byteLength, 16)
  t.alike(core.length, 3)

  await atom.flush()

  t.alike(core.byteLength, 20)
  t.alike(core.length, 4)

  await atomic.close()
  await core.close()
})

test('atomic - across cores', async function (t) {
  const core = await create(t)
  const core2 = await create(t)

  let appends = 0

  t.is(core.length, 0)
  t.is(core.writable, true)
  t.is(core.readable, true)

  core.on('append', function () {
    appends++
  })

  const atom = core.state.storage.createAtom()

  const a1 = core.session({ atom })
  const a2 = core2.session({ atom })

  await a1.append('1.1')
  await a1.append('1.2')
  await a2.append('2.2')

  t.is(a1.length, 2)
  t.is(a2.length, 1)

  t.is(core.length, 0)
  t.is(core2.length, 0)

  t.is(core.core.bitfield.get(0), false)
  t.is(core2.core.bitfield.get(0), false)

  t.is(appends, 0)

  await atom.flush()

  t.is(core.length, 2)
  t.is(core2.length, 1)

  t.is(core.core.bitfield.get(0), true)
  t.is(core2.core.bitfield.get(0), true)

  t.is(appends, 1)

  await a1.close()
  await a2.close()

  await core.close()
  await core2.close()
})

test('atomic - overwrite', async function (t) {
  const core = await create(t)
  const core2 = await create(t)

  await core.append('hello')
  await core.append('world')

  await core2.append('hello')

  t.is(core.length, 2)
  t.is(core2.length, 1)

  const draft = core.session({ name: 'writer' })
  const draft2 = core2.session({ name: 'writer' })

  await draft.append('all the way')

  await draft2.append('back')
  await draft2.append('to the')
  await draft2.append('beginning')

  const atom = core.state.storage.createAtom()

  const a1 = core.session({ atom })
  const a2 = core2.session({ atom })

  await a1.commit(draft, { treeLength: core.length })
  await a2.commit(draft2, { treeLength: core2.length })

  t.is(a1.length, 3)
  t.is(a2.length, 4)

  t.is(core.length, 2)
  t.is(core2.length, 1)

  await atom.flush()

  t.is(core.length, 3)
  t.is(core2.length, 4)

  await draft.close()
  await draft2.close()

  await a1.close()
  await a2.close()

  await core.close()
  await core2.close()
})

test('atomic - user data', async function (t) {
  const core = await create(t)

  await core.setUserData('hello', 'world')

  t.alike(await core.getUserData('hello'), b4a.from('world'))

  const atom = core.state.storage.createAtom()

  const atomic = core.session({ atom })
  await atomic.setUserData('hello', 'done')

  t.alike(await atomic.getUserData('hello'), b4a.from('done'))
  t.alike(await core.getUserData('hello'), b4a.from('world'))

  await atom.flush()

  t.alike(await core.getUserData('hello'), b4a.from('done'))

  await atomic.close()
  await core.close()
})

test('atomic - append and user data', async function (t) {
  const core = await create(t)

  await core.setUserData('hello', 'world')

  t.is(core.length, 0)
  t.alike(await core.getUserData('hello'), b4a.from('world'))

  const atom = core.state.storage.createAtom()

  const atomic = core.session({ atom })

  await atomic.setUserData('hello', 'done')
  await atomic.append('append')

  t.alike(await core.getUserData('hello'), b4a.from('world'))
  t.alike(await atomic.getUserData('hello'), b4a.from('done'))

  t.is(core.length, 0)
  t.is(atomic.length, 1)

  await atom.flush()

  t.is(core.length, 1)
  t.alike(await core.getUserData('hello'), b4a.from('done'))

  await atomic.close()
  await core.close()
})

test('atomic - overwrite and user data', async function (t) {
  const storage = await createStorage(t)

  const core = new Hypercore(storage)
  const core2 = new Hypercore(storage)

  await core.ready()
  await core2.ready()

  await core.append('hello')
  await core.append('world')

  await core2.append('hello')

  t.is(core.length, 2)
  t.is(core2.length, 1)
  t.alike(await core.getUserData('hello'), null)
  t.alike(await core.getUserData('goodbye'), null)

  const draft = core.session({ name: 'writer' })
  const draft2 = core2.session({ name: 'writer' })

  await draft.append('all the way')

  await draft2.append('back')
  await draft2.append('to the')
  await draft2.append('beginning')

  const atom = core.state.storage.createAtom()

  const a1 = core.session({ atom })
  const a2 = core2.session({ atom })

  await a1.commit(draft, { treeLength: core.length, atom })
  await a2.commit(draft2, { treeLength: core2.length, atom })

  await a1.setUserData('hello', 'world', { atom })
  await a2.setUserData('goodbye', 'everybody', { atom })

  t.is(core.length, 2)
  t.is(core2.length, 1)

  t.is(a1.length, 3)
  t.is(a2.length, 4)

  t.alike(await core.getUserData('hello'), null)
  t.alike(await core.getUserData('goodbye'), null)

  t.alike(await a1.getUserData('hello'), b4a.from('world'))
  t.alike(await a2.getUserData('goodbye'), b4a.from('everybody'))

  await atom.flush()

  t.is(core.length, 3)
  t.is(core2.length, 4)

  t.alike(await core.getUserData('hello'), b4a.from('world'))
  t.alike(await core2.getUserData('goodbye'), b4a.from('everybody'))

  await a1.close()
  await a2.close()

  await draft.close()
  await draft2.close()

  await core.close()
  await core2.close()
})

test('atomic - truncate', async function (t) {
  const core = await create(t)

  await core.append('hello')
  await core.append('world')

  const atom = core.state.storage.createAtom()

  const atomic = core.session({ atom })

  await atomic.truncate(1)

  t.alike(core.byteLength, 10)
  t.alike(core.length, 2)

  t.alike(atomic.byteLength, 5)
  t.alike(atomic.length, 1)

  t.alike(await atomic.get(0), b4a.from('hello'))
  t.alike(await atomic.get(1, { wait: false }), null)
  t.alike(await atomic.seek(6, { wait: false }), null)

  await atom.flush()

  t.alike(core.byteLength, 5)
  t.alike(core.length, 1)

  await atomic.close()
  await core.close()
})

// not supported yet
test.skip('draft truncate then append', async function (t) {
  const core = await create(t)

  await core.append('hello')
  await core.append('world')

  const atom = core.state.storage.createAtom()

  const atomic = core.session({ atom })

  await atomic.truncate(1)
  await atomic.append('other')
  await atomic.append('data')

  t.alike(core.byteLength, 10)
  t.alike(core.length, 2)
  t.alike(await core.get(2, { wait: false }), null)

  t.alike(atomic.byteLength, 14)
  t.alike(atomic.length, 3)

  t.alike(await atomic.get(0), b4a.from('hello'))
  t.alike(await atomic.get(1), b4a.from('other'))
  t.alike(await atomic.get(2), b4a.from('data'))
  t.alike(await atomic.seek(11), [2, 1])

  await atom.flush()

  // nothing changed as it was a draft
  t.alike(core.byteLength, 14)
  t.alike(core.length, 3)
  t.alike(await core.get(2), b4a.from('data'))

  await atomic.close()
  await core.close()
})

test('atomic - flush to wrong parent', async function (t) {
  const storage = await createStorage(t)

  const a = new Hypercore(storage)

  await a.append('hello')
  await a.append('world')

  const session = a.session({ name: 'session' })
  await session.ready()

  const atom = a.state.storage.createAtom()

  const atomic = session.session({ atom })
  await atomic.append('trigger')

  const keyPair = crypto.keyPair()
  const manifest = {
    prologue: {
      hash: await a.state.hash(),
      length: a.state.length
    },
    signers: [{ publicKey: keyPair.publicKey }]
  }

  const key = Hypercore.key(manifest)

  const b = new Hypercore(storage, { key, manifest })
  await b.ready()

  await b.core.copyPrologue(a.state)

  await session.state.moveTo(b, b.length)

  const signature = b.core.verifier.sign(atomic.state.createTreeBatch(), keyPair)
  await t.exception(b.state.commit(atomic.state, { signature }), /AssertionError/)

  await t.exception(atom.flush())

  await t.execution(MerkleTree.getRoots(session.state, session.length))

  await a.close()
  await b.close()
})

test('atomic - snapshot while atomic session closes during flush', async function (t) {
  const core = await create(t)
  await core.append('hello')

  const atom = core.state.storage.createAtom()
  const atomic = core.session({ atom })
  await atomic.append('world')

  const flushing = atom.flush().catch(() => {})
  const snap = core.snapshot()
  const ready = snap.ready()

  await new Promise((resolve) => setImmediate(resolve))
  await atomic.close()

  await t.execution(ready)
  await flushing

  await snap.close()
})

test('atomic - flush does not revert blocks the parent got meanwhile', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b'])

  const open = await createStored(t)
  let b = await open(a.key)
  await b.ready()

  const streams = replicate(a, b, t)
  await b.download({ start: 0, end: 2 }).done()

  const atom = b.state.storage.createAtom()
  const atomic = b.session({ atom })
  await atomic.ready()

  await a.append(['c', 'd', 'e'])
  await b.download({ start: 2, end: 5 }).done()
  t.is(b.length, 5)

  await atom.flush()
  t.is(b.length, 5, 'not reverted in memory')

  await atomic.close()
  await unreplicate(streams)
  await b.close()

  b = await open(a.key)
  await b.ready()
  t.is(b.length, 5, 'not reverted on disk')

  await b.close()
})

test('atomic - flush keeps a fork the parent got meanwhile', async function (t) {
  const open = await createStored(t)
  let core = await open()
  await core.append(['a', 'b'])

  const atom = core.state.storage.createAtom()
  const atomic = core.session({ atom })
  await atomic.ready()

  await core.truncate(core.length)
  t.is(core.fork, 1)

  await atom.flush()
  t.is(core.fork, 1, 'fork kept in memory')

  await atomic.close()
  await core.close()

  core = await open()
  await core.ready()
  t.is(core.length, 2)
  t.is(core.fork, 1, 'fork kept on disk')

  await core.close()
})

test('atomic - flush does not revert an append in flight on the parent', async function (t) {
  const open = await createStored(t)
  let core = await open()
  await core.append(['a', 'b'])

  const atom = core.state.storage.createAtom()
  const atomic = core.session({ atom })
  await atomic.ready()

  const flush = core.state.flush
  let flushing = null
  core.state.flush = function () {
    const flushed = flush.call(this)
    if (flushing === null) flushing = atom.flush()
    return flushed
  }

  await core.append('c')
  await flushing
  t.is(core.length, 3, 'not reverted in memory')

  await atomic.close()
  await core.close()

  core = await open()
  await core.ready()
  t.is(core.length, 3, 'not reverted on disk')

  await core.close()
})

test('atomic - flush keeps an append whose postappend throws', async function (t) {
  const core = await create(t)
  await core.append(['a', 'b'])

  const atom = core.state.storage.createAtom()
  const atomic = core.session({ atom })
  await atomic.ready()

  const postappend = () => Promise.reject(new Error('postappend'))

  await t.exception(atomic.append('c', { postappend }), /postappend/)
  await atom.flush()

  t.is(atomic.length, 3)
  t.is(core.length, 3)

  await atomic.close()
})
