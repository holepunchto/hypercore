const uncaughts = require('uncaughts')
const test = require('brittle')
const crypto = require('hypercore-crypto')
const c = require('compact-encoding')
const b4a = require('b4a')
const IdEnc = require('hypercore-id-encoding')
const { create, createStorage } = require('./helpers')

const Hypercore = require('../')

test('sessions - can create writable sessions from a read-only core', async function (t) {
  t.plan(5)

  const storage = await createStorage(t)
  const keyPair = crypto.keyPair()
  const core = new Hypercore(storage, keyPair.publicKey, {
    valueEncoding: 'utf-8'
  })
  await core.ready()
  t.absent(core.writable)

  const session = core.session({ keyPair })
  await session.ready()

  t.ok(session.writable)

  try {
    await core.append('hello')
    t.fail('should not have appended to the read-only core')
  } catch {
    t.pass('read-only core append threw correctly')
  }

  try {
    await session.append('world')
    t.pass('session append did not throw')
  } catch {
    t.fail('session append should not have thrown')
  }

  t.is(core.length, 1)

  await session.close()
  await core.close()
})

test('sessions - custom valueEncoding on session', async function (t) {
  const storage = await createStorage(t)
  const core1 = new Hypercore(storage)
  await core1.append(c.encode(c.raw.json, { a: 1 }))

  const core2 = core1.session({ valueEncoding: 'json' })
  await core2.append({ b: 2 })

  t.alike(await core2.get(0), { a: 1 })
  t.alike(await core2.get(1), { b: 2 })

  await core2.close()
  await core1.close()
})

test('sessions - truncate a checkout session', async function (t) {
  const storage = await createStorage(t)
  const core = new Hypercore(storage)

  for (let i = 0; i < 10; i++) await core.append(b4a.from([i]))

  const atom = storage.createAtom()

  const session = core.session({ checkout: 7, atom })
  await session.ready()

  t.is(session.length, 7)

  await session.truncate(5, session.fork)

  t.is(session.length, 5)

  await session.append(b4a.from('hello'))

  await session.close()
  await core.close()
})

test.skip('session on a from instance does not inject itself to other sessions', async function (t) {
  const a = await create(t, {})

  const b = new Hypercore({ core: a.core, encryptionKey: null })
  await b.ready()

  const c = new Hypercore({ core: a.core, encryptionKey: null })
  await c.ready()
  await c.setEncryptionKey(b4a.alloc(32))

  const d = new Hypercore({ core: a.core, encryptionKey: null })
  await d.ready()

  t.absent(a.encryption)
  t.absent(b.encryption)
  t.ok(c.encryption)
  t.absent(d.encryption)

  await b.close()
  await c.close()
  await d.close()
})

test('sessions - cannot set checkout if name not set', async function (t) {
  const storage = await createStorage(t)
  const core = new Hypercore(storage)
  await core.append('Block0')

  t.exception(
    () => core.session({ checkout: 0 }),
    /Checkouts are only supported on atoms or named sessions/
  )

  t.execution(() => core.session({ checkout: 0, name: 'named' }), 'sanity check on happy path')

  await core.close()
})

test('sessions - error includes discovery key', async function (t) {
  const storage = await createStorage(t)
  const core = new Hypercore(storage)
  await core.append('Block0')

  const discKey = IdEnc.normalize(core.discoveryKey)
  try {
    core.session({ checkout: 0 })
    t.fail('Should throw')
  } catch (e) {
    t.is(e.message.includes(discKey), true)
  }

  await core.close()
})

test('sessions - checkout breaks prologue', async function (t) {
  const storage = await createStorage(t)
  const storage2 = await createStorage(t)

  uncaughts.on(noop)

  const core = new Hypercore(storage)

  for (let i = 0; i < 10; i++) await core.append(b4a.from([i]))

  const prologued = new Hypercore(storage2, {
    manifest: {
      ...core.manifest,
      prologue: {
        hash: await core.treeHash(),
        length: core.length
      }
    }
  })

  await prologued.ready()
  await prologued.core.copyPrologue(core.state)

  let session
  try {
    session = prologued.session({ name: 'fail', checkout: 7 })
    await session.ready()
    t.fail()
  } catch (err) {
    t.pass()
  }

  await session.close()
  await prologued.close()
  await core.close()

  uncaughts.off(noop)
})

test('core.activeSessions', async (t) => {
  const core = await create(t)

  t.is(core.core.activeSessions, 1, 'includes itself')

  const s = core.session()
  t.teardown(() => s.close())
  t.is(core.core.activeSessions, 2, 'increments w/ new sessions')

  const weakSession = core.session({ weak: true })
  t.is(core.core.activeSessions, 2, 'weak doesnt change activeSessions')

  t.alike(
    core.core.allSessions(),
    [core, s, weakSession],
    'core.allSessions() includes weak as well'
  )

  const orphaned = new Promise((resolve) => weakSession.on('orphaned', resolve))

  await core.close()
  await s.close()

  await t.execution(orphaned)
})

test('re-opening the core from an orphaned listener stops onidle', async (t) => {
  const db = await createStorage(t)
  const core = Hypercore.createCore(db) // autoClose: false, like corestore

  let idle = 0
  core.onidle = () => {
    idle++
  }

  const s = new Hypercore(null, null, { core })
  await s.ready()

  const weakSession = s.session({ weak: true })
  await weakSession.ready()

  let revived = null
  const onorphaned = () => {
    revived = new Hypercore(null, null, { core }) // the owner takes a strong ref back
  }
  weakSession.on('orphaned', onorphaned)

  await s.close()

  t.is(core.activeSessions, 1, 'the listener re-opened the core')
  t.is(core.orphaned, false, 'no longer orphaned')
  t.is(idle, 0, 'onidle not called while a session is open')

  // otherwise closing it just opens another one
  weakSession.off('orphaned', onorphaned)

  await revived.ready()
  await revived.close()
  await weakSession.close()

  t.is(core.activeSessions, 0, 'no sessions left open')

  await core.close()
  await db.close()
})

test('weak sessions cannot make strong sessions', async (t) => {
  const core = await create(t)

  const weakSession = core.session({ weak: true })
  await weakSession.ready()

  t.exception(() => weakSession.session({ weak: false }), /Cannot make a strong session/)
  t.exception(() => weakSession.session({ weak: null }), /Cannot make a strong session/)

  const inherited = weakSession.session()
  await inherited.ready()
  t.is(inherited.weak, true, 'inherits weak')
  t.is(core.core.activeSessions, 1, 'only the main session is active')

  await inherited.close()
  await weakSession.close()
})

function noop() {}

test('sessions - createRequest resolves from the outside', async function (t) {
  const core = await create(t)

  const req = core.createRequest({ oncancel: () => t.fail('should not cancel') })
  t.is(core.activeRequests.length, 1)

  req.resolve('hello')
  t.is(await req.promise, 'hello')
  t.is(core.activeRequests.length, 0)

  const failing = core.createRequest()
  failing.reject(new Error('nope'))
  await t.exception(failing.promise, /nope/)
  t.is(core.activeRequests.length, 0)
})

test('sessions - createRequest is cancelled when the session closes', async function (t) {
  t.plan(5)

  const core = await create(t)
  const session = core.session()
  await session.ready()

  const other = core.createRequest()

  const req = session.createRequest({
    oncancel(err) {
      t.is(err.code, 'REQUEST_CANCELLED')
    }
  })

  const p = req.promise.catch((err) => err)
  await session.close()

  t.is((await p).code, 'REQUEST_CANCELLED')
  t.is(core.activeRequests.length, 1, 'other session is untouched')

  req.resolve('too late')

  other.resolve(true)
  t.ok(await other.promise)

  t.exception(() => session.createRequest(), /closed session/)
})

test('sessions - createRequest timeout', async function (t) {
  t.plan(2)

  const core = await create(t)

  const req = core.createRequest({
    timeout: 10,
    oncancel(err) {
      t.is(err.code, 'REQUEST_TIMEOUT')
    }
  })

  try {
    await req.promise
  } catch (err) {
    t.is(err.code, 'REQUEST_TIMEOUT')
  }
})
