const test = require('brittle')
const b4a = require('b4a')
const NoiseSecretStream = require('@hyperswarm/secret-stream')
const {
  create,
  createStorage,
  createStored,
  replicate,
  unreplicate,
  eventFlush,
  replicateDebugStream
} = require('./helpers')
const { makeStreamPair } = require('./helpers/networking.js')
const crypto = require('hypercore-crypto')
const { once } = require('events')
const Hypercore = require('../')

const DEBUG = false

test('basic replication get', async function (t) {
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  const b = await create(t, a.key)

  let d = 0
  b.on('download', () => d++)

  replicate(a, b, t)

  await b.get(0)
  await b.get(3)

  t.is(d, 2)
})

test('basic replication get (sparse)', async function (t) {
  const a = await create(t)

  const batch = []
  for (let i = 0; i < 100_000; i++) batch.push('#' + i)
  await a.append(batch)

  const b = await create(t, a.key)
  const c = await create(t, a.key)

  replicate(a, b, t)

  await b.get(0)
  await b.get(3)
  await b.get(55555)

  t.pass('b ready')

  replicate(b, c, t)

  await c.get(0)
  t.pass('c got 0')

  await c.get(3)
  t.pass('c got 3')

  await c.get(55555)
  t.pass('c got 55555')
})

test('basic replication download', async function (t) {
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  const b = await create(t, a.key)

  let d = 0
  b.on('download', () => d++)

  replicate(a, b, t)

  const r = b.download({ start: 0, end: a.length })

  await r.done()

  t.is(d, 5)
})

test('basic replication stats', async function (t) {
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  const b = await create(t, a.key)

  const aStats = a.core.replicator.stats
  const bStats = b.core.replicator.stats

  t.is(aStats.wireSync.rx, 0, 'wireSync init 0')
  t.is(aStats.wireSync.tx, 0, 'wireSync init 0')
  t.is(aStats.wireRequest.rx, 0, 'wireRequests init 0')
  t.is(aStats.wireRequest.tx, 0, 'wireRequests init 0')
  t.is(aStats.wireData.rx, 0, 'wireData init 0')
  t.is(aStats.wireData.tx, 0, 'wireData init 0')
  t.is(aStats.wireWant.rx, 0, 'wireWant init 0')
  t.is(aStats.wireWant.tx, 0, 'wireWant init 0')
  t.is(aStats.wireBitfield.rx, 0, 'wireBitfield init 0')
  t.is(aStats.wireBitfield.tx, 0, 'wireBitfield init 0')
  t.is(aStats.wireRange.rx, 0, 'wireRange init 0')
  t.is(aStats.wireRange.tx, 0, 'wireRange init 0')
  t.is(aStats.wireExtension.rx, 0, 'wireExtension init 0')
  t.is(aStats.wireExtension.tx, 0, 'wireExtension init 0')
  t.is(aStats.wireCancel.rx, 0, 'wireCancel init 0')
  t.is(aStats.wireCancel.tx, 0, 'wireCancel init 0')
  t.is(aStats.hotswaps, 0, 'hotswaps init 0')
  t.is(aStats.invalidData, 0, 'invalid data init 0')
  t.is(aStats.invalidRequests, 0, 'invalid requests init 0')
  t.is(aStats.backoffs, 0, 'backoffs init 0')
  t.is(aStats.notAvailableBackoffs, 0, 'notAvailableBackoffs init 0')

  const initStatsLength = [...Object.keys(aStats)].length
  t.is(initStatsLength, 14, 'Expected amount of stats')

  replicate(a, b, t)

  b.get(10).catch(() => {}) // does not exist (for want messages0)
  const r = b.download({ start: 0, end: a.length })

  await r.done()

  const aPeerStats = a.core.replicator.peers[0].stats
  t.alike(
    aPeerStats,
    aStats,
    'same stats for peer as entire replicator (when there is only 1 peer)'
  )

  t.ok(aStats.wireSync.rx > 0, 'wiresync incremented')
  t.is(aStats.wireSync.rx, bStats.wireSync.tx, 'wireSync received == transmitted')

  t.ok(aStats.wireRequest.rx > 0, 'wireRequests incremented')
  t.is(aStats.wireRequest.rx, bStats.wireRequest.tx, 'wireRequests received == transmitted')

  t.ok(bStats.wireData.rx > 0, 'wireRequests incremented')
  t.is(aStats.wireData.tx, bStats.wireData.rx, 'wireData received == transmitted')

  t.ok(aStats.wireWant.rx > 0, 'wireWant incremented')
  t.is(bStats.wireWant.tx, aStats.wireWant.rx, 'wireWant received == transmitted')

  t.ok(bStats.wireRange.rx > 0, 'wireRange incremented')
  t.is(aStats.wireRange.tx, bStats.wireRange.rx, 'wireRange received == transmitted')

  // extension messages
  const aExt = a.registerExtension('test-extension', {
    encoding: 'utf-8'
  })
  aExt.send('hello', a.peers[0])
  await new Promise((resolve) => setImmediate(resolve))
  t.ok(bStats.wireExtension.rx > 0, 'extension incremented')
  t.is(aStats.wireExtension.tx, bStats.wireExtension.rx, 'extension received == transmitted')

  // bitfield messages
  await b.clear(1)
  const c = await create(t, a.key)
  replicate(c, b, t)
  c.get(1).catch(() => {})
  await new Promise((resolve) => setTimeout(resolve, 1000))
  await c.core.storage.db.idle()
  const cStats = c.core.replicator.stats
  t.ok(cStats.wireBitfield.rx > 0, 'bitfield incremented')
  t.is(bStats.wireBitfield.tx, cStats.wireBitfield.rx, 'bitfield received == transmitted')

  t.is(initStatsLength, [...Object.keys(aStats)].length, 'No stats were dynamically added')

  await a.close()
  await b.close()
  await c.close()
})

test('invalidRequest stat', async function (t) {
  // Note: warnings about replication stream errors are expected
  // for this test, since we force them
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])
  const b = await create(t, a.key)
  replicate(a, b, t)

  await b.get(0) // to get them replicating

  const peerForB = b.replicator.peers[0]
  const peerForA = a.replicator.peers[0]

  const invalidReq = {
    peer: peerForB,
    rt: 0,
    id: 1,
    fork: 0,
    block: { index: 0, nodes: 2 },
    hash: null,
    seek: { bytes: 1, padding: 1 }, // invalid to both seek and block when upgrading
    upgrade: { start: 0, length: 2 },
    manifest: false,
    priority: 1,
    timestamp: 1754412092523,
    elapsed: 0
  }

  b.replicator._inflight.add(invalidReq)
  peerForB.wireRequest.send(invalidReq)

  // a backs off before answering, so wait for the answer
  await waitForBackoffs(peerForB, 1)

  t.is(a.core.replicator.stats.invalidRequests, 1)
  t.is(peerForA.stats.invalidRequests, 1)
  t.is(peerForB.stats.backoffs, 1)

  await a.close()
  await b.close()
})

test('paused peer requesting a cleared block', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b', 'c'])

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.get(0)

  a.replicator.peers[0].paused = true
  await a.clear(2)

  await t.exception(b.get(2, { timeout: 500 }), /REQUEST_TIMEOUT/)
  t.ok(b.replicator.peers[0].stats.notAvailableBackoffs > 0, 'answered with no data')
})

test('invalidRequests backoff (slow)', async function (t) {
  // Note: warnings about replication stream errors are expected
  // for this test, since we force them
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])
  const b = await create(t, a.key)
  replicate(a, b, t)

  await b.get(0) // to get them replicating

  const peerForB = b.replicator.peers[0]
  const peerForA = a.replicator.peers[0]

  for (let i = 0; i < 50; i++) {
    const invalidReq = {
      peer: peerForB,
      rt: 0,
      id: 1 + i,
      fork: 0,
      block: { index: 0, nodes: 2 },
      hash: null,
      seek: { bytes: 1, padding: 1 }, // invalid to both seek and block when upgrading
      upgrade: { start: 0, length: 2 },
      manifest: false,
      priority: 1,
      timestamp: 1754412092523,
      elapsed: 0
    }

    b.replicator._inflight.add(invalidReq)
    peerForB.wireRequest.send(invalidReq)
  }

  // a backs off before answering, so wait for the answers
  await waitForBackoffs(peerForB, 50)

  t.is(a.core.replicator.stats.invalidRequests, 50)
  t.is(peerForA.stats.invalidRequests, 50)
  t.is(peerForB.stats.backoffs, 50)
  t.is(peerForB.paused, true)

  await a.close()
  await b.close()
})

test('basic downloading is set immediately after ready', async function (t) {
  t.plan(2)

  const createA = await createStored(t)
  const a = await createA()

  a.on('ready', function () {
    t.ok(a.core.replicator.downloading)
  })

  const createB = await createStored(t)
  const b = await createB({ active: false })

  b.on('ready', function () {
    t.absent(b.core.replicator.downloading)
  })

  t.teardown(async () => {
    await a.close()
    await b.close()
  })
})

test('basic replication from fork', async function (t) {
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])
  await a.truncate(4)
  await a.append('e')

  t.is(a.fork, 1)

  const b = await create(t, a.key)

  replicate(a, b, t)

  let d = 0
  b.on('download', () => d++)

  const r = b.download({ start: 0, end: a.length })

  await r.done()

  t.is(d, 5)
  t.is(a.fork, b.fork)
})

test('eager replication from bigger fork', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  await a.append(['a', 'b', 'c', 'd', 'e', 'g', 'h', 'i', 'j', 'k'])
  await a.truncate(4)
  await a.append(['FORKED', 'g', 'h', 'i', 'j', 'k'])

  // replication has to start here so that fork is not set in upgrade
  replicate(a, b, t)

  t.is(a.fork, 1)

  let d = 0
  b.on('download', () => d++)

  const r = b.download({ start: 0, end: a.length })
  await r.done()

  t.is(d, a.length)
  t.is(a.fork, b.fork)
})

test('eager replication of updates per default', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  replicate(a, b, t)

  const appended = new Promise((resolve) => {
    b.on('append', function () {
      t.pass('appended')
      resolve()
    })
  })

  await a.append(['a', 'b', 'c', 'd', 'e', 'g', 'h', 'i', 'j', 'k'])
  await appended
})

test('bigger download range', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  replicate(a, b, t)

  for (let i = 0; i < 20; i++) await a.append('data')

  const downloaded = new Set()

  b.on('download', function (index) {
    downloaded.add(index)
  })

  const r = b.download({ start: 0, end: a.length })
  await r.done()

  t.is(b.length, a.length, 'same length')
  t.is(downloaded.size, a.length, 'downloaded all')
})

test('high latency reorg', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  const s = replicate(a, b, t, { teardown: false })

  for (let i = 0; i < 50; i++) await a.append('data')

  {
    const r = b.download({ start: 0, end: a.length })
    await r.done()
  }

  s[0].destroy()
  s[1].destroy()

  await a.truncate(30)

  for (let i = 0; i < 50; i++) await a.append('fork')

  replicate(a, b, t)

  {
    const r = b.download({ start: 0, end: a.length })
    await r.done()
  }

  let same = 0

  for (let i = 0; i < a.length; i++) {
    const ba = await a.get(i)
    const bb = await b.get(i)
    if (b4a.equals(ba, bb)) same++
  }

  t.is(a.fork, 1)
  t.is(a.fork, b.fork)
  t.is(same, 80)
})

test('remote truncation rejects every pending get on a removed block', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  await a.append(['a', 'b', 'c', 'd', 'e', 'f'])

  const s = replicate(a, b, t)
  await b.get(0)
  await unreplicate(s)

  let rejected = 0
  for (let i = 0; i < 3; i++) {
    b.get(4).then(
      () => t.fail('should not resolve'),
      (err) => {
        if (err.code === 'SNAPSHOT_NOT_AVAILABLE') rejected++
      }
    )
  }

  // each get reads storage first, so wait until all three are attached as requests
  while (b.activeRequests.length < 3) await eventFlush()

  await a.truncate(2)

  const truncated = new Promise((resolve) => b.once('truncate', resolve))
  replicate(a, b, t)
  await truncated
  await eventFlush()

  t.is(b.fork, 1)
  t.is(rejected, 3, 'all pending gets rejected')
})

test('invalid signature fails', async function (t) {
  t.plan(3)

  const a = await create(t, null)
  const b = await create(t, a.key)

  a.core.verifier = {
    sign() {
      return b4a.alloc(64)
    },
    verify(s, sig) {
      return false
    }
  }

  b.on('verification-error', function (err) {
    t.is(err.code, 'INVALID_SIGNATURE')
    t.is(b.replicator.stats.invalidData, 1)
    t.is(b.peers[0].stats.invalidData, 1)
  })

  await a.append(['a', 'b', 'c', 'd', 'e'])

  replicate(a, b, t)
})

test('invalid capability fails', async function (t) {
  t.plan(2)

  const a = await create(t)
  const b = await create(t)

  b.core.discoveryKey = a.discoveryKey

  await a.append(['a', 'b', 'c', 'd', 'e'])

  const [s1, s2] = replicate(a, b, t)

  s1.on('error', (err) => {
    t.ok(err, 'stream closed')
  })

  // TODO: move this to the verification-error handler like above...
  s2.on('error', (err) => {
    t.is(err.code, 'INVALID_CAPABILITY')
  })

  return new Promise((resolve) => {
    let missing = 2

    s1.on('close', onclose)
    s2.on('close', onclose)

    function onclose() {
      if (--missing === 0) resolve()
    }
  })
})

test('only replicates when remote can connect the proofs', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key, { eagerUpgrade: false })
  const c = await create(t, a.key)

  replicate(a, b, t)

  await a.append('0')
  await b.get(0)

  await a.append('1')
  await a.append('2')
  await a.append('3')
  await a.append('4')
  await a.append('5')
  await a.append('6')
  await a.append('7')

  {
    const s = replicate(a, c, t)
    await c.get(7)
    await unreplicate(s)
  }

  replicate(b, c, t)

  t.is(b.length, 1)
  t.is(c.length, 8)
  t.is(a.length, 8)

  let ok = false
  setTimeout(async () => {
    ok = true
    await b.update({ wait: true })
  }, 750)

  await c.get(0)
  t.ok(ok)

  await b.get(1)
  await a.append('8')
  await a.append('9')
  await a.append('10')
  await a.append('11')
  await a.append('12')
  await a.append('13')
  await a.append('14')
  await a.append('15')

  {
    const s = replicate(a, c, t)
    await c.get(15)
    await unreplicate(s)
  }

  t.is(b.length, 8)
  await c.get(1)
})

test('update with zero length', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  replicate(a, b, t)

  await b.update() // should not hang
  t.is(b.length, 0)
})

test('basic multiplexing', async function (t) {
  const a1 = await create(t)
  const a2 = await create(t)

  const b1 = await create(t, a1.key)
  const b2 = await create(t, a2.key)

  const a = a1.replicate(a2.replicate(true, { keepAlive: false }))
  const b = b1.replicate(b2.replicate(false, { keepAlive: false }))

  a.pipe(b).pipe(a)

  await a1.append('hi')
  t.alike(await b1.get(0), b4a.from('hi'))

  await a2.append('ho')
  t.alike(await b2.get(0), b4a.from('ho'))

  a.destroy()
  b.destroy()
})

test('async multiplexing', async function (t) {
  const a1 = await create(t)
  const b1 = await create(t, a1.key)

  const a = a1.replicate(true, { keepAlive: false })
  const b = b1.replicate(false, { keepAlive: false })

  a.pipe(b).pipe(a)

  const a2 = await create(t)
  await a2.append('ho')

  const b2 = await create(t, a2.key)

  // b2 doesn't replicate immediately.
  a2.replicate(a)
  await eventFlush()
  b2.replicate(b)

  await new Promise((resolve) => b2.once('peer-add', resolve))

  t.is(b2.peers.length, 1)
  t.alike(await b2.get(0), b4a.from('ho'))

  a.destroy()
  b.destroy()
})

test('multiplexing with external noise stream', async function (t) {
  const a1 = await create(t)
  const a2 = await create(t)

  const b1 = await create(t, a1.key)
  const b2 = await create(t, a2.key)

  const n1 = new NoiseSecretStream(true)
  const n2 = new NoiseSecretStream(false)
  n1.rawStream.pipe(n2.rawStream).pipe(n1.rawStream)

  const s1 = a1.replicate(n1, { keepAlive: false })
  const s2 = a2.replicate(n1, { keepAlive: false })
  const s3 = b1.replicate(n2, { keepAlive: false })
  const s4 = b2.replicate(n2, { keepAlive: false })

  await a1.append('hi')
  t.alike(await b1.get(0), b4a.from('hi'))

  await a2.append('ho')
  t.alike(await b2.get(0), b4a.from('ho'))

  s1.destroy()
  s2.destroy()
  s3.destroy()
  s4.destroy()
})

test('multiplexing with createProtocolStream (ondiscoverykey is not called)', async function (t) {
  t.plan(2)

  const a1 = await create(t)
  const a2 = await create(t)

  const b1 = await create(t, a1.key)
  const b2 = await create(t, a2.key)

  const n1 = new NoiseSecretStream(true)
  const n2 = new NoiseSecretStream(false)
  n1.rawStream.pipe(n2.rawStream).pipe(n1.rawStream)

  const stream1 = Hypercore.createProtocolStream(n1, {
    ondiscoverykey: function (discoveryKey) {
      t.fail()
    }
  })
  const stream2 = Hypercore.createProtocolStream(n2, {
    ondiscoverykey: function (discoveryKey) {
      t.fail()
    }
  })

  const s1 = a1.replicate(stream1, { keepAlive: false })
  const s2 = a2.replicate(stream1, { keepAlive: false })
  const s3 = b1.replicate(stream2, { keepAlive: false })
  const s4 = b2.replicate(stream2, { keepAlive: false })

  await a1.append('hi')
  t.alike(await b1.get(0), b4a.from('hi'))

  await a2.append('ho')
  t.alike(await b2.get(0), b4a.from('ho'))

  s1.destroy()
  s2.destroy()
  s3.destroy()
  s4.destroy()
})

test('multiplexing with createProtocolStream (ondiscoverykey is called)', async function (t) {
  t.plan(4)

  const a1 = await create(t)
  const a2 = await create(t)

  const b1 = await create(t, a1.key)
  const b2 = await create(t, a2.key)

  const n1 = new NoiseSecretStream(true)
  const n2 = new NoiseSecretStream(false)
  n1.rawStream.pipe(n2.rawStream).pipe(n1.rawStream)

  const stream1 = Hypercore.createProtocolStream(n1, {
    ondiscoverykey: function (discoveryKey) {
      if (b4a.equals(a1.discoveryKey, discoveryKey)) {
        a1.replicate(stream1, { keepAlive: false })
        t.pass()
      }

      if (b4a.equals(a2.discoveryKey, discoveryKey)) {
        a2.replicate(stream1, { keepAlive: false })
        t.pass()
      }
    }
  })
  const stream2 = Hypercore.createProtocolStream(n2, {
    ondiscoverykey: function (discoveryKey) {
      t.fail()
    }
  })

  const s1 = b1.replicate(stream2, { keepAlive: false })
  const s2 = b2.replicate(stream2, { keepAlive: false })

  await a1.append('hi')
  t.alike(await b1.get(0), b4a.from('hi'))

  await a2.append('ho')
  t.alike(await b2.get(0), b4a.from('ho'))

  s1.destroy()
  s2.destroy()
})

test('seeking while replicating', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  replicate(a, b, t)

  await a.append(['hello', 'this', 'is', 'test', 'data'])

  t.alike(await b.seek(6), [1, 1])
})

test('seek with no wait', async function (t) {
  t.plan(2)

  const a = await create(t)
  const b = await create(t, a.key)

  replicate(a, b, t)

  t.is(await a.seek(6, { wait: false }), null)

  await a.append(['hello', 'this', 'is', 'test', 'data'])

  t.alike(await a.seek(6, { wait: false }), [1, 1])
})

test('seek with timeout', async function (t) {
  t.plan(1)

  const a = await create(t)

  try {
    await a.seek(6, { timeout: 1 })
    t.fail('should have timeout')
  } catch (err) {
    t.is(err.code, 'REQUEST_TIMEOUT')
  }
})

test('seek with session options', async function (t) {
  t.plan(3)

  const a = await create(t)

  const s1 = a.session({ wait: false })

  t.is(await s1.seek(6), null)
  await s1.append(['hello', 'this', 'is', 'test', 'data'])
  t.alike(await s1.seek(6, { wait: false }), [1, 1])

  await s1.close()

  const s2 = a.session({ timeout: 1 })

  try {
    await s2.seek(100)
    t.fail('should have timeout')
  } catch (err) {
    t.is(err.code, 'REQUEST_TIMEOUT')
  }

  await s2.close()
})

test('multiplexing multiple times over the same stream', async function (t) {
  const a1 = await create(t)

  await a1.append('hi')

  const b1 = await create(t, a1.key)

  const n1 = new NoiseSecretStream(true)
  const n2 = new NoiseSecretStream(false)

  n1.rawStream.pipe(n2.rawStream).pipe(n1.rawStream)

  const s1 = a1.replicate(n1, { keepAlive: false })
  const s2 = b1.replicate(n2, { keepAlive: false })
  const s3 = b1.replicate(n2, { keepAlive: false })

  t.ok(await b1.update({ wait: true }), 'update once')
  t.absent(await a1.update({ wait: true }), 'writer up to date')
  t.absent(await b1.update({ wait: true }), 'update again')

  t.is(b1.length, a1.length, 'same length')

  s1.destroy()
  s2.destroy()
  s3.destroy()
})

test('destroying a stream and re-replicating works', async function (t) {
  const core = await create(t)

  while (core.length < 33) await core.append(b4a.from('#' + core.length))

  const clone = await create(t, core.key)

  let s1 = core.replicate(true, { keepAlive: false })
  let s2 = clone.replicate(false, { keepAlive: false })

  s1.pipe(s2).pipe(s1)

  await s2.opened

  const all = []
  for (let i = 0; i < 33; i++) {
    all.push(clone.get(i))
  }

  clone.once('download', function () {
    // simulate stream failure in the middle of bulk downloading
    s1.destroy()
  })

  await new Promise((resolve) => s1.once('close', resolve))

  // retry
  s1 = core.replicate(true, { keepAlive: false })
  s2 = clone.replicate(false, { keepAlive: false })

  s1.pipe(s2).pipe(s1)

  const blocks = await Promise.all(all)

  t.is(blocks.length, 33, 'downloaded 33 blocks')

  s1.destroy()
  s2.destroy()
})

test('replicate discrete range', async function (t) {
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  const b = await create(t, a.key)

  let d = 0
  b.on('download', () => d++)

  replicate(a, b, t)

  const r = b.download({ blocks: [0, 2, 3] })
  await r.done()

  t.is(d, 3)
  t.alike(await b.get(0), b4a.from('a'))
  t.alike(await b.get(2), b4a.from('c'))
  t.alike(await b.get(3), b4a.from('d'))
})

test('replicate discrete empty range', async function (t) {
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  const b = await create(t, a.key)

  let d = 0
  b.on('download', () => d++)

  replicate(a, b, t)

  const r = b.download({ blocks: [] })

  await r.done()

  t.is(d, 0)
})

test('get with { wait: false } returns null if block is not available', async function (t) {
  const a = await create(t)

  await a.append('a')

  const b = await create(t, a.key, { valueEncoding: 'utf-8' })

  replicate(a, b, t)

  t.is(await b.get(0, { wait: false }), null)
  t.is(await b.get(0), 'a')
})

test('request cancellation regression', async function (t) {
  t.plan(2)

  const a = await create(t)
  const b = await create(t, a.key)

  let errored = 0

  // do not connect the two

  b.get(0).catch(onerror)
  b.get(1).catch(onerror)
  b.get(2).catch(onerror)

  // have to wait for the storage lookup here, TODO: add a flush sort of api for testing this
  await new Promise((resolve) => setTimeout(resolve, 500))

  // No explict api to trigger this (maybe we add a cancel signal / abort controller?) but cancel get(1)
  b.activeRequests[1].context.detach(b.activeRequests[1])

  await b.close()

  t.is(b.activeRequests.length, 0)
  t.is(errored, 3)

  function onerror() {
    errored++
  }
})

test('findingPeers makes update wait for first peer', async function (t) {
  t.plan(2)

  const a = await create(t)
  const b = await create(t, a.key)

  await a.append('hi')

  t.is(await b.update(), false)

  const done = b.findingPeers()

  const u = b.update()
  await eventFlush()

  replicate(a, b, t)

  t.is(await u, true)
  done()
})

test('findingPeers + done makes update return false if no peers', async function (t) {
  t.plan(2)

  const a = await create(t)
  const b = await create(t, a.key)

  await a.append('hi')

  t.is(await b.update(), false)

  const done = b.findingPeers()

  const u = b.update()
  await eventFlush()

  done()
  t.is(await u, false)
})

test('update wait resolves when unsynced peer closes without inflight', async function (t) {
  t.plan(2)

  const a = await create(t)
  const b = await create(t, a.key)

  let streams = null
  let update = null

  const peerAdded = new Promise((resolve) => {
    b.once('peer-add', () => {
      update = b.update({ wait: true })

      Promise.resolve().then(() => {
        resolve(unreplicate(streams))
      })
    })
  })

  streams = replicate(a, b, t, { teardown: false })

  await peerAdded

  let timer = null
  const timeout = new Promise((resolve) => {
    timer = setTimeout(resolve, 250, null)
  })

  const result = await Promise.race([update, timeout])
  clearTimeout(timer)

  t.not(result, null, 'update resolved')
  t.is(result, false, 'no upgrade was available')
})

test.skip('can disable downloading from a peer', async function (t) {
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  const b = await create(t, a.key, { valueEncoding: 'utf-8' })
  const c = await create(t, a.key, { valueEncoding: 'utf-8' })

  const [aStream] = replicate(b, a, t)
  replicate(b, c, t)
  replicate(a, c, t)

  {
    const r = c.download({ start: 0, end: a.length })
    await r.done()
  }

  const aPeer = b.peers[0].stream.rawStream === aStream ? b.peers[0] : b.peers[1]

  aPeer.setDownloading(false)

  let aUploads = 0
  let cUploads = 0

  c.on('upload', function () {
    cUploads++
  })
  a.on('upload', function () {
    aUploads++
  })

  {
    const r = b.download({ start: 0, end: a.length })
    await r.done()
  }

  t.is(aUploads, 0)
  t.is(cUploads, a.length)
})

test('contiguous length', async function (t) {
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])
  t.is(a.contiguousLength, 5, 'a has all blocks')

  const b = await create(t, a.key)
  t.is(b.contiguousLength, 0)

  replicate(a, b, t)

  await b.download({ blocks: [0, 2, 4] }).done()
  t.is(b.contiguousLength, 1, 'b has 0 through 1')

  await b.download({ blocks: [1] }).done()
  t.is(b.contiguousLength, 3, 'b has 0 through 2')

  await b.download({ blocks: [3] }).done()
  t.is(b.contiguousLength, 5, 'b has all blocks')
})

test('contiguous length after fork', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  const s = replicate(a, b, t, { teardown: false })

  await a.append(['a', 'b', 'c', 'd', 'e'])

  await unreplicate(s)

  await a.truncate(2)
  await a.append('f')
  t.is(a.contiguousLength, 3, 'a has all blocks after fork')

  replicate(a, b, t)

  await b.download({ start: 0, end: a.length }).done()
  t.is(b.contiguousLength, 3, 'b has all blocks after fork')
})

test('one inflight request to a peer per block', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  let uploads = 0
  a.on('upload', function (index) {
    if (index === 2) uploads++
  })

  await a.append(['a', 'b', 'c', 'd', 'e'])

  replicate(a, b, t)

  await eventFlush()

  const r1 = b.get(2)
  await Promise.resolve()
  const r2 = b.get(2)

  await r1
  await r2

  t.is(uploads, 1)
})

test.skip('non-sparse replication', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  replicate(a, b, t)

  const download = t.test('download')

  download.plan(6)

  let contiguousLength = 0

  b
    // The tree length should be updated to the full length when the first block
    // is downloaded.
    .once('download', () => download.is(b.core.tree.length, 5))

    // When blocks are downloaded, the reported length should always match the
    // contiguous length.
    .on('download', (i) => {
      download.is(b.length, b.contiguousLength, `block ${i}`)
    })

    // Appends should only be emitted when the contiguous length is updated and
    // never when it's zero.
    .on('append', () => {
      if (contiguousLength >= b.contiguousLength) {
        download.fail('append emitted before contiguous length updated')
      }

      contiguousLength = b.contiguousLength
    })

  await download

  t.is(contiguousLength, b.length)
})

test('big download range', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)
  const c = await create(t, a.key)
  const d = await create(t, a.key)

  replicate(a, b, t)
  replicate(b, c, t)
  replicate(c, d, t)
  replicate(b, d, t)

  const cnt = 10_000
  for (let i = 0; i < cnt; i++) await a.append('tick')

  const r1 = b.download({ start: 0, end: cnt })
  const r2 = c.download({ start: 0, end: cnt })
  const r3 = d.download({ start: 0, end: cnt })

  await r1.done()
  await r2.done()
  await r3.done()

  t.ok(b.contiguousLength, cnt)
  t.ok(c.contiguousLength, cnt)
  t.ok(d.contiguousLength, cnt)
})

test('big download range (non contig)', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)
  const c = await create(t, a.key)
  const d = await create(t, a.key)

  const cnt = 10_000
  const batch = []
  for (let i = 0; i < cnt; i++) batch.push('tick')
  await a.append(batch)
  await a.clear(0)

  replicate(a, b, t)
  replicate(b, c, t)
  replicate(c, d, t)
  replicate(b, d, t)

  const r1 = b.download({ start: 1, end: cnt })
  const r2 = c.download({ start: 1, end: cnt })
  const r3 = d.download({ start: 1, end: cnt })

  await r1.done()
  t.pass('b done')

  await r2.done()
  t.pass('c done')

  await r3.done()
  t.pass('d done')
})

test('download available blocks on non-sparse update', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  replicate(a, b, t)

  await a.append(['a', 'b', 'c', 'd', 'e'])
  await b.update()

  t.is(b.contiguousLength, b.length)
})

test('downloaded blocks are unslabbed if small', async function (t) {
  const a = await create(t)

  await a.append(Buffer.alloc(1))

  const b = await create(t, a.key)

  replicate(a, b, t)

  t.is(
    b.contiguousLength,
    0,
    'sanity check: we want to receive the downloaded buffer (not from fs)'
  )
  const block = await b.get(0)

  t.is(block.buffer.byteLength, 1, 'unslabbed block')
})

test('downloaded blocks are not unslabbed if bigger than half of slab size', async function (t) {
  const a = await create(t)

  // as of Node v26.3.0 Buffer.poolSize = 65536 so should be bigger than half, hence 33k
  const bufferSize = 33_000
  await a.append(Buffer.alloc(bufferSize))
  t.is(Buffer.poolSize < bufferSize * 2, true, 'Sanity check (adapt test if fails)')

  const b = await create(t, a.key)

  replicate(a, b, t)

  t.is(
    b.contiguousLength,
    0,
    'sanity check: we want to receive the downloaded buffer (not from fs)'
  )
  const block = await b.get(0)

  t.is(
    block.buffer.byteLength !== block.byteLength,
    true,
    'No unslab if big block' // slab includes the protomux frame
  )
})

test('a relay that cannot upgrade a peer still tells it its new length', async function (t) {
  const a = await create(t)
  const relay = await create(t, a.key)
  const b = await create(t, a.key)

  await a.append('a')
  let s = replicate(a, relay, t, { teardown: false })
  await relay.get(0)
  await unreplicate(s)

  // b holds only the roots of length 3, so neither it nor the relay can upgrade the other
  await a.append(['b', 'c'])
  s = replicate(a, b, t, { teardown: false })
  await b.update({ wait: true })
  await unreplicate(s)

  replicate(relay, b, t)

  await a.append(['d', 'e', 'f'])
  s = replicate(a, relay, t, { teardown: false })
  t.alike(await relay.get(5), b4a.from('f'))
  await unreplicate(s)

  s = replicate(a, b, t, { teardown: false })
  await b.update({ wait: true })
  await unreplicate(s)

  await t.execution(b.get(5, { timeout: 5000 }), 'b gets the block from the relay')
})

test('a relay that catches up with a peer at once still tells it its new length', async function (t) {
  let missed = 0

  // the two catch-ups race, so one setup only sometimes lands the remote's sync mid-check
  for (let i = 0; i < 10; i++) {
    const a = await create(t)
    const relay = await create(t, a.key)
    const b = await create(t, a.key)

    await a.append('a')
    let s = replicate(a, relay, t, { teardown: false })
    await relay.get(0)
    await unreplicate(s)

    await a.append(['b', 'c'])
    s = replicate(a, b, t, { teardown: false })
    await b.update({ wait: true })
    await unreplicate(s)

    const link = replicate(relay, b, t, { teardown: false })

    await a.append(['d', 'e', 'f'])
    const toRelay = replicate(a, relay, t, { teardown: false })
    const toB = replicate(a, b, t, { teardown: false })
    await Promise.all([relay.get(5), b.update({ wait: true })])
    await unreplicate(toRelay)
    await unreplicate(toB)

    await b.get(5, { timeout: 1000 }).catch(() => missed++)
    await unreplicate(link)
  }

  t.is(missed, 0, 'b got every block from the relay')
})

test('a peer that cannot upgrade a shorter one still acks its length', async function (t) {
  const a = await create(t)
  const relay = await create(t, a.key)
  const b = await create(t, a.key)

  await a.append(['a', 'b', 'c'])
  let s = replicate(a, b, t, { teardown: false })
  await b.update({ wait: true })
  await unreplicate(s)

  await a.append(['d', 'e', 'f'])
  s = replicate(a, relay, t, { teardown: false })
  await relay.get(5)
  await unreplicate(s)

  replicate(relay, b, t)

  // nothing else holds the loop open while the update waits
  const timeout = new Promise((resolve) => {
    const timer = setTimeout(resolve, 5000, 'timed out')
    t.teardown(() => clearTimeout(timer))
  })
  const updated = await Promise.race([b.update({ wait: true }), timeout])
  t.is(updated, false, 'b stops waiting once the relay acks its length')
})

test('a relay that cannot upgrade a peer that catches up keeps one check for it', async function (t) {
  const a = await create(t)
  const relay = await create(t, a.key)
  const b = await create(t, a.key)

  await a.append(['a', 'b', 'c'])
  let s = replicate(a, b, t, { teardown: false })
  await b.update({ wait: true })
  await unreplicate(s)

  // b catches up from these, one length at a time
  const sources = []
  for (const block of ['d', 'e']) {
    await a.append(block)
    const source = await create(t, a.key)
    s = replicate(a, source, t, { teardown: false })
    await source.download({ start: 0, end: a.length }).done()
    await unreplicate(s)
    sources.push(source)
  }

  // the relay jumps to 10 with only the roots, so it cannot upgrade b
  await a.append(['f', 'g', 'h', 'i', 'j'])
  s = replicate(a, relay, t, { teardown: false })
  await relay.update({ wait: true })
  await unreplicate(s)

  replicate(relay, b, t)
  await until(() => relay.replicator.peers.length === 1)
  const peer = relay.replicator.peers[0]
  await until(() => peer.remoteLength === 3)
  await new Promise((resolve) => setTimeout(resolve, 100))

  // the relay's checks for b finish only after b's next length has been processed
  const canUpgrade = peer._canUpgrade.bind(peer)
  let held = []
  peer._canUpgrade = async function (length, fork) {
    const check = peer.syncsProcessing === 0
    const result = await canUpgrade(length, fork)
    if (check) await new Promise((resolve) => held.push(resolve))
    return result
  }

  for (const source of sources) {
    const previous = held
    held = []
    replicate(b, source, t)
    await until(() => held.length > 0)
    for (const release of previous) release()
    await new Promise((resolve) => setTimeout(resolve, 50))
  }

  t.is(held.length, 1, 'one check in flight')
})

test('sparse replication without gossiping', async function (t) {
  t.plan(4)

  const a = await create(t)
  const b = await create(t, a.key)

  await a.append(['a', 'b', 'c'])

  let s

  s = replicate(a, b, t, { teardown: false })
  await b.download({ start: 0, end: 3 }).done()
  await unreplicate(s)

  await a.append(['d', 'e', 'f', 'd'])

  s = replicate(a, b, t, { teardown: false })
  await b.download({ start: 4, end: 7 }).done()
  await unreplicate(s)

  await t.test('block', async function (t) {
    const c = await create(t, a.key)

    s = replicate(b, c, t, { teardown: false })
    t.teardown(() => unreplicate(s))

    t.alike(await c.get(4), b4a.from('e'))
  })

  await t.test('range', async function (t) {
    const c = await create(t, a.key)

    replicate(b, c, t)

    await c.download({ start: 4, end: 6 }).done()
    t.pass('resolved')
  })

  await t.test('discrete range', async function (t) {
    const c = await create(t, a.key)

    replicate(b, c, t)

    await c.download({ blocks: [4, 6] }).done()

    t.pass('resolved')
  })

  await t.test('seek', async function (t) {
    const c = await create(t, a.key)

    replicate(b, c, t)

    t.alike(await c.seek(4), [4, 0])
  })
})

test('force update writable cores', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key, { header: a.core.header.manifest })

  await a.append(['a', 'b', 'c', 'd', 'e'])

  replicate(a, b, t)

  await b.update()

  t.is(a.length, 5)
  t.is(b.length, 0, "new device didn't bootstrap its state from the network")

  await b.update({ force: true, wait: true })

  t.is(b.length, a.length, 'new device did bootstrap its state from the network')
})

test('replicate to writable cores after clearing', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  replicate(a, b, t)
  await b.download({ start: 0, end: 5 }).downloaded()

  await a.clear(0, 5) // clear all data

  t.not(await a.has(2)) // make sure a does not have it
  t.ok(await b.has(2)) // make sure b has it

  const c = await a.get(2)

  t.alike(c, b4a.from('c'))
})

test('large linear download', async function (t) {
  const n = 1000

  const a = await create(t)

  for (let i = 0; i < n; i++) await a.append(i.toString())

  const b = await create(t, a.key)

  let d = 0
  b.on('download', () => d++)

  replicate(a, b, t)

  const r = b.download({ start: 0, end: n, linear: true })

  await r.done()

  t.is(d, 1000)
})

// Should take ~2s, but sometimes slow on CI machine, so lots of margin on timeout
test(
  'replicate range that fills initial size of bitfield page',
  { timeout: 120000 },
  async function (t) {
    const a = await create(t)
    await a.append(new Array(2 ** 15).fill('a'))

    const b = await create(t, a.key)

    let d = 0
    b.on('download', () => d++)

    replicate(a, b, t)

    const r = b.download({ start: 0, end: a.length })
    await r.done()

    t.is(d, a.length)
  }
)

// Should take ~2s, but sometimes slow on CI machine, so lots of margin on timeout
test(
  'replicate range that overflows initial size of bitfield page',
  { timeout: 120000 },
  async function (t) {
    const a = await create(t)
    await a.append(new Array(2 ** 15 + 1).fill('a'))

    const b = await create(t, a.key)

    let d = 0
    b.on('download', () => d++)

    replicate(a, b, t)

    const r = b.download({ start: 0, end: a.length })
    await r.done()

    t.is(d, a.length)
  }
)

test('replicate ranges in reverse order', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b'])

  const b = await create(t, a.key)

  let d = 0
  b.on('download', () => d++)

  replicate(a, b, t)

  const ranges = [
    [1, 1],
    [0, 1]
  ] // Order is important

  for (const [start, length] of ranges) {
    const r = b.download({ start, length })
    await r.done()
  }

  t.is(d, a.length)
})

test('cancel block', async function (t) {
  t.plan(4)

  const a = await create(t)
  const b = await create(t, a.key)

  await a.append(['a', 'b', 'c'])

  const [n1, n2] = makeStreamPair(t, { latency: [50, 50] })
  a.replicate(n1)
  b.replicate(n2)

  const session = b.session()
  const cancelling = waitForRequestBlock(session).then(() => session.close())
  try {
    await session.get(0)
    t.fail('Should have failed')
  } catch (err) {
    t.is(err.code, 'REQUEST_CANCELLED')
  }
  await cancelling

  t.alike(await b.get(1), b4a.from('b'))

  t.ok(a.core.replicator.stats.wireCancel.rx > 0, 'wireCancel stats incremented')
  t.is(
    a.core.replicator.stats.wireCancel.rx,
    b.core.replicator.stats.wireCancel.tx,
    'wireCancel stats consistent'
  )

  await a.close()
  await b.close()
  await session.close()

  n1.destroy()
  n2.destroy()
})

test('try cancel block from a different session', async function (t) {
  t.plan(3)

  const a = await create(t)
  const b = await create(t, a.key)

  await a.append(['a', 'b', 'c'])

  const [n1, n2] = makeStreamPair(t, { latency: [50, 50] })
  a.replicate(n1)
  b.replicate(n2)

  const s1 = b.session()
  const s2 = b.session()

  const cancelling = waitForRequestBlock(s1).then(() => s1.close())

  const b1 = s1.get(0)
  const b2 = s2.get(0)

  try {
    await b1
    t.fail('Should have failed')
  } catch (err) {
    t.is(err.code, 'REQUEST_CANCELLED')
  }

  await cancelling

  t.alike(await b2, b4a.from('a'))
  t.alike(await s2.get(1), b4a.from('b'))
  await s2.close()

  await a.close()
  await b.close()

  n1.destroy()
  n2.destroy()
})

test('retry failed block requests to another peer', async function (t) {
  t.plan(6)

  const a = await create(t)
  const b = await create(t, a.key)
  const c = await create(t, a.key)

  await a.append(['1', '2', '3'])

  const [n1, n2] = makeStreamPair(t, { latency: [50, 50] })
  a.replicate(n1)
  b.replicate(n2)

  const [n3, n4] = makeStreamPair(t, { latency: [50, 50] })
  a.replicate(n3)
  c.replicate(n4)

  const [n5, n6] = makeStreamPair(t, { latency: [50, 50] })
  b.replicate(n5)
  c.replicate(n6)

  await b.download({ start: 0, end: a.length }).done()

  t.is(a.contiguousLength, 3)
  t.is(b.contiguousLength, 3)
  t.is(c.contiguousLength, 0)

  let once = false

  // "c" will make a block request, then whoever gets the request first "a" or "b" we destroy that replication stream
  a.once('upload', onupload.bind(null, a, 'a'))
  b.once('upload', onupload.bind(null, b, 'b'))

  t.alike(await c.get(0), b4a.from('1'))

  n1.destroy()
  n2.destroy()

  n3.destroy()
  n4.destroy()

  n5.destroy()
  n6.destroy()

  async function onupload(core, name) {
    t.pass('onupload: ' + name + ' (' + (once ? 'allow' : 'deny') + ')')

    if (once) return
    once = true

    if (name === 'a') {
      await unreplicate([n1, n2, n3, n4])
    } else {
      await unreplicate([n1, n2, n5, n6])
    }
  }
})

test('manifests eagerly sync', async function (t) {
  t.plan(1)

  const a = await create(t, { compat: false })
  const b = await create(t, a.key)

  replicate(a, b, t)

  b.on('manifest', function () {
    t.alike(b.manifest, a.manifest)
  })
})

test('manifests gossip eagerly sync', async function (t) {
  t.plan(2)

  const a = await create(t, { compat: false })
  const b = await create(t, a.key)
  const c = await create(t, a.key)

  replicate(a, b, t)
  replicate(b, c, t)

  b.on('manifest', function () {
    t.alike(b.manifest, a.manifest)
  })

  c.on('manifest', function () {
    t.alike(b.manifest, a.manifest)
  })
})

test('remote has larger tree', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)
  const c = await create(t, a.key)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  {
    const [s1, s2] = replicate(a, b, t, { teardown: false })
    await b.get(2)
    await b.get(3)
    await b.get(4)
    s1.destroy()
    s2.destroy()
  }

  await a.append('f')

  {
    const [s1, s2] = replicate(a, c, t, { teardown: false })
    await eventFlush()
    s1.destroy()
    s2.destroy()
  }

  replicate(b, c, t)
  const p = c.get(5) // Unreachable block (b does not have it, and we do not replicate to a)
  p.catch(noop) // Throws a REQUEST_CANCELLED error during teardown

  await eventFlush()

  t.ok(!!(await c.get(2)), 'got block #2')
  t.ok(!!(await c.get(3)), 'got block #3')
})

test('range download, single block missing', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  const n = 100

  for (let i = 0; i < n; i++) await a.append(b4a.from([0]))

  replicate(a, b, t)

  await b.download({ start: 0, end: n }).done()
  await b.clear(n - 1)

  await b.download({ start: 0, end: n }).done()
})

test('range download, repeated', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  const n = 100

  for (let i = 0; i < n; i++) await a.append(b4a.from([0]))

  replicate(a, b, t)

  await b.download({ start: 0, end: n }).done()

  for (let i = 0; i < 1000; i++) {
    await b.download({ start: 0, end: n }).done()
  }
})

test('replication updates on core copy', async function (t) {
  const a = await create(t)

  const n = 100

  for (let i = 0; i < n; i++) await a.append(b4a.from([0]))

  const manifest = { prologue: { hash: await a.treeHash(), length: a.length } }
  const b = await create(t, { manifest })
  const c = await create(t, { manifest })

  replicate(b, c, t)

  const promise = c.get(50)

  await b.core.copyPrologue(a.state)

  await t.execution(promise)
})

test('treeHash gets the last block if not yet available', async function (t) {
  const a = await create(t)

  await a.append('block1')
  await a.append('block2')

  const b = await create(t, a.key)

  replicate(a, b, t)

  t.execution(await b.treeHash(1)) // threw before, so we just verify it returns now
})

test('can define default max-inflight blocks for replicator peers', async function (t) {
  const a = await create(t, { inflightRange: [123, 123] })
  await a.append('some block')

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.get(0)

  t.alike(a.core.replicator.peers[0].inflightRange, [123, 123], 'Uses the custom inflight range')
  t.alike(
    b.core.replicator.peers[0].inflightRange,
    [16, 512],
    'Uses default if no inflight range specified'
  )
})

test('session id reuse does not stall', async function (t) {
  t.plan(2)
  t.timeout(90_000)

  const a = await create(t)
  const b = await create(t, a.key)

  const n = 500

  const batch = Array(n)
    .fill()
    .map((e) => b4a.from([0]))
  for (let i = 0; i < n; i++) await a.append(batch)

  const [n1, n2] = makeStreamPair(t, { latency: [50, 50] })
  a.replicate(n1)
  b.replicate(n2)

  let downloaded = 0
  b.on('download', function () {
    downloaded++
  })

  while (true) {
    const session = b.session()
    await session.ready()
    const all = []
    for (let i = 0; i < 100; i++) {
      if (!session.core.bitfield.get(i)) {
        all.push(session.get(i).catch(noop))
      }
    }
    if (all.length) await Promise.race(all)
    await session.close()
    if (all.length === 0) break
  }

  // wait a little bit, cause technically the above has a storage race
  // since it checks the bitfield manually and the event isnt timed to that
  await new Promise((resolve) => setTimeout(resolve, 1000))

  t.pass('All blocks downloaded')
  t.is(downloaded, 100, 'Downloaded all blocks exactly once')

  n1.destroy()
  n2.destroy()
})

test('restore after cancelled block request', async function (t) {
  t.plan(2)

  const a = await create(t)
  const b = await create(t, a.key)

  for (let i = 0; i < 4; i++) await a.append(b4a.from([i]))

  const [n1, n2] = makeStreamPair(t, { latency: [0, 0] })

  a.replicate(n1)
  b.replicate(n2)

  await new Promise((resolve) => b.on('append', resolve))

  const session = b.session()
  t.exception(session.get(a.length)) // async

  a.on('upload', () => session.close()) // close before processing

  // trigger upgrade
  a.append([b4a.from([4]), b4a.from([5])])

  await new Promise((resolve) => b.on('append', resolve))

  t.is(b.length, a.length)

  n1.destroy()
  n2.destroy()
})

test('handshake is unslabbed', async function (t) {
  const a = await create(t)

  await a.append(['a'])

  const b = await create(t, a.key)

  replicate(a, b, t)
  const r = b.download({ start: 0, end: a.length })
  await r.done()

  t.is(
    a.core.replicator.peers[0].channel.handshake.capability.buffer.byteLength,
    32,
    'unslabbed handshake capability buffer'
  )
  t.is(
    b.core.replicator.peers[0].channel.handshake.capability.buffer.byteLength,
    32,
    'unslabbed handshake capability buffer'
  )
})

test('merkle-tree signature gets unslabbed', async function (t) {
  const a = await create(t)
  await a.append(['a'])

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.get(0)

  t.is(
    b.core.state.signature.buffer.byteLength,
    b.core.state.signature.byteLength,
    'Signature got unslabbed'
  )
})

test('seek against non sparse peer', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n'])

  const b = await create(t, a.key)
  replicate(a, b, t)

  await b.get(a.length - 1)

  const [block, offset] = await b.seek(5)

  t.is(block, 5)
  t.is(offset, 0)
})

test('seek requests stay inside the seek range', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'])

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.get(3)

  const s = { seeker: { start: 2, end: 4, bytes: 2, padding: 0 }, inflight: [] }
  const random = Math.random
  Math.random = () => 0.99 // start at block 3, which b has
  b.replicator.peers[0]._requestSeek(s)
  Math.random = random

  t.is(s.inflight[0].hash.index, 4, 'block 2')
})

test('uses hotswaps to avoid long download tail', async (t) => {
  const core = await create(t)
  const slowCore = await create(t, core.key)

  const batch = []
  while (batch.length < 100) {
    batch.push(Buffer.allocUnsafe(60000))
  }
  await core.append(batch)

  replicate(core, slowCore, t)
  await slowCore.download({ start: 0, end: core.length }).done()

  t.is(slowCore.contiguousLength, 100, 'sanity check')

  const peerCore = await create(t, core.key)
  await peerCore.ready()
  const [fastStream] = replicateDebugStream(core, peerCore, t, { speed: 10_000_000 })
  const [slowStream] = replicateDebugStream(slowCore, peerCore, t, { speed: 1_000_000 })
  const fastKey = fastStream.publicKey
  const slowKey = slowStream.publicKey
  const peerKey = fastStream.remotePublicKey
  t.alike(peerKey, slowStream.remotePublicKey, 'sanity check')

  await peerCore.download({ start: 0, end: core.length }).done()

  const fastPeer = peerCore.replicator.peers.filter((p) =>
    b4a.equals(p.stream.remotePublicKey, fastKey)
  )[0]
  const slowPeer = peerCore.replicator.peers.filter((p) =>
    b4a.equals(p.stream.remotePublicKey, slowKey)
  )[0]

  t.ok(fastPeer.stats.hotswaps > 0, 'hotswaps happened for fast peer')
  t.ok(slowPeer.stats.hotswaps === 0, 'No hotswaps happened for slow peer')
  t.ok(slowPeer.stats.wireCancel.tx > 0, 'slow peer cancelled requests')
  t.ok(
    fastPeer.stats.wireData.rx > slowPeer.stats.wireData.rx,
    'sanity check: received more data from fast peer'
  )
  t.ok(slowPeer.stats.wireData.rx > 0, 'sanity check: still received data from slow peer')
})

test('explicit get is hotswapped to an idle peer right away', async (t) => {
  const { reader } = await createHotswapReader(t)

  const tx = reader.replicator.stats.wireRequest.tx
  const get = reader.get(1)
  await until(() => reader.replicator.stats.wireRequest.tx === tx + 2, 100)

  for (const peer of reader.replicator.peers) {
    t.is(peer.inflight, 1, 'requested from both peers')
  }
  t.is(reader.replicator.stats.hotswaps, 1)
  t.alike(await get, b4a.from('b'))
})

test('concurrent explicit gets are all hotswapped', async (t) => {
  const { reader } = await createHotswapReader(t)

  const tx = reader.replicator.stats.wireRequest.tx
  const gets = Promise.all([reader.get(1), reader.get(2)])
  await until(() => reader.replicator.stats.wireRequest.tx === tx + 4, 100)

  for (const peer of reader.replicator.peers) {
    t.is(peer.inflight, 2, 'both blocks requested from both peers')
  }
  t.is(reader.replicator.stats.hotswaps, 2)
  t.alike(await gets, [b4a.from('b'), b4a.from('c')])
})

test('explicit get upgrades an inflight range block so it is hotswapped', async (t) => {
  const { reader } = await createHotswapReader(t)

  const tx = reader.replicator.stats.wireRequest.tx
  const range = reader.download({ start: 1, end: 2 })
  await until(() => reader.replicator.stats.wireRequest.tx === tx + 1, 100)
  await new Promise((resolve) => setTimeout(resolve, 50))

  t.is(reader.replicator.stats.wireRequest.tx, tx + 1, 'range block is not hotswapped eagerly')
  t.is(reader.replicator.stats.hotswaps, 0)

  const get = reader.get(1)
  await until(() => reader.replicator.stats.wireRequest.tx === tx + 2, 100)

  for (const peer of reader.replicator.peers) {
    t.is(peer.inflight, 1, 'requested from both peers')
  }
  t.is(reader.replicator.stats.hotswaps, 1)
  t.alike(await get, b4a.from('b'))
  await range.done()
})

test('eager hotswap skips a peer that is not uploading', async (t) => {
  const { reader } = await createHotswapReader(t)

  // simulate a remote that signalled uploads are off, ie it will never answer a request
  const [idle, uploader] = reader.replicator.peers
  idle.remoteUploading = false

  const tx = reader.replicator.stats.wireRequest.tx
  const get = reader.get(1)
  await until(() => uploader.inflight === 1, 100)
  await new Promise((resolve) => setTimeout(resolve, 50))

  t.is(idle.remoteUploading, false, 'sanity check: peer is still flagged as not uploading')
  t.is(idle.inflight, 0, 'no request sent to the non uploading peer')
  t.is(reader.replicator.stats.hotswaps, 0, 'eager slot not spent on a peer that will not upload')
  t.is(reader.replicator.stats.wireRequest.tx, tx + 1, 'only requested once')
  t.alike(await get, b4a.from('b'))
})

test('multiple peers with the same remotePublicKey', async (t) => {
  const core = await create(t)
  const peer1 = await create(t, core.key)
  const peer2 = await create(t, core.key)

  const batch = []
  while (batch.length < 100) {
    batch.push(Buffer.allocUnsafe(60000))
  }
  await core.append(batch)

  const keyPair = crypto.keyPair()

  const sa1 = core.replicate(true)
  const sa2 = peer1.replicate(false, { keyPair })

  const sb1 = core.replicate(true)
  const sb2 = peer2.replicate(false, { keyPair })

  sa1.pipe(sa2).pipe(sa1)
  sb1.pipe(sb2).pipe(sb1)

  const download1 = peer1.download({ start: 0, end: core.length })
  const download2 = peer2.download({ start: 0, end: core.length })

  await Promise.all([download1.done(), download2.done()])

  t.alike(core.peers[0].remotePublicKey, keyPair.publicKey)
  t.alike(core.peers[1].remotePublicKey, keyPair.publicKey)

  const closing = Promise.all([closed(sa1), closed(sa2), closed(sb1), closed(sb2)])

  sa1.destroy()
  sb1.destroy()

  await closing

  t.absent(await isSparse(peer1))
  t.absent(await isSparse(peer2))

  function closed(s) {
    return new Promise((resolve) => s.on('close', resolve))
  }

  async function isSparse(core) {
    for (let i = 0; i < core.length; i++) {
      if (!(await core.get(i))) return true
    }
    return false
  }
})

test('messages exchanged when empty core connects to non-sparse', async function (t) {
  // DEVNOTE: if this test fails, it does not necessarily indicate a bug
  // It might also mean that our replication logic became more efficient
  // (it has strict tests on the nr of messages exchanged)
  const a = await create(t)
  await a.append(['a', 'b', 'c', 'd', 'e'])
  const b = await create(t, a.key)

  replicate(a, b, t)
  await new Promise((resolve) => setTimeout(resolve, 1000))

  const msgs = b.replicator.peers[0].stats
  t.is(msgs.wireSync.tx, 3, 'wire syncs tx')
  t.is(msgs.wireSync.rx, 3, 'wire syncs rx')
  t.is(msgs.wireRequest.tx, 1, 'wire request tx')
  t.is(msgs.wireRequest.rx, 0, 'wire request rx')
  t.is(msgs.wireData.tx, 0, 'wire data tx')
  t.is(msgs.wireData.rx, 1, 'wire data rx')
  t.is(msgs.wireBitfield.tx, 0, 'wire bitfield tx')
  t.is(msgs.wireBitfield.rx, 0, 'wire bitfield rx')
  t.is(msgs.wireRange.tx, 0, 'wire range tx')
  t.is(msgs.wireRange.rx, 1, 'wire range rx')

  if (DEBUG) console.log('messages overview', msgs)
})

test('messages exchanged when empty core connects to sparse', async function (t) {
  // DEVNOTE: if this test fails, it does not necessarily indicate a bug
  // It might also mean that our replication logic became more efficient
  // (it has strict tests on the nr of messages exchanged)

  const original = await create(t)
  await original.append(['a', 'b', 'c', 'd', 'e'])
  const sparse = await create(t, original.key)
  const newCore = await create(t, original.key)

  {
    const [s1, s2] = replicate(original, sparse, t)
    await sparse.get(1)
    await sparse.get(3)
    await unreplicate([s1, s2])
  }

  replicate(newCore, sparse, t)
  await new Promise((resolve) => setTimeout(resolve, 1000))

  t.is(sparse.contiguousLength, 0, 'sanity check')
  t.is(sparse.replicator.peers.length, 1, 'sanity check')

  const msgs = newCore.replicator.peers[0].stats
  t.is(msgs.wireSync.tx, 3, 'wire syncs tx')
  t.is(msgs.wireSync.rx, 3, 'wire syncs rx')
  t.is(msgs.wireRequest.tx, 1, 'wire request tx')
  t.is(msgs.wireRequest.rx, 0, 'wire request rx')
  t.is(msgs.wireData.tx, 0, 'wire data tx')
  t.is(msgs.wireData.rx, 1, 'wire data rx')
  t.is(msgs.wireBitfield.tx, 0, 'wire bitfield tx')
  t.is(msgs.wireBitfield.rx, 0, 'wire bitfield rx')
  t.is(msgs.wireRange.tx, 0, 'wire range tx')
  t.is(msgs.wireRange.rx, 0, 'wire range rx (none, since other side is sparse)')

  if (DEBUG) console.log('messages overview', msgs)
})

test('messages exchanged when 2 sparse cores connect', async function (t) {
  // DEVNOTE: if this test fails, it does not necessarily indicate a bug
  // It might also mean that our replication logic became more efficient
  // (it has strict tests on the nr of messages exchanged)

  const original = await create(t)
  await original.append(['a', 'b', 'c', 'd', 'e'])
  const sparse1 = await create(t, original.key)
  const sparse2 = await create(t, original.key)

  {
    const [s1, s2] = replicate(original, sparse1, t)
    await sparse1.get(1)
    await sparse1.get(3)
    await unreplicate([s1, s2])
  }

  {
    const [s1, s2] = replicate(original, sparse2, t)
    await sparse2.get(2)
    await sparse2.get(3)
    await unreplicate([s1, s2])
  }

  replicate(sparse1, sparse2, t)
  await new Promise((resolve) => setTimeout(resolve, 1000))

  t.is(sparse1.contiguousLength, 0, 'sanity check')
  t.is(sparse2.contiguousLength, 0, 'sanity check')
  t.is(sparse2.replicator.peers.length, 1, 'only connected to the sparse peer (sanity check)')

  const msgs = sparse2.replicator.peers[0].stats
  t.is(msgs.wireSync.tx, 1, 'wire syncs tx')
  t.is(msgs.wireSync.rx, 1, 'wire syncs rx')
  t.is(msgs.wireRequest.tx, 0, 'wire request tx')
  t.is(msgs.wireRequest.rx, 0, 'wire request rx')
  t.is(msgs.wireData.tx, 0, 'wire data tx')
  t.is(msgs.wireData.rx, 0, 'wire data rx')
  t.is(msgs.wireBitfield.tx, 0, 'wire bitfield tx')
  t.is(msgs.wireBitfield.rx, 0, 'wire bitfield rx')
  t.is(msgs.wireRange.tx, 0, 'wire range tx')
  t.is(msgs.wireRange.rx, 0, 'wire range rx (none, since other side is sparse)')

  if (DEBUG) console.log('messages overview', msgs)
})

test('messages exchanged when 2 non-sparse cores connect', async function (t) {
  // DEVNOTE: if this test fails, it does not necessarily indicate a bug
  // It might also mean that our replication logic became more efficient
  // (it has strict tests on the nr of messages exchanged)

  const original = await create(t)
  await original.append(['a', 'b', 'c', 'd', 'e'])
  const full1 = await create(t, original.key)
  const full2 = await create(t, original.key)

  {
    const [s1, s2] = replicate(original, full1, t)
    await full1.download({ start: 0, end: 5 }).done()
    await unreplicate([s1, s2])
  }

  {
    const [s1, s2] = replicate(original, full2, t)
    await full2.download({ start: 0, end: 5 }).done()
    await unreplicate([s1, s2])
  }

  t.is(full1.contiguousLength, 5, 'sanity check')
  t.is(full2.contiguousLength, 5, 'sanity check')

  replicate(full1, full2, t)
  await new Promise((resolve) => setTimeout(resolve, 1000))

  t.is(full2.replicator.peers.length, 1, 'sanity check')

  const msgs = full2.replicator.peers[0].stats
  t.is(msgs.wireSync.tx, 1, 'wire syncs tx')
  t.is(msgs.wireSync.rx, 1, 'wire syncs rx')
  t.is(msgs.wireRequest.tx, 0, 'wire request tx')
  t.is(msgs.wireRequest.rx, 0, 'wire request rx')
  t.is(msgs.wireData.tx, 0, 'wire data tx')
  t.is(msgs.wireData.rx, 0, 'wire data rx')
  t.is(msgs.wireBitfield.tx, 0, 'wire bitfield tx')
  t.is(msgs.wireBitfield.rx, 0, 'wire bitfield rx')
  t.is(msgs.wireRange.tx, 1, 'wire range tx')
  t.is(msgs.wireRange.rx, 1, 'wire range rx')

  if (DEBUG) console.log('messages overview', msgs)
})

test('messages exchanged when 2 empty cores connect', async function (t) {
  // DEVNOTE: if this test fails, it does not necessarily indicate a bug
  // It might also mean that our replication logic became more efficient
  // (it has strict tests on the nr of messages exchanged)

  const original = await create(t)
  await original.append(['a', 'b', 'c', 'd', 'e'])
  const empty1 = await create(t, original.key)
  const empty2 = await create(t, original.key)

  t.is(empty1.length, 0, 'sanity check')
  t.is(empty2.length, 0, 'sanity check')

  replicate(empty1, empty2, t)
  await new Promise((resolve) => setTimeout(resolve, 1000))

  t.is(empty2.replicator.peers.length, 1, 'sanity check')

  const msgs = empty2.replicator.peers[0].stats
  t.is(msgs.wireSync.tx, 1, 'wire syncs tx')
  t.is(msgs.wireSync.rx, 1, 'wire syncs rx')
  t.is(msgs.wireRequest.tx, 0, 'wire request tx')
  t.is(msgs.wireRequest.rx, 0, 'wire request rx')
  t.is(msgs.wireData.tx, 0, 'wire data tx')
  t.is(msgs.wireData.rx, 0, 'wire data rx')
  t.is(msgs.wireBitfield.tx, 0, 'wire bitfield tx')
  t.is(msgs.wireBitfield.rx, 0, 'wire bitfield rx')
  t.is(msgs.wireRange.tx, 0, 'wire range tx')
  t.is(msgs.wireRange.rx, 0, 'wire range rx')

  if (DEBUG) console.log('messages overview', msgs)
})

test('get block in middle page', async function (t) {
  const a = await create(t)

  // see lib/bitfield.js
  const BITS_PER_PAGE = 32768

  const append = []
  for (let i = 0; i < 3 * BITS_PER_PAGE - 1; i++) {
    append.push(i.toString())
  }

  await a.append(append)

  const createB = await createStored(t)
  const b = await createB(a.key)

  replicate(a, b, t)

  await b.get(0)
  await b.get(a.length - 1)

  t.ok(await b.has(0))
  t.absent(await b.has(1))
  t.absent(await b.has(BITS_PER_PAGE + 1))
  t.absent(await b.has(2 * BITS_PER_PAGE + 1))
  t.ok(await b.has(a.length - 1))

  await b.get(BITS_PER_PAGE + 500)
  await b.close()

  const b1 = await createB()

  for (let i = 0; i < 499; i++) {
    if (await b1.has(BITS_PER_PAGE + i)) {
      t.fail('page should be unpopulated')
      break
    }
  }

  t.ok(await b1.has(BITS_PER_PAGE + 500))

  await a.close()
  await b1.close()
})

test('download event includes "elapsed" time in metadata', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  await a.append(['a'])

  replicate(a, b, t)

  b.on('download', (...[, , , req]) => {
    t.ok(Number.isInteger(req.timestamp))
    t.ok(Number.isInteger(req.elapsed))
  })

  await b.download({ start: 0, end: a.length }).done()
})

test('range is broadcast when a core is fully available', async function (t) {
  const writer = await create(t)

  await writer.append(['a', 'b', 'c'])
  const reader = await create(t, writer.key)

  replicate(writer, reader, t)
  await reader.get(0)
  t.is(writer.replicator.stats.wireRange.tx, 1, 'transmitted range when connection opened')
  t.is(reader.replicator.stats.wireRange.tx, 0, 'reader did not transmit range yet')

  await reader.get(1)
  await reader.get(2)
  t.is(reader.contiguousLength, 3, 'fully downloaded core (sanity check)')
  t.is(reader.replicator.stats.wireRange.tx, 1, 'reader transmitted range when fully downloaded')
  t.is(writer.replicator.stats.wireRange.tx, 1, 'writer sent no new messages')

  await writer.append(['d', 'e'])
  t.is(
    writer.replicator.stats.wireRange.tx,
    2,
    'transmitted range when its lenght increased and it is still fully contig'
  )

  await reader.get(3)
  t.is(reader.contiguousLength, 4, 'not fully downloaded (sanity check)')
  t.is(reader.replicator.stats.wireRange.tx, 1, 'no new broadcast range since not fully downloaded')

  await reader.get(4)
  t.is(reader.contiguousLength, 5, 'fully downloaded (sanity check)')
  t.is(
    reader.replicator.stats.wireRange.tx,
    2,
    'new broadcast range since it is again fully downloaded'
  )

  await writer.clear(1, 2)
  t.is(writer.contiguousLength, 1, 'writer no longer contig')
  await writer.append(['f', 'g'])
  // Give time for messages to be received
  await new Promise((resolve) => setTimeout(resolve, 100))
  t.is(
    reader.replicator.peers[0].remoteContiguousLength,
    1,
    'reader detected writer no longer fully contig'
  )

  await reader.get(5)
  await reader.get(6)
  // Give time for broadcastRange message to be received
  await new Promise((resolve) => setTimeout(resolve, 100))
  t.is(
    writer.replicator.peers[0].remoteContiguousLength,
    7,
    'writer detected reader is fully contig'
  )
})

test('range is broadcast when a core is fully available (multiple peers)', async function (t) {
  const writer = await create(t)

  await writer.append(['a', 'b', 'c'])
  const reader1 = await create(t, writer.key)
  const reader2 = await create(t, writer.key)

  replicate(writer, reader1, t)
  await reader1.get(0)
  const writerToReader1 = writer.replicator.peers[0]
  const reader1ToWriter = reader1.replicator.peers[0]

  replicate(writer, reader2, t)
  await reader2.get(0)
  const writerToReader2 = writer.replicator.peers[1]
  const reader2ToWriter = reader1.replicator.peers[0]

  replicate(reader1, reader2, t)
  // Give time for replication to add the peers
  await new Promise((resolve) => setTimeout(resolve, 100))

  const reader1ToReader2 = reader1.replicator.peers[1]
  const reader2ToReader1 = reader2.replicator.peers[1]
  t.is(reader1ToReader2 !== undefined, true, 'sanity check')
  t.is(reader2ToReader1 !== undefined, true, 'sanity check')

  await new Promise((resolve) => setTimeout(resolve, 100))

  t.is(
    writerToReader1.remoteContiguousLength,
    0,
    'reader1 skipped range update to writer (not contig yet)'
  )
  t.is(
    writerToReader2.remoteContiguousLength,
    0,
    'reader2 skipped range update to writer (not contig yet)'
  )
  t.is(reader1ToWriter.remoteContiguousLength, 3, 'writer updated for reader1')
  t.is(reader2ToWriter.remoteContiguousLength, 3, 'writer updated for reader2')

  await reader1.get(1)
  await reader1.get(2)
  await reader2.get(1)
  await reader2.get(2)
  await new Promise((resolve) => setTimeout(resolve, 100))

  t.is(reader1.contiguousLength, 3, 'sanity check')
  t.is(reader2.contiguousLength, 3, 'sanity check')
  t.is(
    writerToReader1.remoteContiguousLength,
    3,
    'reader1 sent range update to writer (became contig)'
  )
  t.is(
    writerToReader2.remoteContiguousLength,
    3,
    'reader2 sent range update to writer (became contig)'
  )
  t.is(reader1ToReader2.remoteContiguousLength, 3, 'reader2 broadcast to reader1 too')
  t.is(reader2ToReader1.remoteContiguousLength, 3, 'reader1 broadcast to reader2 too')

  await writer.append(['d', 'e'])
  await new Promise((resolve) => setTimeout(resolve, 100))
  t.is(reader1ToWriter.remoteContiguousLength, 5, 'writer updated for reader1')
  t.is(reader2ToWriter.remoteContiguousLength, 5, 'writer updated for reader2')
})

test('hotswap works for a download with many slow peers', async function (t) {
  const nrBlocks = 500
  const nrSeeders = 20
  const nrQuickCores = 1
  // Very big latency, will cause test timeout if hotswap does not trigger and divert to the quick peer
  const latency = [10000, 10000]

  const a = await create(t)
  for (let i = 0; i < nrBlocks; i++) await a.append('data')

  const seeders = [a]
  {
    const proms = []
    for (let i = 0; i < nrSeeders; i++) {
      proms.push(createAndDownload(t, a))
    }
    seeders.push(...(await Promise.all(proms)))
  }

  const downloader = await create(t, a.key)

  for (let i = 0; i < nrQuickCores; i++) {
    const core = seeders.pop()
    const [n1, n2] = makeStreamPair(t, { latency: [0, 0] })
    core.replicate(n1)
    downloader.replicate(n2)
  }
  for (const core of seeders) {
    const [n1, n2] = makeStreamPair(t, { latency })
    core.replicate(n1)
    downloader.replicate(n2)
  }

  const start = Date.now()
  const download = downloader.download({ start: 0, end: a.length })
  await download.done()

  t.pass(`Hotswap triggered (download took ${Date.now() - start}ms)`)
})

test('remote contiguous length', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  t.is(a.remoteContiguousLength, 0)

  await a.append(['a'])

  t.is(a.remoteContiguousLength, 0)

  a.on('remote-contiguous-length', (length) => {
    t.is(length, 1, '`remote-contiguous-length` event fired')
  })

  replicate(a, b, t)

  await b.get(0)

  await eventFlush()

  t.is(a.remoteContiguousLength, 1)
})

test('remote contiguous length - fully contiguous only', async function (t) {
  t.plan(7)
  const a = await create(t)
  const b = await create(t, a.key)

  t.is(a.remoteContiguousLength, 0)

  await a.append(['a1'])
  await a.append(['a2'])

  t.is(a.remoteContiguousLength, 0)

  a.on('remote-contiguous-length', (length) => {
    t.is(length, 2, '`remote-contiguous-length` event fired')
  })

  replicate(a, b, t)

  await b.get(0)

  await eventFlush()

  t.is(a.remoteContiguousLength, 0, 'remoteContiguousLength didnt update')
  t.is(b.contiguousLength, 1, 'b has 1st block')

  await b.get(1)
  await eventFlush()

  t.is(b.contiguousLength, 2, 'b all blocks')
  t.is(a.remoteContiguousLength, 2, 'remoteContiguousLength updates')
})

test('remote contiguous length - updates on truncate', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)

  t.is(a.remoteContiguousLength, 0)

  await a.append(['a1'])
  await a.append(['a2'])

  t.is(a.remoteContiguousLength, 0)

  replicate(a, b, t)

  await b.get(0)
  await b.get(1)

  await eventFlush()

  t.is(a.remoteContiguousLength, 2)

  const truncateReceived = new Promise((resolve) => b.on('truncate', resolve))
  await a.truncate(a.length - 1)

  await truncateReceived

  t.is(a.remoteContiguousLength, 1)
  t.is(b.contiguousLength, 1)
})

test('remote contiguous length - event fires after truncating', async function (t) {
  t.plan(8)
  const a = await create(t)
  const b = await create(t, a.key)

  t.is(a.remoteContiguousLength, 0)

  await a.append(['a1', 'a2', 'a3'])

  t.is(a.remoteContiguousLength, 0)

  replicate(a, b, t)

  await b.download({ start: 0, end: a.length }).done()
  await eventFlush() // To let `a` update `remoteContiguousLength`

  t.is(a.remoteContiguousLength, 3)

  const truncateReceived = new Promise((resolve) => b.on('truncate', resolve))
  await a.truncate(1)

  await truncateReceived

  t.is(a.remoteContiguousLength, 1)
  t.is(b.contiguousLength, 1)

  b.on('remote-contiguous-length', () => t.pass('fires after truncating'))
  await a.append(['a2v2', 'a3v2'])

  await b.download({ start: 0, end: a.length }).done()
  await eventFlush() // To let `a` update `remoteContiguousLength`

  t.is(a.remoteContiguousLength, 3)
  t.is(b.contiguousLength, 3)
})

test('remote contiguous length - correct after reorg', async function (t) {
  t.plan(9)
  const a = await create(t)
  const b = await create(t, a.key)

  t.is(a.remoteContiguousLength, 0)

  await a.append(['a1', 'a2', 'a3'])

  t.is(a.remoteContiguousLength, 0)

  const streams = replicate(a, b, t)

  await b.download({ start: 0, end: a.length }).done()
  await eventFlush() // To let `a` update `remoteContiguousLength`

  t.is(a.remoteContiguousLength, 3)

  const truncateReceived = new Promise((resolve) => b.on('truncate', resolve))

  // Stop replicating to clear any messages immediately after truncation & append
  unreplicate(streams)

  await a.truncate(1)
  await a.append('a2v2')

  // Rereplicate to update b
  replicate(a, b, t)
  await truncateReceived

  t.is(a.remoteContiguousLength, 1, 'remoteContiguousLength shows truncated length')
  t.is(b.contiguousLength, 1)
  t.is(b.remoteContiguousLength, 2)

  b.on('remote-contiguous-length', () => t.pass('fires after truncating'))
  await a.append(['a3v2'])

  await b.download({ start: 0, end: a.length }).done()
  await eventFlush() // To let `a` update `remoteContiguousLength`

  t.is(a.remoteContiguousLength, 3)
  t.is(b.contiguousLength, 3)
})

test('remote contiguous length - persists', async function (t) {
  const createA = await createStored(t)
  const a = await createA()
  await a.ready()
  const b = await create(t, a.key)

  t.is(a.remoteContiguousLength, 0)

  await a.append(['a1', 'a2', 'a3'])

  t.is(a.remoteContiguousLength, 0)

  replicate(a, b, t)

  await b.download({ start: 0, end: a.length }).done()
  await eventFlush() // To let `a` update `remoteContiguousLength`

  t.is(a.remoteContiguousLength, 3)

  await a.close()

  const a2 = await createA(a.key)
  t.is(a2.remoteContiguousLength, 0, 'remoteContiguousLength initial 0 before ready')
  await a2.ready()
  t.teardown(() => a2.close())

  t.is(a2.remoteContiguousLength, 3)
})

test('push mode', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key, { allowPush: true })

  replicate(a, b, t)

  await a.append('hello')
  await b.get(0)

  let pushed = 0
  let notPushed = 0

  b.on('download', function (index, size, peer, req) {
    if (!req) pushed++
    else notPushed++
  })

  await a.append(['world1', 'world2'], {
    // post append is guaranteed to run post append but PRE
    async postappend() {
      // TODO: once we have a response queue, reenable two pushes
      await a.replicator.push(1)
      // await a.replicator.push(2)
    }
  })

  while (pushed < 1) {
    await new Promise((resolve) => setTimeout(resolve, 100))
  }

  t.is(pushed, 1)
  t.is(notPushed, 0)

  b.replicator.setAllowPush(false)

  while (a.peers[0].remoteAllowPush) {
    await new Promise((resolve) => setTimeout(resolve, 100))
  }

  t.is(a.peers[0].remoteAllowPush, false, 'push disabled at runtime')
  b.replicator.setAllowPush(true)

  while (!a.peers[0].remoteAllowPush) {
    await new Promise((resolve) => setTimeout(resolve, 100))
  }

  t.is(a.peers[0].remoteAllowPush, true, 'push enabled at runtime')
})

test('non active disables push mode', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key, { allowPush: true })

  replicate(a, b, t)

  await a.append('1')
  await a.append('2')
  await a.append('3')
  await b.get(0)

  t.ok(a.peers[0].remoteAllowPush)
  b.setActive(false)

  await b.get(1) // just to wait for an rt
  t.not(a.peers[0].remoteAllowPush)

  b.setActive(true)

  await b.get(2) // just to wait for an rt
  t.ok(a.peers[0].remoteAllowPush)
})

test('one missing block, big core (slow)', async function (t) {
  t.timeout(120_000)

  const a = await create(t)
  const b = await create(t, a.key)

  const batch = []
  while (batch.length < 1_000_000) {
    batch.push('.')
  }

  await a.append(batch)
  await a.clear(42)

  const [s1] = replicate(a, b, t)
  let traffic = 0

  s1.on('data', function (data) {
    traffic += data.byteLength
  })

  await b.get(49)
  t.comment('traffic used: ' + traffic + ' bytes')
  t.pass('works')
})

test('seek gossip with oob batch', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)
  const c = await create(t, a.key)

  const batch = []
  while (batch.length < 10_000) {
    batch.push('.')
  }

  await a.append(batch)

  replicate(a, b, t)
  replicate(b, c, t)

  await b.get(4999)

  const res = await c.seek(4999)
  t.alike(res, [4999, 0])
})

test('fork gossip with oob batch', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key)
  const c = await create(t, a.key)

  const batch = []
  while (batch.length < 10_000) {
    batch.push('.')
  }

  await a.append(batch)

  replicate(a, b, t)
  replicate(b, c, t)

  const forked = new Promise((resolve) => c.once('truncate', resolve))

  await b.get(9984)
  await a.truncate(a.length - 1)

  await forked
  t.is(c.fork, 1)
})

test('no requests in pushOnly mode', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key, { allowPush: true, pushOnly: true })

  b.replicator.setPushOnly(true)

  t.is(b.replicator.pushOnly, true)

  replicate(a, b, t)

  await a.append('1')
  await a.append('2')
  await a.append('3')

  await t.exception(b.get(0, { timeout: 500 }), /REQUEST_TIMEOUT/)
  await t.exception(b.get(1, { timeout: 500 }), /REQUEST_TIMEOUT/)
  await t.exception(b.get(2, { timeout: 500 }), /REQUEST_TIMEOUT/)

  t.ok(a.peers[0].remoteAllowPush)

  await a.replicator.push(0)
  await a.replicator.push(1)
  await a.replicator.push(2)

  await t.execution(b.get(0, { timeout: 500 }))
  await t.execution(b.get(1, { timeout: 500 }))
  await t.execution(b.get(2, { timeout: 500 }))
})

test('push and pull concurrently', async function (t) {
  const a = await create(t)
  const b = await create(t, a.key, { allowPush: true, pushOnly: true })

  t.is(b.replicator.pushOnly, true)

  replicate(a, b, t)

  await new Promise((resolve) => a.on('peer-add', resolve))
  for (let i = 0; i < 20; i++) {
    await a.append(i.toString())
  }

  const bHasLength = new Promise((resolve) =>
    b.on('append', () => {
      if (b.length === 30) resolve()
    })
  )
  const appends = []
  for (let i = 20; i < 30; i++) {
    appends.push(a.append(i.toString()).then(() => a.replicator.push(i)))
  }

  await b.get(10, { force: true })

  await Promise.all(appends)
  await bHasLength

  t.pass('b synced length')
  t.ok(await b.has(29))
})

test('local writable caught up by remote', async function (t) {
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  const b = await create(t, a.key, { manifest: a.manifest })

  b.setKeyPair(a.keyPair)
  b.writable = true

  await b.append(['a'])

  replicate(a, b, t)

  await new Promise((resolve) => b.once('append', resolve))

  t.is(b.length, a.length)
})

test('local recovering from remote', async function (t) {
  const a = await create(t)

  await a.append(['a', 'b', 'c', 'd', 'e'])

  const b = await create(t, a.key, { manifest: a.manifest })

  b.setKeyPair(a.keyPair)
  b.writable = true
  b.core.header.hints.recovering = Date.now()

  replicate(a, b, t)

  try {
    await b.append(['a'])
    t.fail('must not append')
  } catch (e) {
    t.pass('refused to append')
  }

  t.is(b.length, a.length)
})

test('backoff respected for NOT_AVAILABLE in case of incorrectly false remote bitfield)', async function (t) {
  const writer = await create(t)

  await writer.append(['a', 'b', 'c', 'd', 'e'])

  const badBitfielder = await create(t, writer.key)
  const reader = await create(t, writer.key)

  replicate(badBitfielder, writer, t)
  await badBitfielder.get(0)

  t.is(badBitfielder.core.bitfield.get(0), true, 'sanity check')
  await badBitfielder.core.bitfield.set(0, false) // put incorrect bitfield

  replicate(badBitfielder, reader, t)

  await t.exception(
    async () => reader.get(0, { timeout: 500 }),
    /REQUEST_TIMEOUT/,
    'cannot get the block due to bad bitfield'
  )

  t.is(reader.replicator.stats.notAvailableBackoffs, 32, 'paused after 32 attempts')
  t.ok(
    badBitfielder.replicator.stats.wireRequest.rx < 40,
    'did not continue getting spammed (sanity check)'
  )
  t.ok(reader.replicator.stats.wireRequest.tx < 40, 'did not continue spamming (sanity check)')
})

test('delayed updateAll clears timer after reorg skip', async function (t) {
  const core = await create(t)

  const targetPeers = 40
  const gotAllPeers = new Promise((resolve) => {
    core.on('peer-add', () => {
      if (core.replicator.peers.length === targetPeers) resolve()
    })
  })
  for (let i = 0; i < targetPeers; i++) {
    const peer = await create(t, core.key)
    replicate(core, peer, t)
  }

  await gotAllPeers

  const r = core.replicator

  t.is(r.peers.length, targetPeers, 'has minimum peers to defer full scan')

  // Simulate the delayed full scan firing while a reorg is active
  // TODO create a more realistic simulation
  r._applyingReorg = {}
  r.queueUpdateAll()

  // wait minimum amount to clear timeout for full scan (min is 100)
  await new Promise((resolve) => setTimeout(resolve, 120))

  t.is(r._updateAllBump, null, 'timer handle should be cleared after firing')
})

test('small wants - range request stall', async function (t) {
  t.plan(3)

  const core = await create(t)
  const blockLength = 20_000
  await core.append(Array(blockLength).fill('a'))
  t.is(core.length, blockLength, 'length is set')

  let i = 0
  while (i < blockLength) {
    await core.clear(i, i + 1)
    i += 2
  }

  const peer = await create(t, core.key)
  const uploaded = once(core, 'upload')
  replicate(core, peer, t)

  peer.download({ start: 0, end: blockLength }).done()
  await uploaded

  let tries = 100 // Usually < ~10-20 tries but padding for slow CI machines

  const targetBlock = blockLength - 1
  while (tries-- > 0) {
    const h = await peer.has(blockLength - 1)

    if (h) {
      t.pass('got block near end')
      break
    }

    await new Promise((resolve) => setTimeout(resolve, 10))
  }

  t.comment('tries', tries)

  const value = await peer.get(targetBlock)
  t.alike(value, b4a.from('a'), 'got nth - 1 block')
})

test('delayed updateAll timer doesnt keep event loop alive', async function (t) {
  const core = await create(t)

  const targetPeers = 40
  const gotAllPeers = new Promise((resolve) => {
    core.on('peer-add', () => {
      if (core.replicator.peers.length === targetPeers) resolve()
    })
  })
  for (let i = 0; i < targetPeers; i++) {
    create(t, core.key).then((peer) => replicate(core, peer, t))
  }

  await gotAllPeers

  const r = core.replicator

  t.is(r.peers.length, targetPeers, 'has minimum peers to defer full scan')

  // Simulate the delayed full scan firing while a reorg is active
  // TODO create a more realistic simulation
  r._applyingReorg = {}
  r.queueUpdateAll()
  t.not(r._updateAllBump, null, 'timer set')

  r.destroy()
  t.ok(r.destroyed, 'replicator destroyed')
  t.is(r._updateAllBump, null, 'timer reset to null')
})

test('crossing max range boundary reschedules existing peers', async function (t) {
  const writer = await create(t)
  const totalLength = 65

  await writer.append(new Array(totalLength).fill('a'))

  const firstPeer = await create(t, writer.key)
  let streams = replicate(writer, firstPeer, t)
  await firstPeer.get(0)
  await unreplicate(streams)

  const cappedPeer = await create(t, writer.key)
  streams = replicate(writer, cappedPeer, t)
  await cappedPeer.get(totalLength - 1)
  await unreplicate(streams)

  const downloader = await create(t, writer.key)

  t.absent(await firstPeer.has(totalLength - 1), 'first peer does not have capped block')

  const random = Math.random
  Math.random = () => 0.999
  t.teardown(() => {
    Math.random = random
  })

  const cappedDone = downloader
    .download({ start: totalLength - 1, end: totalLength })
    .done()
    .then(() => true, noop)
  const firstDone = downloader.download({ start: 0, end: 1 }).done()

  for (let i = 1; i < totalLength - 1; i++) {
    downloader.download({ start: i, end: i + 1 })
  }

  const replicator = downloader.core.replicator
  t.is(replicator._ranges.length, totalLength, 'one range is outside the scan window')

  // Model unrelated inflight work so the idle fallback cannot trigger the peer update.
  replicator._inflight._active++
  t.teardown(() => {
    replicator._inflight._active--
  })

  const cappedPeerAdded = new Promise((resolve) => downloader.once('peer-add', resolve))
  replicate(cappedPeer, downloader, t)

  const remoteCappedPeer = await cappedPeerAdded
  while (!remoteCappedPeer.remoteBitfield.get(totalLength - 1)) await eventFlush()

  t.absent(await downloader.has(totalLength - 1), 'capped range was skipped initially')

  // Completing the block-0 range crosses the 65 -> 64 boundary and must rescan existing peers.
  replicate(firstPeer, downloader, t)
  await firstDone

  let timer = null
  const downloaded = await Promise.race([
    cappedDone,
    new Promise((resolve) => {
      timer = setTimeout(resolve, 1000, false)
    })
  ])
  clearTimeout(timer)

  t.ok(downloaded, 'existing peer is revisited for the newly exposed range')
})

test('processing ranges does not block seeks', async function (t) {
  const core = await create(t)
  const totalLength = 129

  await core.append(new Array(totalLength).fill('a'))

  const clone = await create(t, core.key, { eagerUpgrade: false })
  const peerAdded = new Promise((resolve) => clone.once('peer-add', resolve))
  replicate(core, clone, t)

  const peer = await peerAdded
  peer.paused = true
  while (!peer.remoteSynced) await eventFlush()

  for (let i = 0; i < totalLength; i++) {
    clone
      .download({ start: i, end: i + 1 })
      .done()
      .catch(noop)
  }

  const replicator = clone.core.replicator
  t.is(replicator._ranges.length, totalLength, 'range backlog spans multiple chunks')

  const updateRanges = replicator._updateRanges
  const requestSeek = peer._requestSeek
  let checked = 0
  let checkedAtRequest = totalLength

  replicator._updateRanges = function (index, limit) {
    const result = updateRanges.call(this, index, limit)
    checked += result.checked
    return result
  }

  peer._requestSeek = function (s) {
    const sent = requestSeek.call(this, s)
    if (sent && checkedAtRequest === totalLength) checkedAtRequest = checked
    return sent
  }

  t.teardown(() => {
    replicator._updateRanges = updateRanges
    peer._requestSeek = requestSeek
  })

  peer.paused = false
  const seek = clone.seek(Math.floor(core.byteLength / 2))

  await replicator._updateNonPrimary(true)
  await seek

  t.ok(checkedAtRequest < totalLength, 'seek was requested before the range scan completed')
})

test('range drain checks unresolved seeks once', async function (t) {
  const core = await create(t)
  const totalRanges = 129

  for (let i = 0; i < totalRanges; i++) {
    core.download({ start: i, end: i + 1 })
  }

  const replicator = core.core.replicator
  let seekUpdates = 0
  const seek = replicator.addSeek([], {
    update() {
      seekUpdates++
      return null
    }
  })
  seek.promise.catch(noop)

  const queueUpdateAll = replicator.queueUpdateAll
  let peerUpdates = 0
  replicator.queueUpdateAll = function () {
    peerUpdates++
  }

  t.teardown(() => {
    replicator.queueUpdateAll = queueUpdateAll
    if (seek.context) replicator.cancel(seek)
  })

  await replicator._updateNonPrimary(true)

  t.is(seekUpdates, 1, 'seek was checked once across all range chunks')
  t.is(peerUpdates, 2, 'peers were updated before and after the range drain')
})

test('cancelling seek during local update preserves other seeks', async function (t) {
  const core = await create(t)
  const replicator = core.core.replicator

  let release = null
  let startedResolve = null
  const started = new Promise((resolve) => {
    startedResolve = resolve
  })

  const first = replicator.addSeek([], {
    update() {
      startedResolve()
      return new Promise((resolve) => {
        release = resolve
      })
    }
  })
  first.promise.catch(noop)

  const second = replicator.addSeek([], {
    update() {
      return [1, 0]
    }
  })

  t.teardown(() => {
    if (first.context) replicator.cancel(first)
    if (second.context) replicator.cancel(second)
  })

  const updating = replicator._updateNonPrimary(true)
  await started

  replicator.cancel(first)
  release([0, 0])
  await updating

  const result = await Promise.race([second.promise, eventFlush()])
  t.alike(result, [1, 0], 'remaining seek resolved')
})

test('idle range completion drains past max range window', async function (t) {
  const core = await create(t)
  const clone = await create(t, core.key)

  const complete = []
  const totalLength = 150
  const availableStart = 100

  await core.append(new Array(totalLength).fill('a'))
  await core.clear(0, availableStart)

  const random = Math.random
  Math.random = () => 0.999
  t.teardown(() => {
    Math.random = random
  })

  replicate(core, clone, t)

  for (let i = 0; i < totalLength; i++) {
    const done = clone.download({ start: i, end: i + 1 }).done()
    if (i >= availableStart) complete.push(done)
    else done.catch(noop)
  }

  t.is(clone.core.replicator._ranges.length, totalLength, 'all ranges are pending')

  let timer = null
  const resolved = await Promise.race([
    Promise.all(complete).then(() => true),
    new Promise((resolve) => {
      timer = setTimeout(resolve, 1000, false)
    })
  ])
  clearTimeout(timer)

  t.ok(resolved, 'all locally complete ranges resolved')
})

test('idle range completion keeps draining if update queues during yield', async function (t) {
  const core = await create(t)

  const totalLength = 150
  const availableStart = 100
  const replicator = core.core.replicator
  let completed = 0

  for (let i = 0; i < totalLength; i++) {
    const done = core.download({ start: i, end: i + 1 }).done()
    if (i >= availableStart) done.then(() => completed++, noop)
    else done.catch(noop)
  }

  t.is(replicator._ranges.length, totalLength, 'all ranges are pending')

  core.core._setBitfieldRanges(availableStart, totalLength, true)

  const updateRanges = replicator._updateRanges
  let updates = 0

  replicator._updateRanges = function (index, limit) {
    const result = updateRanges.call(this, index, limit)

    if (++updates === 1) {
      setImmediate(() => {
        // Simulate an update arriving with new inflight work. The nested call only sets
        // _updatesQueued; the original idle drain must still reach the complete tail ranges.
        this._inflight._active++
        this._updateNonPrimary(false)
      })
    }

    return result
  }

  t.teardown(() => {
    replicator._updateRanges = updateRanges
    replicator._inflight._active = 0
  })

  await replicator._updateNonPrimary(false)
  replicator._inflight._active = 0
  await eventFlush()

  t.is(completed, totalLength - availableStart, 'all locally complete ranges resolved')

  const singlePass = Math.ceil(totalLength / 64)
  const repassBecauseOfResolving = Math.ceil(availableStart / 64)
  const firstPassBatches = singlePass + repassBecauseOfResolving
  t.is(
    updates,
    firstPassBatches + 1,
    'does a second pass because _updateNonPrimary called mid update'
  )
})

test('idle range completion restarts if ranges cancel during yield', async function (t) {
  const core = await create(t)
  const downloads = []

  const totalLength = 100
  const availableStart = 80
  const cancelLength = totalLength - availableStart
  let completed = 0

  for (let i = 0; i < totalLength; i++) {
    const download = core.download({ start: i, end: i + 1 })
    const done = download.done()

    if (i >= availableStart) done.then(() => completed++, noop)
    else done.catch(noop)

    if (i < cancelLength) downloads.push(download)
  }

  const replicator = core.core.replicator
  t.is(replicator._ranges.length, totalLength, 'range backlog spans multiple chunks')

  core.core._setBitfieldRanges(availableStart, totalLength, true)

  const updateRanges = replicator._updateRanges
  let updates = 0

  replicator._updateRanges = function (index, limit) {
    const result = updateRanges.call(this, index, limit)

    if (++updates === 1) {
      setImmediate(() => {
        // Swap complete ranges behind the saved cursor while the drain is suspended.
        for (const download of downloads) download.destroy()
      })
    }

    return result
  }

  t.teardown(() => {
    replicator._updateRanges = updateRanges
  })

  await replicator._updateNonPrimary(false)
  await eventFlush()

  t.is(completed, cancelLength, 'all complete ranges resolved')
})

test('wire messages arriving after a core closes do not destroy the stream', async function (t) {
  const a = await create(t)
  for (let i = 0; i < 200; i++) await a.append(Buffer.from('block ' + i))

  const errors = []
  const warnings = []

  // closing a downloader while ranges are still streaming is a race, so we
  // give it a few rounds
  for (let round = 0; round < 6; round++) {
    const db = await createStorage(t)
    t.teardown(() => db.close())
    const b = new Hypercore(db, a.key)
    await b.ready()

    let destroyed = false

    const [n1, n2] = makeStreamPair(t, { latency: [0, 0] })
    const streams = [n1, n2]

    a.replicate(n1)
    b.replicate(n2)

    for (const s of streams) {
      s.on('error', (err) => errors.push(err.message))
      s.on('warning', (err) => warnings.push(err.message))
      s.on('destroy', () => {
        destroyed = true
      })
    }

    let appending = true
    const appends = (async function () {
      while (appending) await a.append(Buffer.from('more ' + round))
    })()

    b.download({ start: 0, end: 200 })
    await b.get(0)

    await b.close()

    appending = false
    await appends

    t.absent(destroyed, 'no replication stream was destroyed by a post-close message')
    for (const s of streams) s.destroy()
  }

  await new Promise((resolve) => setTimeout(resolve, 200))

  t.comment('errors: ' + (errors.join(' | ') || 'none'))
  t.comment('warnings: ' + (warnings.join(' | ') || 'none'))
  t.absent(
    errors.some((e) => /session is closed/i.test(e)),
    'no replication stream emitted errors by a post-close message'
  )
  t.absent(
    warnings.some((e) => /session is closed/i.test(e)),
    'no replication stream emitted warnings by a post-close message'
  )
})

test('throwing after channel closes processing msgs emits warning not error', async function (t) {
  const a = await create(t)
  for (let i = 0; i < 10; i++) await a.append(Buffer.from('block ' + i))

  const errors = []
  const warnings = []
  const db = await createStorage(t)
  t.teardown(() => db.close())
  const b = new Hypercore(db, a.key)
  await b.ready()

  b.on('download', () => {
    const peerA = b.replicator.peers[0]
    peerA.channel.close()

    // Throw during ondata due to developer error
    throw Error('beep')
  })

  let destroyed = false

  const streams = makeStreamPair(t, { latency: [0, 0] })
  const [n1, n2] = streams

  a.replicate(n1)
  b.replicate(n2)

  for (const s of streams) {
    s.on('error', (err) => errors.push(err.message))
    s.on('warning', (err) => warnings.push(err.message))
    s.on('destroy', () => {
      destroyed = true
    })
  }

  await b.get(0) // trigger error on b

  t.absent(destroyed, 'no replication stream was destroyed by a post-close message')
  for (const s of streams) s.destroy()

  t.comment('errors: ' + (errors.join(' | ') || 'none'))
  t.comment('warnings: ' + (warnings.join(' | ') || 'none'))
  t.absent(
    errors.some((e) => /beep/i.test(e)),
    'no replication stream emitted errors by a post-close message'
  )
  t.ok(
    warnings.some((e) => /beep/i.test(e)),
    'replication stream emitted warnings by a post-close message'
  )
})

async function createAndDownload(t, core) {
  const b = await create(t, core.key)
  replicate(core, b, t, { teardown: false })
  await b.download({ start: 0, end: core.length }).done()
  return b
}

async function waitForRequestBlock(core) {
  while (true) {
    const reqBlock = core.core.replicator._inflight._requests.find((req) => req && req.block)
    if (reqBlock) break

    await new Promise((resolve) => setImmediate(resolve))
  }
}

async function waitForBackoffs(peer, backoffs) {
  while (peer.stats.backoffs < backoffs) {
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

async function createHotswapReader(t) {
  const a = await create(t)
  await a.append(['a', 'b', 'c', 'd'])

  const b = await create(t, a.key)
  const c = await create(t, a.key)
  replicate(a, b, t)
  replicate(a, c, t)
  await b.download({ start: 0, end: 3 }).done()
  await c.download({ start: 1, end: 4 }).done()

  const reader = await create(t, a.key)
  replicateDebugStream(b, reader, t, { latency: 150 })
  replicateDebugStream(c, reader, t, { latency: 150 })

  await reader.get(0)
  await reader.get(3)
  await until(() => reader.replicator.peers.every((p) => p._remoteHasBlock(1)))

  return { reader, b, c }
}

async function until(fn, ms = 5000) {
  const end = Date.now() + ms
  while (!fn() && Date.now() < end) await new Promise((resolve) => setTimeout(resolve, 10))
  return !!fn()
}

test('a timed out get does not swallow the next block request', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j'])

  const b = await create(t, a.key)
  replicate(a, b, t)
  await b.update({ wait: true })

  // leaves a stale entry in the block queue
  await b.get(12, { timeout: 300 }).catch(() => {})

  const block = await b.get(7, { timeout: 3000 }).catch((err) => err.code)
  t.alike(block, b4a.from('h'))
})

test('stream that closes while the core opens is not attached', async function (t) {
  const db = await createStorage(t)
  t.teardown(() => db.close())

  const core = new Hypercore(db)

  const stream = core.replicate(true, { keepAlive: false })
  const noise = stream.noiseStream

  noise.destroy()
  await once(noise, 'close')

  await core.ready()

  t.absent(core.core.replicator.attached(noise.userData), 'closed stream is not attached')

  await core.close()
})

test('block resolved while processing is not leaked in other peers wants', async function (t) {
  const writer = await create(t)
  await writer.append(b4a.from('a'))

  const reader = await create(t, writer.key)
  const empty = await create(t, writer.key) // peer without the block -> reader wants it there

  replicate(reader, empty, t)
  await eventFlush()

  // While the block data is still being processed, the core grows. The resulting
  // upgrade resolves the block locally (it is already in the bitfield).
  let verified = null
  const done = new Promise((resolve) => {
    verified = resolve
  })

  // Monkey patch so we simulate a slow verify,
  // which used to trigger a race condition, causing a leak)
  const verify = reader.core.verify.bind(reader.core)
  reader.core.verify = async function (data, peer) {
    const res = await verify(data, peer)
    if (data.block && data.block.index === 0) {
      const appended = new Promise((resolve) => reader.once('append', resolve))
      await writer.append(b4a.from('b'))
      await appended
      // wait for the local resolution to complete while still "processing"
      while (reader.replicator._blocks.get(0) !== null) {
        await new Promise((resolve) => setTimeout(resolve, 5))
      }
      verified()
    }
    return res
  }

  const streams = replicate(reader, writer, t)

  t.alike(await reader.get(0), b4a.from('a'))
  await done

  // disconnect the writer, its Peer should now be collectable
  await unreplicate(streams)

  const handles = []
  for (const peer of reader.replicator.peers) {
    for (const w of peer.wants.wants.values()) {
      for (const handle of w.handles) handles.push(handle)
    }
  }

  const retained = []
  for (const handle of handles) {
    for (const req of handle.inflight || []) {
      if (!reader.replicator.peers.includes(req.peer)) retained.push(req.peer)
    }
  }

  t.is(handles.length, 0, 'no BlockRequest left in remaining peers LocalWants')
  t.is(retained.length, 0, 'no disconnected peer retained via a stale BlockRequest')
})

test('a missing tree node leaves the other core replicating', async function (t) {
  const writer = await create(t)
  await writer.append(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'])

  const dir = await t.tmp()
  let storage = null

  async function openDamaged(key) {
    if (storage) await storage.close()
    storage = await createStorage(t, dir)
    t.teardown(() => storage.close())
    const core = new Hypercore(storage, key)
    t.teardown(() => core.close())
    await core.ready()
    return core
  }

  const healthy = await create(t, writer.key)
  let damaged = await openDamaged(writer.key)

  const healthyLink = replicate(writer, healthy, t, { teardown: false })
  const damagedLink = replicate(writer, damaged, t, { teardown: false })
  await healthy.download({ start: 0, end: writer.length }).done()
  await damaged.download({ start: 0, end: writer.length }).done()
  await unreplicate(healthyLink)
  await unreplicate(damagedLink)

  const reader = await create(t, writer.key)
  const lengthLink = replicate(healthy, reader, t, { teardown: false })
  await reader.update({ wait: true })
  await unreplicate(lengthLink)
  t.is(reader.length, writer.length)
  t.absent(await reader.has(3))

  const tx = damaged.core.storage.write()
  tx.deleteTreeNode(4) // block 3's proof reads this node
  await tx.flush()
  const key = damaged.key
  await damaged.close()
  damaged = await openDamaged(key)

  const other = await create(t)
  await other.append(['w', 'x', 'y', 'z'])
  const otherReader = await create(t, other.key)

  const n1 = new NoiseSecretStream(true)
  const n2 = new NoiseSecretStream(false)
  const errors = []
  n1.on('error', (err) => errors.push(err))
  n2.on('error', (err) => errors.push(err))
  n1.rawStream.pipe(n2.rawStream).pipe(n1.rawStream)
  t.teardown(() => {
    n1.destroy()
    n2.destroy()
  })

  damaged.replicate(n1, { keepAlive: false })
  other.replicate(n1, { keepAlive: false })
  reader.replicate(n2, { keepAlive: false })
  otherReader.replicate(n2, { keepAlive: false })

  const giveUp = (ms) =>
    new Promise((resolve) =>
      setTimeout(resolve, ms, Object.assign(new Error('hung'), { code: 'HUNG' }))
    )

  const unavailable = reader.replicator.stats.notAvailableBackoffs

  const [missing, otherBlock] = await Promise.all([
    Promise.race([
      reader.get(3, { timeout: 1000 }).then(
        (block) => block,
        (err) => err
      ),
      giveUp(1500)
    ]),
    Promise.race([
      otherReader.get(1).then(
        (block) => block,
        (err) => err
      ),
      giveUp(1500)
    ])
  ])

  t.is(missing.code, 'REQUEST_TIMEOUT', 'damaged core does not serve the block')
  t.ok(
    reader.replicator.stats.notAvailableBackoffs > unavailable,
    'reader was told the block is not available'
  )
  t.alike(otherBlock, b4a.from('x'), 'the other core still replicates')
  t.is(errors.length, 0, 'stream stays open')
  t.absent(n1.destroyed)
  t.absent(n2.destroyed)
})

test('a missing tree node during a seek does not close the stream', async function (t) {
  const writer = await create(t)
  await writer.append(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'])

  const dir = await t.tmp()
  let storage = null

  async function openDamaged(key) {
    if (storage) await storage.close()
    storage = await createStorage(t, dir)
    t.teardown(() => storage.close())
    const core = new Hypercore(storage, key)
    t.teardown(() => core.close())
    await core.ready()
    return core
  }

  const healthy = await create(t, writer.key)
  let damaged = await openDamaged(writer.key)

  const healthyLink = replicate(writer, healthy, t, { teardown: false })
  const damagedLink = replicate(writer, damaged, t, { teardown: false })
  await healthy.download({ start: 0, end: writer.length }).done()
  await damaged.download({ start: 0, end: writer.length }).done()
  await unreplicate(healthyLink)
  await unreplicate(damagedLink)

  const reader = await create(t, writer.key)
  const lengthLink = replicate(healthy, reader, t, { teardown: false })
  await reader.update({ wait: true })
  await unreplicate(lengthLink)
  t.is(reader.length, writer.length)
  t.absent(await reader.has(3))

  const tx = damaged.core.storage.write()
  tx.deleteTreeNode(5) // seekUntrustedTree reads this while the proof is generated
  await tx.flush()
  const key = damaged.key
  await damaged.close()
  damaged = await openDamaged(key)

  const other = await create(t)
  await other.append(['w', 'x', 'y', 'z'])
  const otherReader = await create(t, other.key)

  const n1 = new NoiseSecretStream(true)
  const n2 = new NoiseSecretStream(false)
  const errors = []
  n1.on('error', (err) => errors.push(err))
  n2.on('error', (err) => errors.push(err))
  n1.rawStream.pipe(n2.rawStream).pipe(n1.rawStream)
  t.teardown(() => {
    n1.destroy()
    n2.destroy()
  })

  const peerAdded = new Promise((resolve) => damaged.once('peer-add', resolve))

  damaged.replicate(n1, { keepAlive: false })
  other.replicate(n1, { keepAlive: false })
  reader.replicate(n2, { keepAlive: false })
  otherReader.replicate(n2, { keepAlive: false })

  await peerAdded
  const peer = damaged.replicator.peers[0]
  const invalid = damaged.replicator.stats.invalidRequests
  const replies = []
  const send = peer.wireNoData.send
  peer.wireNoData.send = function (msg) {
    replies.push(msg)
    return send.call(this, msg)
  }

  // Hash index 4 with one parent is node 5, which seekUntrustedTree reads
  // inside MerkleTree.proof(), before the request is fulfilled.
  await peer.onrequest({
    id: 1,
    fork: damaged.fork,
    block: null,
    hash: { index: 4, nodes: 1 },
    seek: { bytes: 3, padding: 0 },
    upgrade: null,
    manifest: false
  })

  const otherBlock = await otherReader.get(1)

  t.is(replies.length, 1, 'seek was answered')
  t.is(replies[0].reason, 1, 'seek was answered not available')
  t.is(damaged.replicator.stats.invalidRequests, invalid, 'missing node was not an invalid request')
  t.alike(otherBlock, b4a.from('x'), 'the other core still replicates')
  t.is(errors.length, 0, 'stream stays open')
  t.absent(n1.destroyed)
})

function noop() {}

test('fork requests are cleaned up when no peer is on that fork', async function (t) {
  const a = await create(t)
  await a.append(['a', 'b'])

  const b = await create(t, a.key)
  const streams = replicate(a, b, t)

  await b.get(1)

  const peer = b.replicator.peers[0]

  for (let i = 1; i <= 10; i++) {
    await peer._handleData({
      request: 0,
      fork: i,
      block: null,
      hash: null,
      seek: null,
      upgrade: null,
      manifest: null
    })
  }

  t.is(b.replicator._reorgs.length, 0)

  for (let i = 11; i <= 20; i++) {
    await peer.onsync({
      fork: i,
      length: 2,
      remoteLength: 2,
      canUpgrade: true,
      uploading: true,
      downloading: true,
      hasManifest: true,
      allowPush: false
    })
  }

  t.is(b.replicator._reorgs.length, 1)
  t.is(b.replicator._reorgs[0].fork, 20)

  await unreplicate(streams)

  t.is(b.replicator._reorgs.length, 0)
})
