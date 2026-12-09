const test = require('brittle')
const { LocalWants, RemoteWants, WANT_BATCH } = require('../lib/wants.js')

const MAX = 512

test('local want - .add() returns obj', (t) => {
  const peer = {}
  const localWant = new LocalWants(peer)
  const handler = { addWant: () => t.pass('called addWant') }

  const index = WANT_BATCH * 2 - 10 // anything batch index = 1
  const result = localWant.add(index, handler)

  t.not(result, null, 'returns obj')
  t.is(
    result.want.start,
    Math.floor(index / WANT_BATCH) * WANT_BATCH,
    'returns index of start of batch'
  )
  t.is(result.want.length, WANT_BATCH, 'sets length to batch length')
  t.absent(result.want.any, 'any = false')
  t.is(localWant.wants.size, 1, 'want was added to internal wants')
})

test('local want - calls handles addWant when new', (t) => {
  t.plan(8)

  const peer = {}
  const localWant = new LocalWants(peer)
  const handler = { addWant: () => t.pass('called addWant') }

  const index = WANT_BATCH * 2 - 10 // anything batch index = 1
  const result = localWant.add(index, handler)

  t.not(result, null, 'returns obj')
  t.is(localWant.wants.size, 1, 'want was added to internal wants')

  t.is(localWant.add(index, handler), null, 'noop to readd handler')
  t.is(localWant.wants.get(1).handles.size, 1, 'only 1 handler still')

  t.comment('add a new handler')
  const handler2 = { addWant: () => t.pass('called addWant') }
  t.is(localWant.add(index, handler2), null, 'reuses want')
  t.is(localWant.wants.get(1).handles.size, 2, 'added handler')
})

test('local want - remove()', (t) => {
  t.plan(13) // 5 handler calls + 8 normal asserts

  const peer = {}
  const localWant = new LocalWants(peer)
  const index = WANT_BATCH * 2 - 10 // anything batch index = 1
  const handler = makeHandler(t)
  const result = localWant.add(index, handler)
  t.is(localWant.wants.size, 1, 'want was added to internal wants')

  t.absent(localWant.remove(index, handler), 'removing returns false')
  t.is(localWant.wants.size, 0, 'no wants')
  t.is(localWant.free.size, 1, 'added to free')

  localWant.add(index, makeHandler(t))
  const secondHandler = makeHandler(t)
  localWant.add(index, secondHandler)
  t.is(localWant.wants.size, 1, '1 want 2 handlers')
  t.is(localWant.free.size, 0, '0 frees')

  t.absent(localWant.remove(index, secondHandler), 'removing 2nd handler returns false')
  t.is(localWant.free.size, 0, 'batch isnt freed')
})

test('local want - remove() signals MAX & next add clear free', (t) => {
  const peer = {}
  const localWant = new LocalWants(peer)

  const handlers = []
  for (let i = 0; i < MAX; i++) {
    localWant.add(WANT_BATCH * i, makeHandler({ pass: () => {} }, handlers))
  }

  t.is(localWant.wants.size, MAX, 'maxed out')
  t.is(localWant.free.size, 0, 'free is still empty')

  t.ok(localWant.remove(0, handlers[0]), 'removing when MAXed returns true')
  t.absent(localWant.remove(WANT_BATCH * 1, handlers[1]), 'removing again returns false')
  t.is(localWant.free.size, 2, 'free has entry')

  const nextAddResult = localWant.add(WANT_BATCH * MAX, makeHandler(t, handlers))
  t.alike(nextAddResult.unwant, { start: 0, length: WANT_BATCH, any: false }, 'returns unwant info')
  t.is(localWant.free.size, 1, '1 deleted from free')
})

test('local want - rotates the oldest want out when the slots are full', (t) => {
  const localWant = new LocalWants({})
  const handlers = []

  fillSlots(localWant, handlers)
  t.is(localWant.wants.size, MAX, 'maxed out')
  t.is(localWant.free.size, 0, 'nothing to reuse')

  const result = localWant.add(WANT_BATCH * MAX, makeHandler({ pass: () => {} }, handlers))

  t.not(result, null, 'the new want still goes out')
  t.alike(
    result.want,
    { start: WANT_BATCH * MAX, length: WANT_BATCH, any: false },
    'wants the new batch'
  )
  t.alike(result.unwant, { start: 0, length: WANT_BATCH, any: false }, 'unwants the oldest batch')

  t.is(localWant.wants.size, MAX, 'still at MAX')
  t.absent(localWant.wants.has(0), 'the oldest batch gave up its slot')
  t.is(localWant.evicted.size, 1, 'and is held as evicted')
})

test('local want - an evicted handle does not evict another want', (t) => {
  const localWant = new LocalWants({})
  const handlers = []

  fillSlots(localWant, handlers)
  localWant.add(WANT_BATCH * MAX, makeHandler({ pass: () => {} }, handlers))
  t.is(localWant.evicted.size, 1, 'oldest want was evicted')

  t.is(localWant.add(0, handlers[0]), null, 'the evicted handle asking again is a noop')
  t.is(localWant.evicted.size, 1, 'nothing else was evicted')
  t.is(localWant.wants.size, MAX, 'the table is untouched')
})

test('local want - an evicted want is picked back up when a slot frees', (t) => {
  const localWant = new LocalWants({})
  const handlers = []

  fillSlots(localWant, handlers)

  const newest = makeHandler({ pass: () => {} }, handlers)
  localWant.add(WANT_BATCH * MAX, newest)
  t.is(localWant.evicted.size, 1, 'oldest want was evicted')

  t.ok(localWant.remove(WANT_BATCH * MAX, newest), 'releasing the newest want frees a slot')
  t.is(localWant.free.size, 1, 'free has an entry')

  const result = localWant.add(0, handlers[0])
  t.not(result, null, 'the evicted want goes back out')
  t.alike(
    result.want,
    { start: 0, length: WANT_BATCH, any: false },
    'wants the evicted batch again'
  )
  t.alike(
    result.unwant,
    { start: WANT_BATCH * MAX, length: WANT_BATCH, any: false },
    'gives up the freed slot'
  )
  t.is(localWant.evicted.size, 0, 'nothing is evicted anymore')
  t.is(localWant.wants.size, MAX, 'back to MAX')
})

test('local want - destroy() releases evicted wants too', (t) => {
  const localWant = new LocalWants({})
  const handlers = []

  fillSlots(localWant, handlers)

  let released = 0
  handlers[0].removeWant = () => released++

  localWant.add(WANT_BATCH * MAX, makeHandler({ pass: () => {} }, handlers))
  t.is(localWant.evicted.size, 1, 'oldest want was evicted')

  localWant.destroy()
  t.is(localWant.wants.size, 0, 'clears wants map')
  t.is(localWant.evicted.size, 0, 'clears evicted wants')
  t.is(released, 1, 'released the evicted handle')
})

test('local want - destroy()', (t) => {
  t.plan(5)

  const peer = {}
  const localWant = new LocalWants(peer)
  const handlers = []

  const index = WANT_BATCH * 2 - 10 // anything batch index = 1
  localWant.add(index, makeHandler(t, handlers))

  localWant.destroy()
  t.ok(localWant.destroyed, 'marked as destroyed')
  t.is(localWant.wants.size, 0, 'clears wants map')
  t.is(localWant.add(index, makeHandler(t, handlers)), null, 'add returns null when destroyed')
})

test('remote want - add()', (t) => {
  const remoteWants = new RemoteWants()

  // Add but no batch
  t.ok(remoteWants.add({ start: 0, length: 1, any: false }), 'adds range (0, 1)')
  t.is(remoteWants.batches.length, 0, 'no batch because < MIN_RANGE')
  t.ok(remoteWants.add({ start: 0, length: 33, any: false }), 'adds range (0, 33)')
  t.is(remoteWants.batches.length, 0, 'no batch because length not power of 2')
  t.ok(remoteWants.add({ start: 70, length: 64, any: false }), 'adds range (5, 64)')
  t.is(remoteWants.batches.length, 0, 'no batch because start isnt multiple of length')

  t.ok(remoteWants.add({ start: 0, length: 64, any: false }), 'adds range (0, 64)')
  t.is(remoteWants.batches.length, 1, 'adds batch')
  t.is(remoteWants.size, 1, 'inc size')

  t.ok(remoteWants.add({ start: 128, length: 64, any: false }), 'adds range (128, 64)')
  t.is(remoteWants.batches.length, 1, 'reuse batch')
  t.alike(remoteWants.batches[0].ranges, new Set([0, 2]), 'updates batch')
  t.is(remoteWants.size, 2, 'inc size')

  t.absent(
    remoteWants.add({ start: 0, length: 2 * 1024 * 1024 + 1, any: false }),
    'exceeding MAX_RANGE will fail'
  )
})

test('remote want - remove()', (t) => {
  const remoteWants = new RemoteWants()

  t.absent(remoteWants.remove({ start: 0, length: 1, any: false }), 'fails when empty')

  t.comment('Setup')
  remoteWants.add({ start: 0, length: 64, any: false })
  remoteWants.add({ start: 64, length: 64, any: false })
  t.is(remoteWants.batches.length, 1, 'batches length')
  t.is(remoteWants.size, 2, 'size')

  t.comment('Validation fails')
  t.absent(remoteWants.remove({ start: 0, length: 1, any: false }), 'fails because < MIN_RANGE')
  t.absent(
    remoteWants.remove({ start: 0, length: 33, any: false }),
    'fails because length not power of 2'
  )
  t.absent(
    remoteWants.remove({ start: 5, length: 33, any: false }),
    'fails because start not multiple of length'
  )
  t.absent(remoteWants.remove({ start: 0, length: 128, any: false }), 'fails if range doesnt match')

  t.comment('Success')
  t.ok(remoteWants.remove({ start: 0, length: 64, any: false }), 'remove return true when it works')
  t.is(remoteWants.size, 1, 'size')
  t.is(remoteWants.batches.length, 1, 'batch not removed')
  t.alike(remoteWants.batches[0].ranges, new Set([1]), 'range removed')

  t.ok(remoteWants.remove({ start: 64, length: 64, any: false }), 'removing 2nd range of length 64')
  t.is(remoteWants.size, 0, 'size')
  t.is(remoteWants.batches.length, 0, 'batch fully removed')
})

test('remote want - hasRange()', (t) => {
  const remoteWants = new RemoteWants()

  t.absent(remoteWants.hasRange(0, 1000), 'starts empty')

  remoteWants.add({ start: 0, length: 32, any: false })
  remoteWants.add({ start: 64, length: 64, any: false })
  remoteWants.add({ start: 128, length: 128, any: false })
  remoteWants.add({ start: 256, length: 256, any: false })

  t.absent(remoteWants.all, 'not set to all')
  t.ok(remoteWants.hasRange(64, 1), 'uses .has() for length 1')
  t.absent(remoteWants.hasRange(1024, 1), 'uses .has() for length 1 w/ miss')
  t.ok(remoteWants.hasRange(1024, 512), 'hits max checks')
})

test('remote want - hasAny() matches a range that contains the want', (t) => {
  const localWants = new LocalWants({})
  const remoteWants = new RemoteWants()

  // a narrow any range, as sent by a converging seek
  const want = localWants.addAnyRange(4992, 16, makeHandler({ pass: () => {} }))
  t.ok(want.any, 'any ranges go on the wire now that small wants are the default')

  remoteWants.add(want)

  t.ok(remoteWants.hasRange(4992, 16), 'broadcast matching the want exactly')
  t.ok(remoteWants.hasRange(4995, 2), 'broadcast inside the want')
  t.ok(remoteWants.hasRange(4900, 100), 'broadcast overlapping the start of the want')
  t.ok(remoteWants.hasRange(5000, 100), 'broadcast overlapping the end of the want')
  t.ok(remoteWants.hasRange(4000, 2000), 'broadcast containing the whole want')

  t.absent(remoteWants.hasRange(0, 1000), 'broadcast before the want')
  t.absent(remoteWants.hasRange(8192, 1000), 'broadcast after the want')
})

function fillSlots(localWant, handlers) {
  for (let i = 0; i < MAX; i++) {
    localWant.add(WANT_BATCH * i, makeHandler({ pass: () => {} }, handlers))
  }
}

function makeHandler(t, handlers = []) {
  const handler = {
    addWant: () => t.pass('called addWant'),
    removeWant: () => t.pass('called removeWant')
  }
  handlers.push(handler)

  return handler
}
