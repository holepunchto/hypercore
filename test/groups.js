const test = require('brittle')
const b4a = require('b4a')
const Hypercore = require('..')
const { create } = require('./helpers')

test('groups - basic', async function (t) {
  const a = await create(t, { group: b4a.alloc(32, 1) })
  t.alike(a.core.header.group?.key, b4a.alloc(32, 1))
})

test('groups - persisted', async function (t) {
  const dir = await t.tmp()
  const a = new Hypercore(dir, { group: b4a.alloc(32, 1) })
  await a.ready()

  t.alike(a.core.header.group?.key, b4a.alloc(32, 1))

  await a.close()

  const b = new Hypercore(dir)
  await b.ready()

  t.alike(b.core.header.group?.key, b4a.alloc(32, 1))
  await b.close()
})

test('groups - dynamic', async function (t) {
  const dir = await t.tmp()
  const a = new Hypercore(dir)
  await a.ready()

  await a.setGroup(b4a.alloc(32, 1))
  t.alike(a.core.header.group?.key, b4a.alloc(32, 1))

  await a.close()

  const b = new Hypercore(dir)
  await b.ready()

  t.alike(b.core.header.group?.key, b4a.alloc(32, 1))
  await b.close()
})

test('groups - conflict', async function (t) {
  const dir = await t.tmp()
  const a = new Hypercore(dir)
  await a.ready()

  await a.setGroup(b4a.alloc(32, 1))
  t.alike(a.core.header.group?.key, b4a.alloc(32, 1))

  await a.close()

  const b = new Hypercore(dir)
  await t.exception(b.setGroup(b4a.alloc(32, 2)))

  await b.close()
})

test('groups - indexed when set after data', async function (t) {
  const a = await create(t)
  await a.append('beep')

  await a.setGroup(b4a.alloc(32, 1))

  const group = await a.core.db.getGroup(b4a.alloc(32, 1))
  const keys = await Array.fromAsync(a.core.db.createGroupUpdateStream(group))
  t.alike(keys, [a.key])

  await a.append('beep')

  const updated = await Array.fromAsync(a.core.db.createGroupUpdateStream(group))
  t.alike(updated, [a.key], 'still one entry after an update')
})

test('groups - indexed when opened with a group after data', async function (t) {
  const dir = await t.tmp()
  const a = new Hypercore(dir)
  await a.append('beep')
  await a.close()

  const b = new Hypercore(dir, { group: b4a.alloc(32, 1) })
  await b.ready()

  const group = await b.core.db.getGroup(b4a.alloc(32, 1))
  const keys = await Array.fromAsync(b.core.db.createGroupUpdateStream(group))
  t.alike(keys, [b.key])

  await b.close()
})

test('groups - indexed once when set after an atomic append', async function (t) {
  const dir = await t.tmp()
  const a = new Hypercore(dir)
  await a.append('beep')

  const atom = a.state.storage.createAtom()
  const atomic = a.session({ atom })
  await atomic.append('boop')
  await new Promise((resolve) => setTimeout(resolve, 10))
  await atom.flush()
  await atomic.close()

  await a.setGroup(b4a.alloc(32, 1))
  await a.close()

  const b = new Hypercore(dir, { group: b4a.alloc(32, 1) })
  await b.ready()

  const group = await b.core.db.getGroup(b4a.alloc(32, 1))
  const keys = await Array.fromAsync(b.core.db.createGroupUpdateStream(group))
  t.alike(keys, [b.key])

  await b.close()
})

test('groups - core hook - ongroupupdate()', async function (t) {
  t.plan(2)
  const a = await create(t)

  const groupKey = b4a.alloc(32, 1)

  a.core.ongroupupdate = (key) => {
    t.alike(key, groupKey, 'got group key in event')
  }

  await a.setGroup(groupKey)
  t.alike(a.core.header.group.key, b4a.alloc(32, 1), 'a has a group')

  await a.append('beep')
})

test('groups - core hook - ongroupupdate() w/head', async function (t) {
  t.plan(7)
  const a = await create(t)

  const groupKey = b4a.alloc(32, 1)
  const events = []

  a.core.ongroupupdate = (key, head) => {
    t.alike(key, groupKey, 'got group key in event')
    events.push(head)
  }

  await a.setGroup(groupKey)
  t.alike(a.core.header.group.key, b4a.alloc(32, 1), 'a has a group')

  await a.append('beep')

  t.is(events.length, 1)
  t.alike(events, [
    {
      key: a.core.key,
      length: 1,
      fork: 0
    }
  ])

  await a.append('beep')

  t.is(events.length, 2)
  t.alike(events, [
    {
      key: a.core.key,
      length: 1,
      fork: 0
    },
    {
      key: a.core.key,
      length: 2,
      fork: 0
    }
  ])
})

test('groups - core hook - ongroupupdate() w/head multiple', async function (t) {
  t.plan(7)
  const a = await create(t)
  const b = await create(t)

  const groupKey = b4a.alloc(32, 1)
  const events = []

  a.core.ongroupupdate = (key, head) => {
    t.alike(key, groupKey, 'got group key in event')
    events.push(head)
  }

  b.core.ongroupupdate = (key, head) => {
    t.alike(key, groupKey, 'got group key in event')
    events.push(head)
  }

  await a.setGroup(groupKey)
  await b.setGroup(groupKey)
  t.alike(a.core.header.group.key, b4a.alloc(32, 1), 'a has a group')
  t.alike(b.core.header.group.key, b4a.alloc(32, 1), 'b has a group')

  await a.append('beep')
  await b.append('beep')
  await a.append('beep')

  t.is(events.length, 3)
  t.alike(events, [
    {
      key: a.core.key,
      length: 1,
      fork: 0
    },
    {
      key: b.core.key,
      length: 1,
      fork: 0
    },
    {
      key: a.core.key,
      length: 2,
      fork: 0
    }
  ])
})

test('groups - core hook - ongroupupdate() w/head and fork', async function (t) {
  t.plan(10)
  const a = await create(t)

  const groupKey = b4a.alloc(32, 1)
  const events = []

  a.core.ongroupupdate = (key, head) => {
    t.alike(key, groupKey, 'got group key in event')
    events.push(head)
  }

  await a.setGroup(groupKey)
  t.alike(a.core.header.group.key, b4a.alloc(32, 1), 'a has a group')

  await a.append('beep')

  t.is(events.length, 1)
  t.alike(events, [
    {
      key: a.core.key,
      length: 1,
      fork: 0
    }
  ])

  await a.truncate(0)

  t.is(events.length, 2)
  t.alike(
    events,
    [
      {
        key: a.core.key,
        length: 1,
        fork: 0
      },
      {
        key: a.core.key,
        length: 0,
        fork: 1
      }
    ],
    'forked event'
  )

  await a.append('beep')

  t.is(events.length, 3)
  t.alike(events, [
    {
      key: a.core.key,
      length: 1,
      fork: 0
    },
    {
      key: a.core.key,
      length: 0,
      fork: 1
    },
    {
      key: a.core.key,
      length: 1,
      fork: 1
    }
  ])
})
