const test = require('brittle')
const b4a = require('b4a')
const { once } = require('events')
const Rache = require('rache')
const Hypercore = require('hypercore')
const crypto = require('hypercore-crypto')

const Corestore = require('../')
const { create, toArray, replicate } = require('./helpers')

test('basic', async function (t) {
  const store = await create(t)

  const core = store.get({ name: 'test' })
  const core2 = store.get({ name: 'test' })

  await core.ready()
  await core2.ready()

  t.alike(core.key, core2.key, 'same core')
  t.is(core.core, core2.core, 'same internal core')

  t.is(core.manifest.signers.length, 1)
  t.unlike(core.key, core.manifest.signers[0].publicKey)

  await core.close()
  await core2.close()
})

test('user data is forwarded to the session', async function (t) {
  const store = await create(t)

  const core = store.get({ name: 'test', userData: { referrer: b4a.from('hello') } })
  await core.ready()

  t.alike(await core.getUserData('referrer'), b4a.from('hello'))

  await core.close()
})

test('basic non parallel', async function (t) {
  const store = await create(t)

  const core = store.get({ name: 'test' })
  await core.ready()

  const core2 = store.get({ name: 'test' })
  await core2.ready()

  t.alike(core.key, core2.key, 'same core')
  t.is(core.core, core2.core, 'same internal core')

  t.is(core.manifest.signers.length, 1)
  t.unlike(core.key, core.manifest.signers[0].publicKey)

  await core.close()
  await core2.close()
})

test('pass primary key', async function (t) {
  const primaryKey = b4a.alloc(32, 1)
  let key = null

  {
    const dir = await t.tmp()
    const store = new Corestore(dir, { primaryKey, unsafe: true })

    t.alike(store.primaryKey, primaryKey)

    const core = store.get({ name: 'test' })
    await core.ready()

    key = core.key

    await core.close()
    await store.close()

    const store2 = new Corestore(dir)
    await store2.ready()

    t.alike(store2.primaryKey, primaryKey)

    await store2.close()
  }

  {
    const dir = await t.tmp()

    const store = new Corestore(dir, { primaryKey, unsafe: true })

    const core = store.get({ name: 'test' })
    await core.ready()

    t.alike(core.key, key)

    await core.close()
    await store.close()
  }
})

test('pass treeCache options', async (t) => {
  const dir = await t.tmp()

  const store = new Corestore(dir, { treeCache: { maxSize: 128, maxAge: 1337 } })
  await store.ready()

  t.is(store.storage.treeCache.maxSize, 128, 'set maxSize')
  t.is(store.storage.treeCache.maxAge, 1337, 'set maxAge')
  await store.close()
})

test('global cache is passed down', async function (t) {
  const dir = await t.tmp()
  const store = new Corestore(dir, { globalCache: new Rache({ maxSize: 4 }) })

  t.ok(store.globalCache)

  const core = store.get({ name: 'hello' })
  await core.ready()

  t.ok(core.globalCache)

  await core.close()
  await store.close()
})

test('pass allowLatestBlock get option', async (t) => {
  const sourceStore = await create(t)

  const coreSource = sourceStore.get({ name: 'test' })
  t.teardown(() => coreSource.close())
  await coreSource.ready()

  await coreSource.append(Array(10).fill('a'))

  const store = await create(t)
  const core = store.get({ key: coreSource.key, allowLatestBlock: true })
  t.teardown(() => core.close())
  await core.ready()

  t.is(core.length, 0, 'starts length = 0')
  t.absent(await core.has(coreSource.length - 1), 'starts w/o block')

  const synced = once(core, 'append')
  replicate(core, coreSource, t)
  await synced

  const replicated = once(core, 'append')
  await coreSource.append('b')
  await replicated
  t.is(core.length, coreSource.length, 'gets length of source')
  t.ok(await core.has(coreSource.length - 1), 'starts w/o block')
})

test('set active: false / passive corestore', async function (t) {
  const passive = new Corestore(await t.tmp(), { active: false })
  t.teardown(() => passive.close())

  // Existing core
  const a = passive.get({ name: 'existing' })
  t.teardown(() => a.close())
  await a.ready()
  await a.append('beep')

  const peer = new Corestore(await t.tmp())
  t.teardown(() => peer.close())

  replicate(passive, peer, t)

  t.is(a.replicator._attached.size, 0, 'existing core isnt attached')

  const keyPair = crypto.keyPair()
  const manifest = {
    signers: [{ publicKey: keyPair.publicKey }]
  }

  const key = Hypercore.key(manifest)

  // Open core that will come from peer
  const b = passive.get({ key })
  t.teardown(() => b.close())
  await b.ready()
  t.ok(b.replicator.downloading, 'new core is downloading')
  t.is(b.replicator._attached.size, 0, 'new core not attached')

  const bFromPeer = peer.get({ keyPair })
  t.teardown(() => bFromPeer.close())
  await bFromPeer.ready()

  await new Promise(setImmediate) // let events propagate

  t.is(b.replicator._attached.size, 1, 'peer open core causes it to attach')
})

test('session pre ready', async function (t) {
  const dir = await t.tmp()
  const store = new Corestore(dir)

  const a = store.get({ name: 'test' })
  const b = a.session()

  await a.ready()
  await b.ready()

  await a.close()
  await b.close()

  await store.close()
})

test('weak ref to react to cores opening', async function (t) {
  t.plan(2)

  const s = setInterval(() => {}, 1000)

  const dir = await t.tmp()
  const store = new Corestore(dir)

  t.teardown(() => clearInterval(s))
  t.teardown(() => store.close())

  store.watch(function (core) {
    const s = new Hypercore({ core, weak: true })

    t.pass('weak ref opened passively')

    s.on('close', function () {
      t.pass('weak ref closed passively')
    })
  })

  const core = store.get({ name: 'hello' })

  await core.ready()
  await core.close()
})

test('session of hypercore sessions are tracked in corestore sessions', async function (t) {
  const dir = await t.tmp()
  const store = new Corestore(dir)

  const session = store.session()

  const closed = t.test('session')
  closed.plan(2)

  const a = session.get({ name: 'test' })
  const b = a.session()

  a.on('close', () => closed.pass('a closed (explicit)'))
  b.on('close', () => closed.pass('b closed (implicit)'))

  await a.ready()
  await b.ready()

  await session.close()

  await closed

  await store.close()
})

test('named cores are stable', async function (t) {
  const dir = await t.tmp()
  const store = new Corestore(dir)

  await store.ready()
  const keyPair = await store.createKeyPair('test')

  const oldManifest = {
    version: 0,
    signers: [{ publicKey: keyPair.publicKey }]
  }

  const core = store.get({ name: 'test', manifest: oldManifest })
  await core.ready()

  const expected = core.manifest

  await core.close()
  await store.close()

  const fresh = new Corestore(dir)

  const freshCore = fresh.get({ name: 'test' })
  await freshCore.ready()

  t.alike(freshCore.manifest, expected)

  await freshCore.close()
  await fresh.close()
})

test('replicates', async function (t) {
  const store = new Corestore(await t.tmp())

  const a = store.get({ name: 'foo' })
  await a.append('hello')
  await a.close()

  const store2 = new Corestore(await t.tmp())
  const clone = store.get(a.key)

  const s1 = store2.replicate(true)
  const s2 = store.replicate(false)

  s1.pipe(s2).pipe(s1)

  t.alike(await clone.get(0), b4a.from('hello'))

  s1.destroy()
  s2.destroy()

  await store.close()
  await store2.close()
})

test('if key is passed, its available immediately', async function (t) {
  const store = new Corestore(await t.tmp())

  const a = store.get({ key: b4a.alloc(32) })
  t.alike(a.key, b4a.alloc(32))

  await a.close()
  await store.close()
})

test('finding peers (compat)', async function (t) {
  const store = new Corestore(await t.tmp())

  const done = store.findingPeers()

  const core = store.get({ key: b4a.alloc(32) })
  let waited = false

  setTimeout(() => {
    waited = true
    done()
  }, 500)

  await core.update()
  t.ok(waited, 'waited')

  await store.close()
})

test('audit', async function (t) {
  const store = new Corestore(await t.tmp())

  const a = store.get({ keyPair: crypto.keyPair() })
  const b = store.get({ keyPair: crypto.keyPair() })
  const c = store.get({ name: 'test' })
  const d = store.get({ name: 'another' })

  for (let i = 0; i < 100; i++) {
    if (i < 20) await a.append(i.toString())
    if (i < 40) await b.append(i.toString())
    if (i < 80) await c.append(i.toString())
    await d.append(i.toString())
  }

  let n = 0
  for await (const { audit } of store.audit()) {
    n++
    if (audit.droppedBits || audit.droppedBlocks || audit.droppedTreeNodes || audit.corrupt) {
      t.fail('bad core')
    }
  }

  t.is(n, 4)

  await a.close()
  await b.close()
  await c.close()
  await d.close()
  await store.close()
})

test('open by discovery key', async function (t) {
  const store = new Corestore(await t.tmp())

  const a = store.get({ discoveryKey: b4a.alloc(32) })

  try {
    await a.ready()
  } catch {
    t.ok('should fail')
  }

  const keyPair = crypto.keyPair()
  const manifest = {
    signers: [{ publicKey: keyPair.publicKey }]
  }

  const key = Hypercore.key(manifest)
  const discoveryKey = Hypercore.discoveryKey(key)

  const a1 = store.get({ discoveryKey })
  const a2 = store.get({ discoveryKey, key, manifest })

  try {
    await a1.ready()
  } catch {}

  await a2.ready()
  t.pass('a2 worked')

  a2.close()
  await store.close()
})

test('basic - open with a keypair, read-only session concurrently opened', async (t) => {
  const store = await create(t)

  {
    const keyPair = crypto.keyPair()
    const key = Hypercore.key({
      version: store.manifestVersion,
      signers: [{ signature: 'ed25519', publicKey: keyPair.publicKey }]
    })

    const core1 = store.get({ key, keyPair })
    await core1.ready()

    t.ok(core1.manifest)
  }

  {
    const keyPair = crypto.keyPair()
    const key = Hypercore.key({
      version: store.manifestVersion,
      signers: [{ signature: 'ed25519', publicKey: keyPair.publicKey }]
    })

    const core1 = store.get({ key })

    await core1.ready()
    t.absent(core1.manifest)

    const core2 = store.get({
      key,
      manifest: { signers: [{ publicKey: keyPair.publicKey }] },
      keyPair
    })
    await core2.ready()

    t.ok(core2.manifest)
  }
})

test('can set default manifest', async function (t) {
  const store = await create(t)

  const test = store.get({ name: 'test' })
  await test.ready()

  const key = test.key
  t.is(test.manifest.version, store.manifestVersion)

  await test.close()

  const other = store.manifestVersion === 1 ? 2 : 1
  const updated = store.session({ manifestVersion: other })

  const test2 = updated.get({ name: 'test' })
  await test2.ready()

  t.is(test2.manifest.version, store.manifestVersion)
  t.alike(test2.key, key)

  const test3 = updated.get({ name: 'test3' })
  await test3.ready()

  t.is(test3.manifest.version, other)

  await updated.close()
  await store.close()
})

test('get with manifestVersion', async function (t) {
  const store = await create(t)
  t.teardown(() => store.close())

  const other = store.manifestVersion === 1 ? 2 : 1

  const core = store.get({ name: 'test', manifestVersion: other })
  await core.ready()

  const keyPair = await store.createKeyPair('test')

  t.is(core.manifest.version, other)
  t.alike(core.key, Hypercore.key({ version: other, signers: [{ publicKey: keyPair.publicKey }] }))

  const def = store.get({ name: 'default' })
  await def.ready()

  t.is(def.manifest.version, store.manifestVersion)

  await core.close()

  // existing alias takes precedence over manifestVersion
  const reopened = store.get({ name: 'test', manifestVersion: store.manifestVersion })
  await reopened.ready()

  t.is(reopened.manifest.version, other)
  t.alike(reopened.key, core.key)

  await reopened.close()
  await def.close()
})

test('list stream', async function (t) {
  const store = await create(t)
  const namespace = store.namespace('test')
  t.teardown(() => store.close())

  const expectedAll = []
  const expeactedNamespace = []

  for (let i = 0; i < 10; i++) {
    if (i < 5) {
      const core = store.get({ name: `core${i}` })
      await core.ready()
      expectedAll.push(core.discoveryKey)
    } else {
      const core = namespace.get({ name: `core${i}` })
      await core.ready()
      expectedAll.push(core.discoveryKey)
      expeactedNamespace.push(core.discoveryKey)
    }
  }

  const discoveryKeysAll = await toArray(store.list())
  const discoveryKeysNamespace = await toArray(store.list(namespace.ns))

  t.comment('stream without arg sends all core discoveryKeys')
  t.alike(
    discoveryKeysAll
      .slice()
      .map((item) => item)
      .sort((a, b) => Buffer.compare(a, b)),
    expectedAll.slice().sort((a, b) => Buffer.compare(a, b))
  )
  t.comment('stream without namespace arg sends namespace core discoveryKeys')
  t.alike(
    discoveryKeysNamespace
      .slice()
      .map((item) => item)
      .sort((a, b) => Buffer.compare(a, b)),
    expeactedNamespace.slice().sort((a, b) => Buffer.compare(a, b))
  )

  t.comment('with and withough namespace dont return the same')
  t.unlike(
    discoveryKeysAll.slice().sort((a, b) => Buffer.compare(a, b)),
    discoveryKeysNamespace.slice().sort((a, b) => Buffer.compare(a, b))
  )

  t.comment('without namespace includes all of with namespace')
  t.ok(discoveryKeysNamespace.every((b) => discoveryKeysAll.some((a) => a.equals(b))))
})

test('manifest is persisted', async function (t) {
  const dir = await t.tmp()

  const random = crypto.randomBytes(32)
  const manifest = {
    quorum: 1,
    signers: [{ publicKey: random }]
  }
  const key = Hypercore.key(manifest)

  {
    const store = new Corestore(dir)

    const a = store.get({ key })
    await a.ready()

    t.is(a.manifest, null)

    const a2 = store.get({ manifest })
    await a2.ready()

    t.not(a.manifest, null)
    t.not(a2.manifest, null)

    await a.close()
    await a2.close()

    await store.close()
  }

  {
    const store = new Corestore(dir)

    const a = store.get({ key })
    await a.ready()
    await a.close()

    t.not(a.manifest, null)

    await store.close()
  }
})

test('open readOnly', async function (t) {
  const dir = await t.tmp()

  const store = new Corestore(dir)
  await store.ready()
  t.teardown(() => store.close())

  const storeReadOnly = new Corestore(dir, {
    readOnly: true
  })
  await storeReadOnly.ready()
  t.teardown(() => storeReadOnly.close())

  t.absent(store.readOnly)
  t.ok(storeReadOnly.readOnly)
  t.ok(storeReadOnly.storage.readOnly)

  t.is(storeReadOnly.storage.db.path, store.storage.db.path)

  await storeReadOnly.suspend()
  await storeReadOnly.resume()

  t.ok(storeReadOnly.readOnly)
  t.ok(storeReadOnly.storage.readOnly)
})

test('open pushOnly', async function (t) {
  const dir = await t.tmp()

  const store = new Corestore(dir)
  await store.ready()

  t.teardown(() => store.close())

  const off = store.get({ name: 'off' })
  await off.ready()

  t.absent(off.replicator.pushOnly)

  const on = store.get({ name: 'on', pushOnly: true })
  await on.ready()

  t.ok(on.replicator.pushOnly)
})

test('enable alwaysLatestBlock', async function (t) {
  const sourceStore = await create(t)

  const coreSource = sourceStore.get({ name: 'test' })
  t.teardown(() => coreSource.close())
  await coreSource.ready()

  const coreSource2 = sourceStore.get({ name: 'test2' })
  t.teardown(() => coreSource.close())
  await coreSource2.ready()

  await coreSource.append(b4a.from('block0'))
  await coreSource.append(b4a.from('block1'))
  await coreSource2.append(b4a.from('block0'))
  await coreSource2.append(b4a.from('block1'))

  const dir = await t.tmp()

  const store = new Corestore(dir, { alwaysLatestBlock: true })
  await store.ready()

  const core = store.get(coreSource.key)
  await core.ready()

  {
    const synced = once(core, 'append')
    replicate(core, coreSource, t)
    await synced
  }
  {
    const synced = once(core, 'append')
    await coreSource.append(b4a.from('block2'))
    await synced
    t.is(core.length, 3, 'sanity check')
    t.ok(await core.has(2), 'got block')
    t.not(await core.has(1), 'did not get other block')
  }

  const core2 = store.get({ key: coreSource2.key, allowLatestBlock: false })
  await core2.ready()

  {
    const synced = once(core2, 'append')
    replicate(core2, coreSource2, t)
    await synced
  }
  {
    const synced = once(core2, 'append')
    await coreSource2.append(b4a.from('block2'))
    await synced
    t.is(core2.length, 3, 'sanity check')
    t.absent(await core2.has(2), 'did not got block')
  }

  const session = store.session()
  t.is(session.alwaysLatestBlock, true, 'passed to session')

  const ns = store.namespace('ns')
  t.is(ns.alwaysLatestBlock, true, 'passed to namespace')

  await store.close()

  const store2 = new Corestore(dir)
  t.is(store2.alwaysLatestBlock, false, 'default false')
  await store2.close()
})

test('corestores set does not grow when sessions are closed', async function (t) {
  const store = await create(t)

  const before = store.corestores.size
  const sessions = []

  for (let i = 0; i < 10; i++) sessions.push(store.session())
  await Promise.all(sessions.map((s) => s.ready()))
  t.ok(store.corestores.size > before, 'sanity check: corestores set grew')

  await Promise.all(sessions.map((s) => s.close()))
  t.is(store.corestores.size, before, 'corestores set should not grow after sessions are closed')
})

test('namespace sessions are removed from corestores set on close', async function (t) {
  const store = await create(t)

  const before = store.corestores.size
  const sessions = []

  for (let i = 0; i < 10; i++) sessions.push(store.namespace('ns-' + i))
  await Promise.all(sessions.map((s) => s.ready()))
  t.ok(store.corestores.size > before, 'sanity check: corestores set grew')

  await Promise.all(sessions.map((s) => s.close()))
  t.is(store.corestores.size, before, 'corestores set should not grow after namespaces are closed')
})

test('closing a session with its own sessions array does not gc the tracked sessions', async function (t) {
  const store = await create(t)

  const core = store.get({ name: 'test' })
  await core.ready()

  t.is(store.sessions.list(core.id).length, 1, 'sanity check: core is tracked')

  // inherits ongc from the parent but has a private sessions array
  const child = core.session({ sessions: [] })
  await child.ready()

  t.is(child.sessions.length, 1, 'child tracks itself in its own array')
  t.is(store.sessions.list(core.id).length, 1, 'child is not in the tracked array')

  await child.close()

  t.is(store.sessions.size, 1, 'tracker entry still exists after child close')
  t.is(store.sessions.list(core.id).length, 1, 'parent is still tracked after child close')

  await core.close()

  t.is(store.sessions.size, 0, 'tracker entry is removed when the last tracked session closes')
})

test('watchers are cleared when store is closed', async function (t) {
  const dir = await t.tmp()
  const store = new Corestore(dir)

  const fn = () => {}
  store.watch(fn)

  t.ok(store.watchers !== null, 'watchers set exists before close')

  await store.close()

  t.is(store.watchers, null, 'watchers set should be null after close')
})

test('findingPeers pending callbacks are drained on store close', async function (t) {
  const store = await create(t)

  const done = store.findingPeers()

  t.ok(
    store._findingPeers.pending.length > 0 || store._findingPeers.count > 0,
    'findingPeers is active'
  )

  // Close without calling done() — pending should still be cleared
  await store.close()

  if (store._findingPeers !== null) {
    t.is(store._findingPeers.pending.length, 0, 'pending callbacks should be drained after close')
    t.is(store._findingPeers.count, 0, 'count should be zero after close')
  } else {
    t.pass('_findingPeers was cleaned up')
  }

  done() // dbl check what happens if user calls this also
  t.pass('no crash when awaiting done() after the underlying store closed')
})

test('staticify takes manifest fields', async function (t) {
  const store = await create(t)

  const core = store.get({ name: 'source' })
  await core.append(['a', 'b', 'c'])

  const userData = b4a.from('mapped from somewhere')

  const plain = await store.staticify(core)
  const extended = await store.staticify(core, { manifest: { version: 2, userData } })

  t.is(plain.manifest.version, 1, 'defaults are kept without manifest fields')
  t.is(plain.manifest.userData, null)

  t.is(extended.manifest.version, 2, 'the version is taken from the fields')
  t.alike(extended.manifest.userData, userData, 'and the user data')
  t.is(extended.manifest.prologue.length, core.length, 'the prologue still covers the source')
  t.alike(extended.key, Hypercore.key(extended.manifest), 'the key is the key of that manifest')
  t.unlike(extended.key, plain.key, 'which differs from the default one')

  t.is(extended.length, core.length)
  for (let i = 0; i < core.length; i++) {
    t.alike(await extended.get(i), await core.get(i), 'block ' + i + ' is the source block')
  }
  t.absent(extended.writable, 'the copy is static')

  const reopened = store.get({ key: extended.key })
  await reopened.ready()
  t.alike(reopened.manifest.userData, userData, 'reopened by key it has the same manifest')
  await reopened.close()

  await plain.close()
  await extended.close()
  await core.close()
})

test('get by key after core was opened by discovery key exposes the key sync', async function (t) {
  const dir = await t.tmp()

  let store = new Corestore(dir)
  const core = store.get({ name: 'test' })
  await core.append('hello')
  const key = core.key
  const discoveryKey = core.discoveryKey
  await store.close()

  store = new Corestore(dir)
  t.teardown(() => store.close())
  await store.ready()

  // simulates a peer announcing the core during replication
  store._openCore(discoveryKey, { createIfMissing: false })

  const session = store.get({ key })
  t.alike(session.key, key, 'key is known before the session is ready')
  t.is(session.id, core.id, 'id is known before the session is ready')

  await session.ready()
  t.alike(session.key, key, 'key is still correct after ready')
  t.is(session.length, 1)
})

test('core that pairs while waiting for gc is not closed', async function (t) {
  const a = await create(t)
  const b = await create(t)

  const core = a.get({ name: 'core' })
  await core.append('a')

  replicate(a, b, t)
  await idle(core)
  await core.close()

  const clone = b.get({ key: core.key })
  await clone.get(0)

  gc(a)
  t.ok(a.cores.get(core.discoveryKey), 'open while a peer uses it')

  await b.close()
  await idle(core)

  gc(a)
  t.absent(a.cores.get(core.discoveryKey), 'closed once the peer is gone')
})

test('core handed to a waiting exclusive session is not closed', async function (t) {
  const store = await create(t)

  const a = store.get({ name: 'core', exclusive: true })
  await a.ready()

  const b = store.get({ key: a.key, exclusive: true })
  await a.close()
  await b.ready()

  gc(store)
  t.ok(store.cores.get(b.discoveryKey), 'open while the session is open')

  await b.close()

  gc(store)
  t.absent(store.cores.get(b.discoveryKey), 'closed once the session is closed')
})

// all strikes at once instead of waiting for the interval
function gc(store) {
  for (let i = 0; i < 4; i++) store.cores._gcCycle()
}

// no peer left and none being opened
async function idle(core) {
  while (!core.core.replicator.idle()) await new Promise((resolve) => setTimeout(resolve, 10))
}
