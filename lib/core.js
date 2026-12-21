const crypto = require('hypercore-crypto')
const b4a = require('b4a')
const unslab = require('unslab')
const z32 = require('z32')
const flat = require('flat-tree')
const Mutex = require('./mutex')
const { MerkleTree, ReorgBatch } = require('./merkle-tree')
const BitInterlude = require('./bit-interlude')
const Bitfield = require('./bitfield')
const RemoteBitfield = require('./remote-bitfield')
const {
  BAD_ARGUMENT,
  STORAGE_EMPTY,
  STORAGE_CONFLICT,
  INVALID_SIGNATURE,
  INVALID_CHECKSUM
} = require('hypercore-errors')
const Verifier = require('./verifier')
const audit = require('./audit')
const copyPrologue = require('./copy-prologue')
const SessionState = require('./session-state')
const Replicator = require('./replicator')

module.exports = class Core {
  constructor(db, opts = {}) {
    this.db = db
    this.storage = null
    this.replicator = new Replicator(this, opts)
    this.sessionStates = []
    this.monitors = []
    this.activeSessions = 0
    this.orphaned = false
    this.gc = 0 // corestore uses this to main a gc strike pool

    this.id = opts.key ? z32.encode(opts.key) : null
    this.key = opts.key || null
    this.discoveryKey = opts.discoveryKey || (opts.key && crypto.discoveryKey(opts.key)) || null
    this.manifest = null
    this.opening = null
    this.closing = null
    this.exclusive = null

    this.preupdate = null
    this.header = null
    this.compat = false
    this.bitfield = null
    this.verifier = null
    this.truncating = 0
    this.skipBitfield = null
    this.globalCache = opts.globalCache || null
    this.autoClose = opts.autoClose !== false
    this.onidle = noop
    this.ongroupupdate = noop

    this.state = null
    this.opened = false
    this.destroyed = false
    this.closed = false

    this.hintsChanged = false
    this.remoteContiguousLengthChanged = false

    this._bitfield = null
    this._verifies = null
    this._verifiesFlushed = null
    this._legacy = !!opts.legacy
    this._repairMode = false
    this._tailContiguousStart = -1
    this._tailContiguousEnd = 0

    this.opening = this._open(opts)
    this.opening.catch(noop)
  }

  static setRecoveryPeers(peers) {
    SessionState.RECOVERY_PEERS = peers
  }

  ready() {
    return this.opening
  }

  addMonitor(s) {
    if (s._monitorIndex >= 0) return
    s._monitorIndex = this.monitors.push(s) - 1
  }

  removeMonitor(s) {
    if (s._monitorIndex < 0) return
    const head = this.monitors.pop()
    if (head !== s) this.monitors[(head._monitorIndex = s._monitorIndex)] = head
    s._monitorIndex = -1
  }

  emitRemoteContiguousLength() {
    if (!this.remoteContiguousLengthChanged) return
    this.remoteContiguousLengthChanged = false

    const length = this.header.hints.remoteContiguousLength

    for (let i = this.monitors.length - 1; i >= 0; i--) {
      this.monitors[i].emit('remote-contiguous-length', length)
    }
  }

  emitManifest() {
    for (let i = this.monitors.length - 1; i >= 0; i--) {
      this.monitors[i].emit('manifest')
    }
  }

  createUserDataStream(opts, session = this.state) {
    return session.storage.createUserDataStream(opts)
  }

  allSessions() {
    const sessions = []
    for (const state of this.sessionStates) {
      if (state.sessions.length) sessions.push(...state.sessions)
    }
    return sessions
  }

  hasSession() {
    return this.activeSessions !== 0
  }

  emitOrphaned() {
    if (this.orphaned === true) return
    this.orphaned = true

    for (const s of this.allSessions()) {
      if (s._stateIndex === -1 || s.closing !== null) continue
      s.emit('orphaned')
    }
  }

  compact() {
    const compacting = []
    for (const s of this.sessionStates) {
      compacting.push(s.storage.compact())
    }
    return Promise.all(compacting)
  }

  checkIfIdle() {
    if (!this.opened || this.destroyed === true || this.hasSession() === true) return
    this.emitOrphaned()
    if (this.hasSession() === true) return // a listener may have re-opened the core
    if (this.replicator.idle() === false) return
    if (this.state === null || this.state.mutex.idle() === false) return
    this.onidle()
  }

  async lockExclusive() {
    if (this.exclusive === null) this.exclusive = new Mutex()
    await this.exclusive.lock()
  }

  unlockExclusive() {
    if (this.exclusive !== null) this.exclusive.unlock()
  }

  async _open(opts) {
    try {
      await this._tryOpen(opts)
    } catch (err) {
      this.onidle()
      throw err
    }

    this.opened = true

    // always make sure we get an initial update
    if (this.state.length === 0 && !isWritableHeader(this.header)) {
      this.replicator.setDownloading(true)
      this.replicator.setDownloading(false)
    }
  }

  async _tryOpen(opts) {
    if (opts.preopen) await opts.preopen // just a hook to allow exclusive access here...

    let storage = await this.db.resumeCore(this.discoveryKey)

    let overwrite = opts.overwrite === true

    const force = opts.force === true
    const createIfMissing = opts.createIfMissing !== false
    // kill this flag soon
    const legacy = !!opts.legacy

    // default to true for now if no manifest is provided
    let compat = opts.compat === true || (opts.compat !== false && !opts.manifest)

    let header = storage ? parseHeader(await getCoreInfo(storage)) : null

    const hadManifest = !!header && !!header.manifest && !!header.key
    const hadKeyPair = !!header && !!header.keyPair

    if (force && opts.key && header && !b4a.equals(header.key, opts.key)) {
      overwrite = true
    }

    if (!header && opts.discoveryKey && !(opts.key || opts.manifest)) {
      throw STORAGE_EMPTY('No Hypercore is stored here', this.discoveryKey)
    }

    if (!header || overwrite) {
      if (!createIfMissing) {
        throw STORAGE_EMPTY('No Hypercore is stored here', this.discoveryKey)
      }

      if (compat) {
        if (opts.key && opts.keyPair && !b4a.equals(opts.key, opts.keyPair.publicKey)) {
          throw BAD_ARGUMENT('Key must match publicKey when in compat mode', this.discoveryKey)
        }
      }

      const keyPair = opts.keyPair || (opts.key ? null : crypto.keyPair())

      const defaultManifest =
        !opts.manifest &&
        (!!opts.compat || !opts.key || !!(keyPair && b4a.equals(opts.key, keyPair.publicKey)))
      const manifest = defaultManifest
        ? Verifier.defaultSignerManifest(opts.key || keyPair.publicKey)
        : Verifier.createManifest(opts.manifest)

      header = {
        key: opts.key || (compat ? manifest.signers[0].publicKey : Verifier.manifestHash(manifest)),
        manifest,
        keyPair: keyPair
          ? { publicKey: keyPair.publicKey, secretKey: keyPair.secretKey || null }
          : null,
        frozen: false,
        tree: {
          fork: 0,
          length: 0,
          rootHash: null,
          signature: null,
          timestamp: 0
        },
        group: null,
        hints: {
          reorgs: [],
          contiguousLength: 0,
          remoteContiguousLength: 0,
          recovering: 0,
          tailContiguousLength: 0
        }
      }

      const discoveryKey = opts.discoveryKey || crypto.discoveryKey(header.key)

      storage = await this.db.createCore({
        key: header.key,
        manifest,
        keyPair,
        frozen: false,
        discoveryKey,
        userData: opts.userData || [],
        alias: opts.alias || null
      })
    }

    // unslab the long lived buffers to avoid keeping the slab alive
    header.key = unslab(header.key)

    if (header.tree) {
      header.tree.rootHash = unslab(header.tree.rootHash)
      header.tree.signature = unslab(header.tree.signature)
    }

    if (header.keyPair) {
      header.keyPair.publicKey = unslab(header.keyPair.publicKey)
      header.keyPair.secretKey = unslab(header.keyPair.secretKey)
    }

    if (header.keyPair) {
      header.keyPair.publicKey = unslab(header.keyPair.publicKey)
      header.keyPair.secretKey = unslab(header.keyPair.secretKey)
    }

    if (opts.manifest) {
      const manifest = Verifier.createManifest(opts.manifest)

      // if we provide a manifest and no key, verify that the stored key is the same
      if (!opts.key && !Verifier.isValidManifest(header.key, manifest)) {
        throw STORAGE_CONFLICT('Manifest does not hash to provided key', this.discoveryKey)
      }

      if (!header.manifest) header.manifest = manifest
    }

    if (opts.key && !b4a.equals(header.key, opts.key)) {
      throw STORAGE_CONFLICT('Another Hypercore is stored here', this.discoveryKey)
    }

    // if we signalled compat, but already now this core isn't disable it
    if (compat && header.manifest && !Verifier.isCompat(header.key, header.manifest)) {
      compat = false
    } else if (!compat && header.manifest && Verifier.isCompat(header.key, header.manifest)) {
      compat = true
    }

    const prologue = header.manifest ? header.manifest.prologue : null

    const bitfield = await Bitfield.open(storage, header.tree.length)

    const treeInfo = {
      fork: header.tree.fork,
      length: header.tree.length,
      signature: header.tree.signature,
      roots: await maybeGetRootsFromStorage(storage, header.tree.length),
      prologue
    }

    this._repairMode = !treeInfo.roots.length && treeInfo.length && !overwrite
    // Set push only mode if in repair mode
    if (this._repairMode) {
      this.replicator.setPushOnly(true)
    }

    if (opts.group) {
      if (!header.group) header.group = await this.db.createGroup(opts.group)
      else if (!b4a.equals(header.group.key, opts.group)) {
        throw STORAGE_CONFLICT(
          'Core is already register to group: ' + b4a.toString(header.group.key, 'hex')
        )
      }

      const tx = storage.write()
      tx.setGroup(header.group)
      await tx.flush()
    }

    if (overwrite) {
      const tx = storage.write()
      tx.deleteTreeNodeRange(0, -1)
      tx.deleteBlockRange(0, -1)
      bitfield.clear(tx)
      await tx.flush()
    }

    const len = bitfield.findFirst(false, header.hints.contiguousLength)
    if (header.hints.contiguousLength !== len && !storage.readOnly) {
      header.hints.contiguousLength = len
      const tx = storage.write()
      tx.setHints(header.hints)
      await tx.flush()
    }

    this._seedTailContiguous(header, bitfield)

    // to unslab
    if (header.manifest) {
      header.manifest = Verifier.createManifest(header.manifest)
      if (!hadManifest || (header.keyPair && !hadKeyPair)) {
        const tx = storage.write()
        tx.setAuth({
          key: header.key,
          discoveryKey: crypto.discoveryKey(header.key),
          manifest: header.manifest,
          keyPair: header.keyPair
        })
        await tx.flush()
      }
    }

    const verifier = header.manifest
      ? new Verifier(header.key, header.manifest, { crypto, legacy })
      : null

    this.storage = storage
    this.header = header
    this.compat = compat
    this.bitfield = bitfield
    this.verifier = verifier
    this.state = new SessionState(this, null, storage, treeInfo, null)

    if (this.key === null) this.key = this.header.key
    if (this.discoveryKey === null) this.discoveryKey = crypto.discoveryKey(this.key)
    if (this.id === null) this.id = z32.encode(this.key)
    if (this.manifest === null) this.manifest = this.header.manifest
  }

  async audit(opts) {
    await this.state.mutex.lock()

    try {
      return await audit(this, opts)
    } finally {
      this.state._unlock()
    }
  }

  async setGroup(group) {
    await this.state.mutex.lock()
    try {
      if (!this.header.group) this.header.group = await this.db.createGroup(group)
      else if (!b4a.equals(this.header.group.key, group)) {
        throw STORAGE_CONFLICT(
          'Core is already register to group: ' + b4a.toString(this.header.group.key, 'hex')
        )
      }

      const tx = this.storage.write()
      tx.setGroup(this.header.group)
      await tx.flush()
    } finally {
      this.state.mutex.unlock()
    }
  }

  async setManifest(manifest) {
    await this.state.mutex.lock()

    try {
      if (manifest && this.header.manifest === null) {
        manifest = Verifier.createManifest(manifest)

        if (!Verifier.isValidManifest(this.header.key, manifest)) {
          throw INVALID_CHECKSUM('Manifest hash does not match', this.discoveryKey)
        }

        const tx = this.state.createWriteBatch()
        this._setManifest(tx, manifest, null)
        await this.state.flush()
      }
    } finally {
      this.state._unlock()
    }
  }

  _setManifest(tx, manifest, keyPair) {
    if (!manifest && b4a.equals(keyPair.publicKey, this.header.key)) {
      manifest = Verifier.defaultSignerManifest(this.header.key)
    }
    if (!manifest) return

    const verifier = new Verifier(this.header.key, manifest, { legacy: this._legacy })

    if (verifier.prologue) this.state.prologue = Object.assign({}, verifier.prologue)

    this.manifest = this.header.manifest = manifest

    tx.setAuth({
      key: this.header.key,
      discoveryKey: this.discoveryKey,
      manifest,
      keyPair: this.header.keyPair
      // TODO: encryptionKey?
    })

    this.compat = verifier.compat
    this.verifier = verifier

    this.replicator.onupgrade()
    this.emitManifest()
  }

  async copyPrologue(src) {
    await this.state.mutex.lock()

    try {
      await src.mutex.lock()
    } catch (err) {
      this.state.mutex.unlock()
      throw err
    }

    try {
      await copyPrologue(src, this)
    } finally {
      src.mutex.unlock()
      this.state.mutex.unlock()
      this.checkIfIdle()
    }
  }

  flushed() {
    return this.state.flushed()
  }

  async _validateCommit(state, treeLength) {
    if (this.state.length > state.length) {
      return false // TODO: partial commit and truncation possible in the future
    }

    if (this.state.length > treeLength) {
      for (const root of this.state.roots) {
        const batchRoot = await MerkleTree.get(state, root.index)
        if (batchRoot.size !== root.size || !b4a.equals(batchRoot.hash, root.hash)) {
          return false
        }
      }
    }

    if (this.verifier === null) {
      return false // easier to assert than upsert
    }

    return true
  }

  _verifyBatchUpgrade(batch, manifest) {
    if (!this.header.manifest) {
      // compat, drop at some point
      if (!manifest) manifest = Verifier.defaultSignerManifest(this.header.key)

      if (
        !manifest ||
        !(
          Verifier.isValidManifest(this.header.key, manifest) ||
          Verifier.isCompat(this.header.key, manifest)
        )
      ) {
        throw INVALID_SIGNATURE('Proof contains an invalid manifest', this.discoveryKey) // TODO: proper error type
      }
    }

    const verifier =
      this.verifier ||
      new Verifier(this.header.key, Verifier.createManifest(manifest), { legacy: this._legacy })

    if (!verifier.verify(batch, batch.signature)) {
      throw INVALID_SIGNATURE('Proof contains an invalid signature', this.discoveryKey)
    }

    return manifest
  }

  async _verifyExclusive({ batch, bitfield, value, manifest }) {
    manifest = this._verifyBatchUpgrade(batch, manifest)

    if (
      !(await this.state._verifyBlock(
        batch,
        bitfield,
        value,
        this.header.manifest ? null : manifest
      ))
    ) {
      return false
    }

    if (!batch.upgraded && bitfield) {
      this.replicator.onhave(bitfield.start, bitfield.length, bitfield.drop)
    }

    return true
  }

  async _verifyShared() {
    if (!this._verifies.length) return false

    await this.state.mutex.lock()

    const tx = this.state.createWriteBatch()

    const verifies = this._verifies
    this._verifies = null
    this._verified = null

    try {
      for (const { batch, bitfield, value } of verifies) {
        if (!batch.commitable()) continue

        if (bitfield) {
          tx.putBlock(bitfield.start, value)
        }
      }

      const bits = new BitInterlude()

      for (let i = 0; i < verifies.length; i++) {
        const { batch, bitfield, manifest } = verifies[i]

        if (!batch.commitable()) {
          verifies[i] = null // signal that we cannot commit this one
          continue
        }

        if (bitfield) {
          bits.setRange(bitfield.start, bitfield.start + 1, true)
        }

        // if we got a manifest AND its strictly a non compat one, lets store it
        if (manifest && this.header.manifest === null) {
          if (!Verifier.isValidManifest(this.header.key, manifest)) {
            throw INVALID_CHECKSUM('Manifest hash does not match', this.discoveryKey)
          }
          this._setManifest(tx, manifest, null)
        }

        if (batch.commitable()) batch.commit(tx)
      }

      const ranges = bits.flush(tx, this.bitfield)

      await this.state.flush()

      for (const { start, end, value } of ranges) {
        this._setBitfieldRanges(start, end, value)
      }

      if (verifies.length > 0) this.replicator.cork()
      for (let i = 0; i < verifies.length; i++) {
        const bitfield = verifies[i] && verifies[i].bitfield
        if (bitfield) {
          this.updateContiguousLength(bitfield)
          this.replicator.onhave(bitfield.start, bitfield.length, bitfield.drop)
        }
      }
      if (verifies.length > 0) this.replicator.uncork()

      if (this.hintsChanged) await this.flushHints()
    } finally {
      this.state._clearActiveBatch()
      this.state.mutex.unlock()
    }

    return verifies[0] !== null
  }

  hintsPayload(overrides) {
    const hints = {
      contiguousLength: this.header.hints.contiguousLength,
      remoteContiguousLength: this.header.hints.remoteContiguousLength,
      recovering: this.header.hints.recovering,
      tailContiguousLength: this.tailHintFor(this.state.length)
    }

    return overrides ? Object.assign(hints, overrides) : hints
  }

  // whether cache can be used for hint
  tailHintFor(length) {
    if (this._tailContiguousStart === -1) return 0
    if (this._tailContiguousEnd !== length) return 0
    return length - this._tailContiguousStart
  }

  tailHintAfterClear(start, end, length) {
    // overlaps w/ cache, so invalidate
    if (end > this._tailContiguousStart && start < this._tailContiguousEnd) return 0
    return this.tailHintFor(length)
  }

  // appending fills [from, to) completely, so a cached run that already reached
  // `from` just extends to `to` - no scan and no dependence on the bitfield
  tailHintAfterAppend(from, to) {
    if (this._tailContiguousStart === -1) return 0
    if (this._tailContiguousEnd !== from) return 0
    return to - this._tailContiguousStart
  }

  async flushHints() {
    if (!this.hintsChanged) return
    this.hintsChanged = false // we unset this immediately as a "debounce"

    const tx = this.state.storage.write()

    tx.setHints(this.hintsPayload())

    await tx.flush()
  }

  async checkConflict(proof, from) {
    if (this.state.length < proof.upgrade.length || proof.fork !== this.state.fork) {
      // out of date this proof - ignore for now
      return false
    }

    // sanity check -> no manifest, no way to verify
    if (!this.header.manifest) {
      return false
    }

    let batch = null

    try {
      batch = MerkleTree.verifyFullyRemote(this.state, proof)
      this._verifyBatchUpgrade(batch, proof.manifest)
    } catch {
      return true
    }

    const remoteRoots = getBatchRoots(batch, proof.upgrade.length)
    if (remoteRoots === null) return false

    const roots = await maybeGetRootsFromStorage(this.storage, proof.upgrade.length)
    const remoteTreeHash = crypto.tree(remoteRoots)
    const localTreeHash = crypto.tree(roots)

    try {
      const rx = this.state.storage.read()
      const treeProofPromise = MerkleTree.proof(this.state, rx, {
        block: null,
        hash: null,
        seek: null,
        upgrade: {
          start: 0,
          length: proof.upgrade.length
        }
      })

      rx.tryFlush()

      const treeProof = await treeProofPromise

      const verifyBatch = MerkleTree.verifyFullyRemote(this.state, await treeProof.settle())
      this._verifyBatchUpgrade(verifyBatch, this.header.manifest)
    } catch (err) {
      if (err.code !== 'INVALID_OPERATION') return true

      return !(await this._repairTreeNodes(proof))
    }

    // both proofs are valid, now check if they forked
    if (b4a.equals(localTreeHash, remoteTreeHash)) return false

    await this.state.mutex.lock()

    try {
      const tx = this.state.createWriteBatch()

      this.header.frozen = true

      tx.setAuth({
        key: this.header.key,
        discoveryKey: this.discoveryKey,
        manifest: this.header.manifest,
        keyPair: this.header.keyPair,
        frozen: true
      })

      await this.state.flush()
    } finally {
      this.state.mutex.unlock()
    }

    // tmp log so we can see these
    const id = b4a.toString(this.discoveryKey, 'hex')
    console.log(
      '[hypercore] conflict detected in ' +
        id +
        ' (writable=' +
        !!this.header.keyPair +
        ',quorum=' +
        this.header.manifest.quorum +
        ')'
    )
    await this._onconflict(proof)
    return true
  }

  async _repairTreeNodes(proof) {
    if (!this._repairMode) return false

    await this.state.mutex.lock()

    for (let i = this.monitors.length - 1; i >= 0; i--) {
      this.monitors[i].emit('repairing', proof)
    }

    let roots = null

    try {
      const batch = MerkleTree.verifyFullyRemote(this.state, proof)
      this._verifyBatchUpgrade(batch, proof.manifest)
      roots = getBatchRoots(batch, proof.upgrade.length)
    } catch {
      roots = null
    }

    if (roots === null) {
      this.state.mutex.unlock()
      for (let i = this.monitors.length - 1; i >= 0; i--) {
        this.monitors[i].emit('repair-failed')
      }
      return false
    }

    // Attempt to repair local merkle tree with remote roots
    const atom = this.storage.createAtom()
    const atomized = this.storage.atomize(atom)
    const tx = atomized.write()
    for (const node of roots) {
      tx.putTreeNode(node)
    }
    await tx.flush()

    // Try local proof again
    try {
      const rx = atomized.read()
      const treeProofPromise = MerkleTree.proof(this.state, rx, {
        block: null,
        hash: null,
        seek: null,
        upgrade: {
          start: 0,
          length: proof.upgrade.length
        }
      })

      rx.tryFlush()

      const treeProof = await treeProofPromise

      const verifyBatch = MerkleTree.verifyFullyRemote(this.state, await treeProof.settle())
      this._verifyBatchUpgrade(verifyBatch, this.header.manifest)
    } catch (err) {
      this.state.mutex.unlock()
      for (let i = this.monitors.length - 1; i >= 0; i--) {
        this.monitors[i].emit('repair-failed')
      }
      return false
    }

    await atom.flush()

    for (let i = this.monitors.length - 1; i >= 0; i--) {
      this.monitors[i].emit('repaired', proof)
    }
    this.replicator.setPushOnly(false)
    this.state.mutex.unlock()
    return true
  }

  async verifyReorg(proof) {
    const batch = new ReorgBatch(this.state)
    await MerkleTree.reorg(this.state, proof, batch)
    const manifest = this._verifyBatchUpgrade(batch, proof.manifest)

    if (manifest && !this.header.manifest) {
      await this.state.mutex.lock()
      try {
        if (manifest && this.header.manifest === null) {
          const tx = this.state.createWriteBatch()
          this._setManifest(tx, Verifier.createManifest(manifest), null)
          await this.state.flush()
        }
      } finally {
        this.state._unlock()
      }
    }

    return batch
  }

  async verify(proof, from) {
    // We cannot apply "other forks" atm.
    // We should probably still try and they are likely super similar for non upgrades
    // but this is easy atm (and the above layer will just retry)
    if (proof.fork !== this.state.fork) return false

    if (proof.upgrade && proof.upgrade.start !== this.state.length) {
      const length = this.state.length
      proof = await MerkleTree.refit(this.state, proof)

      // the nodes it carries cannot bridge our current length. the proof is not invalid, just not applicable to us
      if (proof === null) return false

      // refitting yields, so the tree may have moved under us.
      // note that commitable() cannot catch this as it samples the fork after the fact
      if (this.state.fork !== proof.fork || this.state.length !== length) return false
    }

    const batch = await MerkleTree.verify(this.state, proof)

    if (batch.upgraded && batch.length <= this.state.length) {
      await batch.downgrade()
    }

    if (!batch.commitable()) {
      return false
    }

    const value = (proof.block && proof.block.value) || null
    const op = {
      batch,
      bitfield: value && { drop: false, start: proof.block.index, length: 1 },
      value,
      manifest: proof.manifest,
      from
    }

    if (batch.upgraded) {
      return this._verifyExclusive(op)
    }

    if (this._verifies !== null) {
      const verifies = this._verifies
      const i = verifies.push(op)
      await this._verified
      return verifies[i] !== null
    }

    this._verifies = [op]
    this._verified = this._verifyShared()

    return this._verified
  }

  async reorg(batch) {
    if (!batch.commitable()) return false

    this.truncating++

    try {
      await this.state.reorg(batch)
    } finally {
      this.truncating--
    }

    return true
  }

  openSkipBitfield() {
    if (this.skipBitfield !== null) return this.skipBitfield
    this.skipBitfield = new RemoteBitfield()
    const buf = this.bitfield.toBuffer(this.state.length)
    const bitfield = new Uint32Array(buf.buffer, buf.byteOffset, buf.byteLength / 4)
    this.skipBitfield.insert(0, bitfield)
    return this.skipBitfield
  }

  _seedTailContiguous(header, bitfield) {
    const length = header.tree.length
    const hinted = header.hints.tailContiguousLength

    if (hinted > 0 && hinted <= length) {
      this._tailContiguousStart = bitfield.lastUnset(length - hinted - 1) + 1
      this._tailContiguousEnd = length
      return
    }

    if (length === 0) {
      this._tailContiguousStart = 0
      this._tailContiguousEnd = 0
    }

    // Presume needs rescan
  }

  _setBitfieldRanges(start, end, value) {
    this.bitfield.setRange(start, end, value)
    if (this.skipBitfield !== null) this.skipBitfield.setRange(start, end, value)

    if (start >= end || this._tailContiguousStart === -1) return

    const prevStart = this._tailContiguousStart
    const prevEnd = this._tailContiguousEnd

    this._updateTailContiguous(start, end, value)

    if (this._tailContiguousStart !== prevStart || this._tailContiguousEnd !== prevEnd) {
      this.hintsChanged = true
    }
  }

  _updateTailContiguous(start, end, value) {
    if (value) {
      if (start <= this._tailContiguousEnd && end >= this._tailContiguousStart) {
        if (end > this._tailContiguousEnd) this._tailContiguousEnd = end
        if (start < this._tailContiguousStart) {
          this._tailContiguousStart = this.bitfield.lastUnset(start - 1) + 1
        }
      }
      return
    }

    if (end > this.state.length && this._tailContiguousEnd > this.state.length) {
      // Shrinking reorg may clear blocks below the new end; invalidate only when the
      // whole cached run is gone, else crop and let the overlap rule below drop the
      // replaced blocks.
      if (this._tailContiguousStart >= this.state.length) {
        this._tailContiguousStart = -1
        this._tailContiguousEnd = this.state.length
        return
      }
      this._tailContiguousEnd = this.state.length
    }

    if (end > this._tailContiguousStart && start < this._tailContiguousEnd) {
      this._tailContiguousStart = Math.min(end, this._tailContiguousEnd)
    }
  }

  get tailContiguousLength() {
    const length = this.state.length

    if (this._tailContiguousStart !== -1) {
      if (length === this._tailContiguousEnd) return length - this._tailContiguousStart

      // Retain the known tail when the new head is missing. Downloading just that head
      // can then extend the cached interval without rescanning the old suffix.
      if (!this.bitfield.get(length - 1)) return 0
    }

    const start = this.bitfield.lastUnset(length - 1) + 1
    this._tailContiguousStart = start
    this._tailContiguousEnd = length
    this.hintsChanged = true
    return length - start
  }

  close() {
    if (!this.closing) this.closing = this._close()
    return this.closing
  }

  updateContiguousLength(bitfield) {
    const contig = updateContigBatch(this.header.hints.contiguousLength, bitfield, this.bitfield)

    if (contig.length !== -1 && contig.length !== this.header.hints.contiguousLength) {
      this.header.hints.contiguousLength = contig.length
      this.hintsChanged = true
    }
  }

  updateRemoteContiguousLength(length) {
    this.header.hints.remoteContiguousLength = length
    this.hintsChanged = true
    this.remoteContiguousLengthChanged = true
  }

  onappend(tree, bitfield) {
    this.header.tree = tree

    if (!bitfield) {
      this.replicator.onupgrade()
      return
    }

    this.replicator.cork()

    const { start, length, drop } = bitfield

    this._setBitfieldRanges(start, start + length, true)
    this.updateContiguousLength({ start, length, drop: false })

    this.replicator.onupgrade()
    this.replicator.onhave(start, length, drop)
    this.replicator.uncork()
  }

  ontruncate(tree, { start, length }) {
    if (tree) this.header.tree = tree

    this.replicator.cork()

    this.replicator.ontruncate(start, length)
    this.replicator.onhave(start, length, true)
    this.replicator.onupgrade()
    this.replicator.uncork()

    for (const sessionState of this.sessionStates) {
      if (start < sessionState.snapshotCompatLength) sessionState.snapshotCompatLength = start
    }

    this._setBitfieldRanges(start, start + length, false)
    this.updateContiguousLength({ start, length, drop: true })
  }

  async _onconflict(proof) {
    await this.replicator.onconflict()

    for (let i = this.monitors.length - 1; i >= 0; i--) {
      const s = this.monitors[i]
      s.emit('conflict', proof.upgrade.length, proof.fork, proof)
    }

    const err = new Error('Two conflicting signatures exist for length ' + proof.upgrade.length)
    await this.closeAllSessions(err)
  }

  async closeAllSessions(err) {
    // this.sessions modifies itself when a session closes
    // This way we ensure we indeed iterate over all sessions
    const sessions = this.allSessions()

    const all = []
    for (const s of sessions) all.push(s.close({ error: err, force: false })) // force false or else infinite recursion
    await Promise.allSettled(all)
  }

  // closes every session and deletes the core from storage
  async purge({ compact = true } = {}) {
    if (this.closing !== null) throw new Error('Cannot purge a closed core')

    const db = this.db
    const ptr = this.storage.core
    const autoClose = this.autoClose

    // closing the last session would close the storage along with the core
    this.autoClose = false

    try {
      await this.closeAllSessions(null)
      if (this.hasSession() === true) throw new Error('Cannot purge while sessions are open')
      await this.close()
    } catch (err) {
      this.autoClose = autoClose
      throw err
    }

    await db.deleteCore(ptr, { compact })

    if (autoClose) await db.close()
  }

  async destroy() {
    if (this.destroyed === true) return
    this.destroyed = true

    if (this.hasSession() === true) throw new Error('Cannot destroy while sessions are open')

    const weakSessions = this.allSessions()

    if (this.replicator) this.replicator.destroy()
    if (this.state) await this.state.close()

    // close all pending weak sessions...
    for (const s of weakSessions) s.close().catch(noop)
  }

  async _close() {
    if (this.opened === false) await this.opening
    if (this.hasSession() === true) throw new Error('Cannot close while sessions are open')

    if (this.replicator) await this.replicator.close()

    if (this.hintsChanged && this.state !== null && !this.storage.readOnly) {
      try {
        await this.flushHints()
      } catch {
        this.hintsChanged = false
      }
    }

    await this.destroy()
    if (this.autoClose) await this.storage.store.close()

    this.closed = true
  }
}

function updateContigBatch(start, upd, bitfield) {
  const end = upd.start + upd.length

  let c = start

  if (upd.drop) {
    // If we dropped a block in the current contig range, "downgrade" it
    if (c > upd.start) {
      c = upd.start
    }
  } else {
    if (c <= end && c >= upd.start) {
      c = end
      while (bitfield.get(c)) c++
    }
  }

  if (c === start) {
    return {
      length: -1
    }
  }

  if (c > start) {
    return {
      length: c
    }
  }

  return {
    length: c
  }
}

function getDefaultTree() {
  return {
    fork: 0,
    length: 0,
    rootHash: null,
    signature: null,
    timestamp: 0
  }
}

function parseHeader(info) {
  if (!info) return null

  return {
    key: info.key,
    manifest: info.manifest,
    external: null,
    keyPair: info.keyPair,
    tree: info.head || getDefaultTree(),
    group: info.group,
    hints: {
      reorgs: [],
      contiguousLength: info.hints ? info.hints.contiguousLength : 0,
      remoteContiguousLength: info.hints ? info.hints.remoteContiguousLength : 0,
      recovering: info.hints ? info.hints.recovering : 0,
      tailContiguousLength: info.hints ? info.hints.tailContiguousLength || 0 : 0
    }
  }
}

function getBatchRoots(batch, length) {
  const roots = []

  for (const index of flat.fullRoots(2 * length)) {
    const node = getBatchNode(batch, index)
    if (node === null) return null
    roots.push(node)
  }

  return roots
}

function getBatchNode(batch, index) {
  for (let i = batch.nodes.length - 1; i >= 0; i--) {
    if (batch.nodes[i].index === index) return batch.nodes[i]
  }

  return null
}

async function maybeGetRootsFromStorage(storage, length) {
  try {
    return length ? await MerkleTree.getRootsFromStorage(storage, length) : []
  } catch (err) {
    if (err.code !== 'INVALID_OPERATION') throw err
    // If INVALID_OPERATION, a root is likely missing so load empty roots to try to recover
    return []
  }
}

function isWritableHeader(header) {
  return !!(header && header.keyPair && header.keyPair.secretKey)
}

function noop() {}

async function getCoreInfo(storage) {
  const r = storage.read()

  const auth = r.getAuth()
  const head = r.getHead()
  const hints = r.getHints()
  const group = r.getGroup()

  r.tryFlush()

  const [authInfo, headInfo, hintsInfo, groupInfo] = await Promise.all([auth, head, hints, group])
  return {
    ...authInfo,
    head: headInfo,
    hints: hintsInfo,
    group: groupInfo
  }
}
