const crypto = require('hypercore-crypto')
const b4a = require('b4a')
const assert = require('nanoassert')
const flat = require('flat-tree')
const quickbit = require('./compat').quickbit
const HypercoreStorage = require('hypercore-storage')

const {
  BAD_ARGUMENT,
  INVALID_OPERATION,
  INVALID_SIGNATURE,
  ASSERTION,
  REQUEST_TIMEOUT,
  SESSION_CLOSED,
  SESSION_NOT_WRITABLE
} = require('hypercore-errors')

const RECOVERY_RETRY = 5000 // between looks for a recovery peer
const RECOVERY_POLL = 250 // between checks of the recovery peers
const RECOVERY_SETTLE = 8000 // for which the recovery peers must have nothing more for us

const Mutex = require('./mutex')
const Bitfield = require('./bitfield')
const { MerkleTree, MerkleTreeBatch } = require('./merkle-tree')

class SessionState {
  constructor(core, parent, storage, treeInfo, name) {
    this.core = core
    this.index = this.core.sessionStates.push(this) - 1

    this.storage = storage
    this.name = name
    this.sessions = []
    this.reads = new Map()

    // small hack to close old storages as late as possible.
    // TODO: add a read lock so we can avoid that
    this.lingers = null

    this.parent = parent
    this.atomized = null
    this.mutex = new Mutex()

    // merkle state
    this.roots = treeInfo.roots.length ? treeInfo.roots : []
    this.fork = treeInfo.fork || 0
    this.length = this.roots.length ? MerkleTree.span(this.roots) / 2 : treeInfo.length
    this.byteLength = MerkleTree.size(this.roots)
    this.prologue = treeInfo.prologue || null
    this.signature = treeInfo.signature || null

    this.snapshotCompatLength = this.isSnapshot()
      ? Math.min(this.length, this.core.state.length)
      : -1
    this.lastTruncation = null
    this.groupUpdated = false

    this.active = 0

    this._activeTx = null
    this._pendingBitfield = null
    this._pendingClears = null
    this._treeChanged = false

    this.ref()
  }

  static RECOVERY_PEERS = null

  readBlock(index) {
    const reads = this.reads

    let reading = reads.get(index)
    if (reading !== undefined) return reading

    const rx = this.storage.read()
    reading = rx.getBlock(index)
    rx.tryFlush()

    reads.set(index, reading)
    reading.then(ondone, ondone)

    return reading

    function ondone() {
      reads.delete(index)
    }
  }

  isSnapshot() {
    return this.storage.snapshotted
  }

  isDefault() {
    return this.core.state === this || this.isAtomicDefault()
  }

  isAtomicDefault() {
    return !!this.storage.atom && !!this.parent && this.parent.isDefault()
  }

  createTreeBatch() {
    return new MerkleTreeBatch(this)
  }

  addSession(s) {
    if (s._stateIndex !== -1) return
    s._stateIndex = this.sessions.push(s) - 1
    if (s.weak === false && this.core.activeSessions++ === 0) this.core.orphaned = false
  }

  removeSession(s) {
    if (s._stateIndex === -1) return
    const head = this.sessions.pop()
    if (head !== s) this.sessions[(head._stateIndex = s._stateIndex)] = head
    s._stateIndex = -1
    if (s.weak === false) this.core.activeSessions--
    this.core.checkIfIdle()
  }

  flushedLength() {
    if (this.isDefault() || this.isSnapshot()) return this.length
    const deps = this.storage.dependencies
    if (deps.length) return deps[deps.length - 1].length
    return 0
  }

  signedLength() {
    const l = Math.min(this.flushedLength(), this.core.state.length)
    return this.isSnapshot() && l > this.snapshotCompatLength ? this.snapshotCompatLength : l
  }

  unref() {
    if (--this.active > 0) return
    this.close().catch(noop) // technically async, but only for the last db session
  }

  ref() {
    this.active++
    return this
  }

  hash() {
    return MerkleTree.hash(this)
  }

  setRoots(roots) {
    this.roots = roots
    this.length = MerkleTree.span(roots) / 2
    this.byteLength = MerkleTree.size(roots)
  }

  get encryptionFork() {
    return this.isDefault() ? this.fork : this.core.header.tree.fork
  }

  async _updateSnapshotStorage(storage) {
    const atom = this.atomized
    if (!atom || !atom.flushing) return this.treeInfo()
    while (atom.flushing) await atom.flushed()

    let rx = storage.read()
    const headPromise = rx.getHead()
    const authPromise = rx.getAuth()
    const depPromise = rx.getDependency()

    rx.tryFlush()
    const [head, auth, dep] = await Promise.all([headPromise, authPromise, depPromise])

    storage.setDependencyHead(dep)

    const fork = head ? head.fork : 0
    const length = head ? head.length : 0

    rx = storage.read()
    const rootPromises = []
    for (const r of flat.fullRoots(length * 2)) {
      rootPromises.push(rx.getTreeNode(r))
    }

    rx.tryFlush()

    const roots = await Promise.all(rootPromises)

    // dbl check if we are hitting an regression from earler
    for (const root of roots) {
      if (root === null) {
        throw new Error(
          'Bad snapshot from atomized session, id = ' +
            this.core.id +
            ' length = ' +
            length +
            ' fork = ' +
            fork
        )
      }
    }

    return {
      fork,
      roots,
      length,
      prologue: auth.manifest && auth.manifest.prologue,
      signature: head && head.signature
    }
  }

  treeInfo() {
    return {
      fork: this.fork,
      roots: this.roots.slice(),
      length: this.length,
      prologue: this.prologue,
      signature: this.signature
    }
  }

  async close() {
    if (this.index === -1) return

    this.active = 0
    this.mutex.destroy(new Error('Closed')).catch(noop)
    if (this.parent && this.parent.atomized) this.parent.atomized = null

    const closing = this.storage.close()

    const head = this.core.sessionStates.pop()
    if (head !== this) this.core.sessionStates[(head.index = this.index)] = head

    this.index = -1
    this.core.checkIfIdle()

    if (this.lingers !== null) {
      for (const storage of this.lingers) await storage.close()
    }

    return closing
  }

  async snapshot() {
    const storage = this.storage.snapshot()
    const treeInfo = await this._updateSnapshotStorage(storage)

    return new SessionState(this.core, null, storage, treeInfo, this.name)
  }

  updateDependency(tx, length) {
    const dependency = updateDependency(this, length, false)
    if (dependency) tx.setDependency(dependency)
    return dependency
  }

  updateGroupIndex(tx, tree) {
    const { pointer } = this.core.header.group

    tx.deleteGroupUpdate(pointer, this.core.header.tree.timestamp)
    tx.putGroupUpdate(pointer, tree.timestamp, this.core.header.key)

    this.groupUpdated = true
  }

  _clearActiveBatch() {
    this._activeTx = null
  }

  createWriteBatch() {
    assert(!this._activeTx && !this.storage.snapshotted)

    this._activeTx = this.storage.write()
    return this._activeTx
  }

  _unlock() {
    this._clearActiveBatch()
    this.mutex.unlock()
    this.core.checkIfIdle()
  }

  _flushHooks() {
    if (!this.groupUpdated) return
    this.groupUpdated = false
    this.core.ongroupupdate(this.core.header.group.key, {
      key: this.core.key,
      length: this.length,
      fork: this.fork
    })
  }

  async flush() {
    const tx = this._activeTx
    this._activeTx = null

    try {
      if (!(await tx.flush())) return false
    } finally {
      this._clearActiveBatch()
    }

    this.lastTruncation = null
    return true
  }

  _precommit(state) {
    assert(
      state.parent === this && state.storage.core.dataPointer === this.storage.core.dataPointer,
      'Atomic state must flush to parent'
    )
    // Later draft writes cannot cancel clears already captured by this flush.
    if (state._pendingClears) state._pendingClears.captured = true

    // an atom that did not change this core still holds the head it started from, flush ours over it
    if (!state._treeChanged && !state._pendingClears && headMoved(state, this)) {
      const tx = state.storage.write()
      tx.setHead({
        fork: this.fork,
        length: this.length,
        rootHash: this.hash(),
        signature: this.signature,
        timestamp: Date.now()
      })
      tx.flush()
    }
  }

  async _commit() {
    await this.mutex.lock()

    try {
      const bitfield = this._pendingBitfield
      if (!this._pendingClears) this._pendingBitfield = null
      this.lastTruncation = null
      await this.parent._oncommit(this, bitfield)
    } finally {
      this.mutex.unlock()
    }
  }

  async _oncommit(src, bitfield) {
    await this.mutex.lock()

    try {
      const currLength = this.length

      const clears = src._pendingClears
      // A failed or overlapping flush can discard part of the pending append too.
      if (clears && bitfield) markRange(clears.pages, bitfield.start, src.length)
      const masks = clears ? [...clears.pages].sort(([a], [b]) => a - b) : []
      const rx = this.storage.read()
      const reads = [rx.getDependency()]
      for (const [index] of masks) {
        if (index * Bitfield.BITS_PER_PAGE >= src.length) break
        reads.push(rx.getBitfieldPage(index))
      }
      rx.tryFlush()

      const [dependency, ...pages] = await Promise.all(reads)

      // an atom that did not change this core must not move it back to where the atom started
      if (!src._treeChanged && !clears) {
        if (dependency) this.storage.setDependencyHead(dependency)
        return
      }
      src._treeChanged = false

      this.fork = src.fork
      this.length = src.length
      this.byteLength = src.byteLength
      this.roots = src.roots.slice()
      this.signature = src.signature

      const tree = {
        fork: this.fork,
        length: this.length,
        rootHash: this.hash(),
        signature: this.signature,
        timestamp: Date.now()
      }

      if (this.isDefault() && this.core.header.group) {
        const tx = this.createWriteBatch()
        this.updateGroupIndex(tx, tree)
        await this.flush()
        if (!clears) this._flushHooks()
      }

      if (dependency) this.storage.setDependencyHead(dependency)

      const b = bitfield
      const holes = clears && committedHoles(masks, pages, this.length)
      if (clears) {
        src._pendingBitfield = null
        src._pendingClears = null
        for (const { start, end } of holes) this._applyClear(start, end)
        if (this.core.header.hints.contiguousLength > clears.start) this.core.hintsChanged = true
      }

      const truncated = b && b.truncated && b.start < currLength
      if (truncated) {
        this.ontruncate(tree, b.start, currLength, true, !!clears)
        if (!clears && b.appends === 0) return
      }

      // Announce only surviving runs, but emit a single session append.
      let append = b ? { start: b.start, length: b.appends, drop: false } : null
      if (append && holes) {
        for (const { start, end } of holes) {
          if (end <= append.start) continue
          append.length = Math.max(0, start - append.start)
          if (end === this.length) break
          if (append.length) this.core.onappend(tree, append)
          append = { start: end, length: this.length - end, drop: false }
        }
        if (!append.length) append = null
      }
      if (truncated && clears) {
        if (b.appends) this.core.onappend(tree, append)
        this._emitTruncate(tree, b.start)
        if (b.appends) this._emitAppend()
      } else {
        this.onappend(tree, append, true)
      }

      if (this.core.hintsChanged && this.isDefault()) await this.core.flushHints()
    } finally {
      this._unlock()
    }
  }

  async setUserData(key, value) {
    await this.mutex.lock()

    try {
      const tx = this.createWriteBatch()
      tx.putUserData(key, value)

      return await this.flush()
    } finally {
      this._unlock()
    }
  }

  async _verifyBlock(batch, bitfield, value, manifest, from) {
    await this.mutex.lock()

    try {
      if (batch.upgraded && batch.length <= this.length) {
        await batch.downgrade()
      }

      if (!batch.commitable()) {
        return false
      }

      if (this.core.preupdate !== null) {
        await this.core.preupdate(batch, this.core.header.key)
      }

      const tx = this.createWriteBatch()

      if (bitfield) {
        tx.putBlock(bitfield.start, value)
      }

      if (bitfield && this.isDefault()) {
        await storeBitfieldRange(this.storage, tx, bitfield.start, bitfield.start + 1, true)
      }

      if (manifest) this.core._setManifest(tx, manifest, null)

      assert(batch.commitable(), 'Should still be commitable')
      batch.commit(tx)

      const head = {
        fork: batch.fork,
        length: batch.length,
        rootHash: batch.hash(),
        signature: batch.signature,
        timestamp: Date.now()
      }

      if (batch.upgraded) {
        tx.setHead(head)

        // the tail hint is relative to the head, so invalidate it in the same tx
        if (this.isDefault()) {
          tx.setHints(this.core.hintsPayload({ tailContiguousLength: 0 }))
        }

        if (this.core.header.group) {
          this.updateGroupIndex(tx, head)
        }
      }

      const flushed = await this.flush()

      if (batch.upgraded) {
        this.roots = batch.roots
        this.length = batch.length
        this.byteLength = batch.byteLength
        this.fork = batch.fork
        this.signature = batch.signature

        this.onappend(head, bitfield, flushed)
      }

      if (this.core.hintsChanged && this.isDefault()) await this.core.flushHints()
    } finally {
      this._unlock()
    }

    return true
  }

  async truncate(length, fork, { signature, keyPair } = {}) {
    if (!keyPair && this.isDefault()) keyPair = this.core.header.keyPair

    await this.mutex.lock()

    try {
      if (this.prologue && length < this.prologue.length) {
        throw INVALID_OPERATION('Truncation breaks prologue', this.core.discoveryKey)
      }
      if (length > this.length) {
        throw INVALID_OPERATION(
          'Not a truncation, ' + length + ' must be less or equal to ' + this.length,
          this.core.discoveryKey
        )
      }

      const batch = this.createTreeBatch()
      await MerkleTree.truncate(this, length, batch, fork)

      if (signature) {
        batch.signature = signature
        this.core._verifyBatchUpgrade(batch)
      } else if (keyPair) {
        batch.signature = this.core.verifier.sign(batch, keyPair)
      }

      const tx = this.createWriteBatch()

      // upsert compat manifest
      if (this.core.verifier === null && keyPair) this.core._setManifest(tx, null, keyPair)

      const { dependency, tree, roots } = await this._truncate(tx, batch)

      for (const sessionState of this.core.sessionStates) {
        if (
          sessionState.isSnapshot() &&
          sessionState.name === this.name &&
          length < sessionState.snapshotCompatLength
        ) {
          sessionState.snapshotCompatLength = length
        }
      }

      const flushed = await this.flush()

      this.fork = tree.fork
      this.length = tree.length
      this.byteLength = MerkleTree.size(roots)
      this.roots = roots
      this.signature = tree.signature

      if (dependency) this.storage.setDependencyHead(dependency)

      this.ontruncate(tree, tree.length, batch.treeLength, flushed)

      if (this.core.hintsChanged && this.isDefault()) await this.core.flushHints()
    } finally {
      this._unlock()
    }
  }

  async reorg(batch) {
    await this.mutex.lock()

    const storage = this.createWriteBatch()

    try {
      if (!batch.commitable()) return false

      const { dependency, tree } = await this._truncate(storage, batch)

      const flushed = await this.flush()

      this.fork = batch.fork
      this.length = batch.length
      this.byteLength = batch.byteLength
      this.roots = batch.roots
      this.signature = batch.signature

      if (dependency) this.storage.setDependencyHead(dependency)

      this.ontruncate(tree, batch.ancestors, batch.treeLength, flushed)

      if (this.core.hintsChanged && this.isDefault()) await this.core.flushHints()
    } finally {
      this._unlock()
    }
  }

  async _truncate(storage, batch) {
    storage.deleteBlockRange(batch.ancestors, batch.treeLength)

    assert(batch.commitable(), 'Batch must be commitable')

    const tree = {
      fork: batch.fork,
      length: batch.length,
      rootHash: batch.hash(),
      signature: batch.signature,
      timestamp: Date.now()
    }

    if (this.isDefault() && this.core.header.group) {
      this.updateGroupIndex(storage, tree)
    }

    storage.setHead(tree)
    batch.commit(storage)

    const truncated = batch.length < this.flushedLength()
    const dependency = truncated ? updateDependency(this, batch.length, true) : null

    if (dependency) storage.setDependency(dependency)

    if (this.isDefault()) {
      await storeBitfieldRange(this.storage, storage, batch.ancestors, batch.treeLength, false)

      let contiguousLength = this.core.header.hints.contiguousLength
      if (batch.ancestors < contiguousLength) {
        contiguousLength = batch.ancestors
        this.core.header.hints.remoteContiguousLength = Math.min(
          batch.length,
          this.core.header.hints.remoteContiguousLength
        )
      }

      storage.setHints(this._hintsPayload({ contiguousLength, tailContiguousLength: 0 }))
    }

    return { dependency, tree, roots: batch.roots }
  }

  _hintsPayload(overrides, overwriteFrom = Infinity) {
    const hints = this.core.hintsPayload(overrides)
    const clears = this._pendingClears
    if (clears && clears.start < overwriteFrom) {
      hints.contiguousLength = Math.min(hints.contiguousLength, clears.start)
      hints.tailContiguousLength = 0
    }
    return hints
  }

  _applyClear(start, end) {
    const length = end - start
    this.core.updateContiguousLength({ start, length, drop: true })
    this.core._setBitfieldRanges(start, end, false)
    this.core.replicator.onhave(start, length, true)
  }

  async clear(start, end, cleared) {
    await this.mutex.lock()

    try {
      const tx = this.createWriteBatch()

      const ite = flat.iterator(start * 2)
      while (!isRootIndex(ite.index, this.roots)) {
        const a = ite.index
        const b = ite.sibling()
        ite.parent()

        const [left, right] = flat.spans(b)
        const s = left / 2
        const e = right / 2 + 1
        const has = start <= s && e <= end ? false : this.core.bitfield.hasSet(s, e - s)
        if (has) break

        tx.deleteTreeNode(a)
        // delete the whole sibling subtree as it isnt needed per `has` check
        tx.deleteTreeNodeRange(left, right + 1)
      }

      if (this.isDefault()) {
        await storeBitfieldRange(this.storage, tx, start, end, false)

        const contiguousLength =
          start < this.core.header.hints.contiguousLength
            ? start
            : this.core.header.hints.contiguousLength

        tx.setHints(
          this._hintsPayload({
            contiguousLength,
            tailContiguousLength: this.core.tailHintAfterClear(start, end, this.length)
          })
        )
      }

      if (end - start === 1) tx.deleteBlock(start)
      else tx.deleteBlockRange(start, end)

      const dependency = start < this.flushedLength() ? updateDependency(this, start, true) : null

      if (this.isAtomicDefault() && start < this.length) {
        if (!this._pendingClears) this._pendingClears = { start, pages: new Map(), captured: false }
        const clears = this._pendingClears
        clears.start = Math.min(clears.start, start)
        markRange(clears.pages, start, Math.min(end, this.length))
      }

      const flushed = await this.flush()

      if (dependency) this.storage.setDependencyHead(dependency)

      if (this.isDefault() && flushed) {
        this._applyClear(start, end)
        if (this.core.hintsChanged) await this.core.flushHints()
      }
    } finally {
      this._unlock()
    }
  }

  // waits until the recovery peers have nothing more for us
  async waitForRecovery(session, writable, { timeout = 0, settle = RECOVERY_SETTLE } = {}) {
    if (!writable && !this.isDefault()) {
      throw BAD_ARGUMENT('Only the default session can recover', this.discoveryKey)
    }
    if (!writable && !SessionState.RECOVERY_PEERS) {
      throw BAD_ARGUMENT('No recovery peers configured', this.discoveryKey)
    }

    const length = this.length
    const replicator = this.core.replicator
    const deadline = timeout > 0 ? Date.now() + timeout : 0
    const polls = Math.max(1, Math.ceil(settle / RECOVERY_POLL))

    while (session === null ? this.core.closing === null : session.closing === null) {
      if (deadline !== 0 && Date.now() >= deadline) {
        throw REQUEST_TIMEOUT('Recovery timed out', this.discoveryKey)
      }

      let peers = getRecoveryPeers(replicator.peers)

      if (peers.length < 1) {
        await sleepOrClose(bounded(RECOVERY_RETRY, deadline), session)
        continue
      }

      let restart = false

      for (let i = 0; i < polls; i++) {
        await sleepOrClose(bounded(RECOVERY_POLL, deadline), session)

        peers = getRecoveryPeers(replicator.peers)

        const closing = session === null ? this.core.closing !== null : session.closing !== null
        if (closing || !validateRecoveryPeers(peers, this.length)) {
          restart = true
          break
        }
      }

      if (restart) continue

      if (this.length !== length && writable) {
        throw SESSION_NOT_WRITABLE('core recovered during append')
      }

      if (!this.core.header.hints.recovering) return

      this.core.header.hints.recovering = 0
      this.core.hintsChanged = true

      await this.mutex.lock()
      try {
        await this.core.flushHints()
        return
      } finally {
        this.mutex.unlock()
      }
    }

    throw SESSION_CLOSED('Cannot recover a closed session', this.discoveryKey)
  }

  async append(values, { signature, keyPair, preappend, postappend, maxLength = -1 } = {}) {
    if (!keyPair && this.isDefault()) keyPair = this.core.header.keyPair

    if (this.isDefault() && this.core.header.hints.recovering) {
      await this.waitForRecovery(null, true)
    }

    await this.mutex.lock()

    try {
      if (maxLength >= 0 && this.length + values.length > maxLength) {
        return { length: this.length, byteLength: this.byteLength }
      }

      const tx = this.createWriteBatch()

      // upsert compat manifest
      if (this.core.verifier === null && keyPair) this.core._setManifest(tx, null, keyPair)

      if (preappend) await preappend(values)

      if (!values.length) {
        await this.flush()
        return { length: this.length, byteLength: this.byteLength }
      }

      const batch = this.createTreeBatch()
      for (const val of values) batch.append(val)

      // only multisig can have prologue so signature is always present
      if (this.prologue && batch.length < this.prologue.length) {
        throw INVALID_OPERATION('Append is not consistent with prologue', this.core.discoveryKey)
      }

      if (signature) {
        batch.signature = signature
        this.core._verifyBatchUpgrade(batch)
      } else if (keyPair) {
        batch.signature = this.core.verifier.sign(batch, keyPair)
      }

      batch.commit(tx)

      const tree = {
        fork: batch.fork,
        length: batch.length,
        rootHash: batch.hash(),
        signature: batch.signature,
        timestamp: Date.now()
      }

      tx.setHead(tree)

      if (this.isDefault()) {
        await storeBitfieldRange(this.storage, tx, batch.ancestors, batch.length, true)

        // the head moves in this tx, so the tail hint has to move with it
        const contiguousLength =
          this.length === this.core.header.hints.contiguousLength
            ? this.length + values.length
            : this.core.header.hints.contiguousLength

        tx.setHints(
          this._hintsPayload({
            contiguousLength,
            tailContiguousLength: this.core.tailHintAfterAppend(this.length, batch.length)
          })
        )

        if (this.core.header.group) {
          this.updateGroupIndex(tx, tree)
        }
      }

      for (let i = 0; i < values.length; i++) {
        tx.putBlock(this.length + i, values[i])
      }

      const bitfield = {
        drop: false,
        start: batch.ancestors,
        length: values.length
      }

      const flushed = await this.flush()

      this.fork = batch.fork
      this.roots = batch.roots
      this.length = batch.length
      this.byteLength = batch.byteLength
      this.signature = batch.signature

      if (postappend) await postappend(values)

      this.onappend(tree, bitfield, flushed)

      if (this.core.hintsChanged && this.isDefault()) await this.core.flushHints()

      return { length: this.length, byteLength: this.byteLength }
    } finally {
      this._unlock()
    }
  }

  onappend(tree, bitfield, flushed) {
    this._treeChanged = true
    if (!flushed) this._updateBitfield(bitfield)
    else if (this.isDefault()) this.core.onappend(tree, bitfield)

    this._emitAppend()
  }

  _emitAppend() {
    for (let i = this.sessions.length - 1; i >= 0; i--) {
      this.sessions[i].emit('append')
    }

    this._flushHooks()
  }

  ontruncate(tree, to, from, flushed, defer = false) {
    const bitfield = { start: to, length: from - to, drop: true }

    this.lastTruncation = { from, to }
    this._treeChanged = true

    if (!flushed) this._updateBitfield(bitfield)
    else if (this.isDefault()) this.core.ontruncate(tree, bitfield)

    for (const sessionState of this.core.sessionStates) {
      if (
        sessionState.isSnapshot() &&
        sessionState.name === this.name &&
        to < sessionState.snapshotCompatLength
      ) {
        sessionState.snapshotCompatLength = to
      }
    }

    if (!defer) this._emitTruncate(tree, to)
  }

  _emitTruncate(tree, to) {
    for (let i = this.sessions.length - 1; i >= 0; i--) {
      this.sessions[i].emit('truncate', to, tree.fork)
    }

    this._flushHooks()
  }

  _updateBitfield(bitfield, flushed) {
    if (!bitfield) return

    const p = this._pendingBitfield
    const b = bitfield
    const clears = this._pendingClears
    if (clears && !clears.captured && b.start <= clears.start) clears.start = Infinity

    if (b.drop) {
      // truncation must be from end
      if (p && b.start + b.length !== p.start + p.appends) {
        throw INVALID_OPERATION('Atomic truncations must be contiguous', this.core.discoveryKey)
      }

      // actual truncation
      if (p === null || b.start < p.start) {
        this._pendingBitfield = { truncated: true, start: b.start, appends: 0 }
        return
      }

      // just clearing batch data
      p.appends = b.start - p.start

      // we cleared the current batch
      if (p.appends === 0) this._pendingBitfield = null

      return
    }

    if (p === null) {
      this._pendingBitfield = { truncated: false, start: b.start, appends: b.length }
      return
    }

    if (b.start !== p.start + p.appends) {
      throw INVALID_OPERATION('Atomic operations must be contiguous', this.core.discoveryKey)
    }

    p.appends += b.length
  }

  async catchup(length) {
    assert(!this.isDefault(), 'Cannot catchup signed state') // TODO: make this check better

    await this.mutex.lock()

    try {
      const origLength = this.length

      let sharedLength = 0
      for (let i = this.storage.dependencies.length - 1; i >= 0; i--) {
        const dep = this.storage.dependencies[i]
        if (dep.dataPointer === this.core.state.storage.core.dataPointer) {
          sharedLength = dep.length
          break
        }
      }

      const tx = this.createWriteBatch()
      const rx = this.core.state.storage.read()
      const rootPromises = []

      for (const root of flat.fullRoots(length * 2)) {
        rootPromises.push(rx.getTreeNode(root))
      }

      rx.tryFlush()

      const roots = await Promise.all(rootPromises)
      const truncating = sharedLength < origLength

      for (const node of roots) {
        if (node === null) {
          throw INVALID_OPERATION(
            'Invalid catchup length, tree nodes not available',
            this.core.discoveryKey
          )
        }
      }

      const fork = truncating ? this.fork + 1 : this.fork

      // overwrite it atm, TODO: keep what we can connect to the tree
      tx.deleteBlockRange(0, -1)
      tx.deleteTreeNodeRange(0, -1)
      tx.deleteBitfieldPageRange(0, -1)

      const tree = {
        fork,
        length,
        rootHash: crypto.tree(roots),
        signature: null,
        timestamp: Date.now()
      }

      // never default state so do not update group index
      tx.setHead(tree)

      // prop a better way to do this
      const dep = updateDependency(this, sharedLength, true)
      dep.length = length

      tx.setDependency(dep)

      const flushed = await this.flush()

      this.storage.setDependencyHead(dep)

      this.fork = tree.fork
      this.roots = roots
      this.length = tree.length
      this.byteLength = MerkleTree.size(roots)

      if (truncating) this.ontruncate(tree, sharedLength, origLength, flushed)
      if (sharedLength < length) this.onappend(tree, null, flushed)

      if (this.core.hintsChanged && this.isDefault()) await this.core.flushHints()
    } finally {
      this._unlock()
    }
  }

  async _overwrite(source, fork, length, treeLength, signature) {
    const blockPromises = []
    const treePromises = []
    const rootPromises = []

    const rx = source.storage.read()

    for (const root of flat.fullRoots(length * 2)) {
      rootPromises.push(rx.getTreeNode(root))
    }

    for (const index of flat.patch(treeLength * 2, length * 2)) {
      treePromises.push(rx.getTreeNode(index))
    }

    for (let i = treeLength; i < length; i++) {
      treePromises.push(rx.getTreeNode(i * 2))
      treePromises.push(rx.getTreeNode(i * 2 + 1))
      blockPromises.push(rx.getBlock(i))
    }

    rx.tryFlush()

    const [blocks, nodes, roots] = await Promise.all([
      Promise.all(blockPromises),
      Promise.all(treePromises),
      Promise.all(rootPromises)
    ])

    if (this.core.destroyed) throw new Error('Core destroyed')

    if (signature) {
      const batch = this.createTreeBatch()
      batch.roots = roots
      batch.length = length

      if (!this.core.verifier.verify(batch, signature)) {
        throw INVALID_SIGNATURE(
          'Signature is not valid over committed tree',
          this.core.discoveryKey
        )
      }
    }

    const tx = this.createWriteBatch()

    // truncate existing tree
    if (treeLength < this.length) {
      tx.deleteBlockRange(treeLength, this.length)
    }

    for (const root of roots) tx.putTreeNode(root)

    // no nodes will be copied in shallow mode
    for (const node of nodes) {
      if (node !== null) tx.putTreeNode(node)
    }

    for (let i = 0; i < blocks.length; i++) {
      assert(blocks[i] !== null, 'has block')
      tx.putBlock(i + treeLength, blocks[i])
    }

    const totalLength = Math.max(length, this.length)

    if (totalLength > treeLength) {
      const firstPage = getBitfieldPage(treeLength)
      const lastPage = getBitfieldPage(totalLength - 1)

      const srx = this.storage.read()
      const bitfieldPagePromise = srx.getBitfieldPage(firstPage)
      srx.tryFlush()

      const bitfieldPage = await bitfieldPagePromise

      let index = treeLength

      for (let i = firstPage; i <= lastPage; i++) {
        const page = b4a.alloc(Bitfield.BYTES_PER_PAGE)
        tx.putBitfieldPage(i, page)

        // copy existing bits in
        if (i === firstPage && bitfieldPage) page.set(bitfieldPage)

        if (index < length) {
          index = fillBitfieldPage(page, index, length, i, true)
          if (index < length) continue
        }

        if (index < this.length) {
          index = fillBitfieldPage(page, index, this.length, i, false)
        }
      }
    }

    const tree = {
      fork,
      length,
      rootHash: crypto.tree(roots),
      signature,
      timestamp: Date.now()
    }

    if (this.isDefault() && this.core.header.group) {
      this.updateGroupIndex(tx, tree)
    }

    const upgraded = treeLength < this.length || this.length < length || tree.fork !== this.fork

    if (upgraded) {
      tx.setHead(tree)

      // the tail hint is relative to the head, so invalidate it in the same tx
      if (this.isDefault()) {
        tx.setHints(this._hintsPayload({ tailContiguousLength: 0 }, treeLength))
      }
    }

    const flushed = await this.flush()

    this.fork = tree.fork
    this.roots = roots
    this.length = length
    this.byteLength = MerkleTree.size(roots)
    this.signature = signature

    return { tree, flushed }
  }

  static isParent(state, parent) {
    // atomic batches have parent set
    if (state.parent && state.parent === parent) return true

    return HypercoreStorage.isParentStorage(state.storage, parent.storage)
  }

  async commit(state, { signature, keyPair, length = state.length, treeLength = -1 } = {}) {
    assert(
      this.isDefault() || (this.parent && this.parent.isDefault()),
      'Can only commit into default state'
    )

    assert(SessionState.isParent(state, this), 'Cannot commit across cores')

    if (this.core._repairMode) {
      throw ASSERTION('Cannot commit while repair mode is on')
    }

    if (this.core.header.hints.recovering) {
      await this.waitForRecovery(null, true)
    }

    let srcLocked = false
    await this.mutex.lock()

    try {
      await state.mutex.lock()
      srcLocked = true

      if (treeLength === -1) treeLength = state.flushedLength()

      if (!(await this.core._validateCommit(state, treeLength))) return null
      if (this.length > length) return null

      if (this.length < length && !signature) {
        if (!keyPair) keyPair = this.core.header.keyPair
        const batch = state.createTreeBatch()
        if (length !== batch.length) await batch.restore(length)
        signature = this.core.verifier.sign(batch, keyPair)
      }

      const { tree, flushed } = await this._overwrite(
        state,
        this.fork,
        length,
        treeLength,
        signature
      )

      // gc blocks from source
      if (treeLength < length) {
        const tx = state.createWriteBatch()

        tx.deleteBlockRange(treeLength, length)
        const dependency = state.updateDependency(tx, length)

        await state.flush(tx)

        if (dependency) state.storage.setDependencyHead(dependency)
      }

      const bitfield = { start: treeLength, length: length - treeLength, drop: false }
      this.onappend(tree, bitfield, flushed)

      return {
        length: this.length,
        byteLength: this.byteLength
      }
    } finally {
      if (srcLocked) state._unlock()
      this._unlock()
    }
  }

  async _getTreeHeadAt(length) {
    if (length === null) return this.treeInfo()

    const head = getDefaultTree()

    head.length = length

    const roots = await MerkleTree.getRootsFromStorage(this.storage, length)
    const rootHash = crypto.tree(roots)

    head.fork = this.fork
    head.rootHash = rootHash

    if (length === this.length) head.signature = this.signature

    return head
  }

  _moveToCore(core, truncated, appended) {
    const head = this.core.sessionStates.pop()
    if (head !== this) this.core.sessionStates[(head.index = this.index)] = head

    this.core = core
    this.index = this.core.sessionStates.push(this) - 1

    for (let i = this.sessions.length - 1; i >= 0; i--) {
      const s = this.sessions[i]
      const manifest = s.manifest
      s.transferSession(this.core)
      if (!manifest && s.manifest) s.emit('manifest')
      if (truncated) s.emit('truncate', truncated.to, truncated.fork)
      if (appended) s.emit('append')
    }
  }

  async moveTo(core, length) {
    const state = core.state

    await this.mutex.lock()

    try {
      // if (state.storage && (await state.storage.resumeSession(this.name)) !== null) {
      //   throw STORAGE_CONFLICT('Batch has already been created')
      // }

      const treeLength = this.length

      let truncated = null
      let appended = false

      if (!this.isSnapshot()) {
        if (this.lingers === null) this.lingers = []
        this.lingers.push(this.storage)

        const resumed = await state.storage.resumeSession(this.name)

        const truncation = length < this.length ? await truncateAndFlush(this, length) : null
        const treeInfo = truncation
          ? truncation.tree
          : resumed
            ? null
            : await state._getTreeHeadAt(this.length)

        const fork = truncation ? this.fork + 1 : this.fork

        // todo: validate treeInfo

        let storage = null

        if (resumed) {
          storage = resumed
        } else {
          treeInfo.fork = fork
          storage = await state.storage.createSession(this.name, treeInfo)
        }

        const roots = await MerkleTree.getRootsFromStorage(storage, length)

        this.storage = storage
        this.reads = new Map()
        this.prologue = state.prologue
        this.fork = fork
        this.length = length
        this.byteLength = MerkleTree.size(roots)
        this.roots = roots

        if (truncation) {
          const { dependency } = truncation

          if (dependency) this.storage.setDependencyHead(dependency)
          truncated = { to: treeLength, fork }
        }

        if (this.length > treeLength) {
          appended = true
        }
      }

      for (let i = this.core.sessionStates.length - 1; i >= 0; i--) {
        const state = this.core.sessionStates[i]
        if (state === this) continue
        if (state.name === this.name) state._moveToCore(core.core)
      }

      this._moveToCore(core.core, truncated, appended)
    } finally {
      this._unlock()
    }
  }

  async createSession(name, overwrite, atom) {
    await this.mutex.lock()

    try {
      let storage = null
      let treeInfo = null

      if (!atom && !overwrite && this.storage) {
        storage = await this.storage.resumeSession(name)

        if (storage !== null) treeInfo = (await getCoreHead(storage)) || getDefaultTree()
      }

      const length = treeInfo ? treeInfo.length : this.length

      if (storage === null) {
        treeInfo = await this._getTreeHeadAt(length)

        if (atom) {
          storage = await this.storage.createAtomicSession(atom, treeInfo)
        } else {
          storage = await this.storage.createSession(name, treeInfo)
        }
      }

      if (this.atomized && atom) {
        throw new Error('Session already atomized')
      }

      const head = {
        fork: this.fork,
        roots:
          length === this.length
            ? this.roots.slice()
            : await MerkleTree.getRootsFromStorage(storage, length),
        length,
        prologue: this.prologue,
        signature: length === this.length ? this.signature : null
      }

      const state = new SessionState(
        this.core,
        atom ? this : null,
        storage,
        head,
        atom ? this.name : name
      )

      if (atom) {
        this.atomized = atom
        atom.preflush(this._precommit.bind(this, state))
        atom.onflush(state._commit.bind(state))
      }

      return state
    } finally {
      this._unlock()
    }
  }
}

module.exports = SessionState

function noop() {}

function headMoved(atomic, parent) {
  return (
    atomic.fork !== parent.fork ||
    atomic.length !== parent.length ||
    atomic.signature !== parent.signature
  )
}

function getBitfieldPage(index) {
  return Math.floor(index / Bitfield.BITS_PER_PAGE)
}

function fillBitfieldPage(page, start, end, pageIndex, value) {
  const offset = pageIndex * Bitfield.BITS_PER_PAGE
  const max = offset + Bitfield.BITS_PER_PAGE

  const index = max < end ? max : end

  const from = start - offset
  const to = index - offset

  quickbit.fill(page, value, from, to)

  return index
}

function markRange(pages, start, end) {
  for (let i = getBitfieldPage(start); start < end; i++) {
    if (!pages.has(i)) pages.set(i, b4a.alloc(Bitfield.BYTES_PER_PAGE))
    start = fillBitfieldPage(pages.get(i), start, end, i, true)
  }
}

function committedHoles(masks, pages, length) {
  const holes = []
  for (let i = 0; i < pages.length; i++) {
    const [index, mask] = masks[i]
    const offset = index * Bitfield.BITS_PER_PAGE
    if (pages[i]) quickbit.clear(mask, { field: pages[i], offset: 0 })

    let pos = 0
    while ((pos = quickbit.findFirst(mask, true, pos)) !== -1 && offset + pos < length) {
      const start = offset + pos
      pos = quickbit.findFirst(mask, false, pos + 1)
      if (pos === -1) pos = Bitfield.BITS_PER_PAGE
      const end = Math.min(length, offset + pos)
      const prev = holes[holes.length - 1]
      if (prev && prev.end === start) prev.end = end
      else holes.push({ start, end })
    }
  }
  return holes
}

async function storeBitfieldRange(storage, tx, from, to, value) {
  if (from >= to) return

  const firstPage = getBitfieldPage(from)
  const lastPage = getBitfieldPage(to - 1)

  let index = from

  const rx = storage.read()

  const promises = []
  for (let i = firstPage; i <= lastPage; i++) {
    promises.push(rx.getBitfieldPage(i))
  }

  rx.tryFlush()

  const pages = await Promise.all(promises)
  const cnt = lastPage - firstPage + 1

  for (let i = 0; i < cnt; i++) {
    const pageIndex = i + firstPage
    if (!pages[i]) pages[i] = b4a.alloc(Bitfield.BYTES_PER_PAGE)

    index = fillBitfieldPage(pages[i], index, to, pageIndex, value)
    tx.putBitfieldPage(pageIndex, pages[i])
  }
}

async function truncateAndFlush(s, length) {
  const batch = s.createTreeBatch()
  await MerkleTree.truncate(s, length, batch, s.fork)
  const tx = s.createWriteBatch()

  const info = await s._truncate(tx, batch)
  const flushed = await s.flush()

  return {
    tree: info.tree,
    roots: info.roots,
    dependency: info.dependency,
    flushed
  }
}

function updateDependency(state, length, truncated) {
  const i = state.storage.findDependencyIndex(length, truncated)
  if (i === -1) return null // skip default state and overlays of default

  return {
    dataPointer: state.storage.dependencies[i].dataPointer,
    length
  }
}

function getDefaultTree() {
  return {
    fork: 0,
    length: 0,
    rootHash: null,
    signature: null
  }
}

function getCoreHead(storage) {
  const b = storage.read()
  const p = b.getHead()
  b.tryFlush()
  return p
}

function isRootIndex(index, roots) {
  for (const node of roots) {
    if (node.index === index) return true
  }

  return false
}

// wakes early when the session closes, so recovery tears down at once
function sleepOrClose(ms, session) {
  return new Promise((resolve) => {
    const timer = setTimeout(done, ms)
    if (session !== null) session.once('close', done)

    function done() {
      clearTimeout(timer)
      if (session !== null) session.off('close', done)
      resolve()
    }
  })
}

function bounded(ms, deadline) {
  return deadline === 0 ? ms : Math.max(0, Math.min(ms, deadline - Date.now()))
}

function getRecoveryPeers(peers) {
  if (!SessionState.RECOVERY_PEERS) return peers

  const actual = []

  for (const p of peers) {
    for (const r of SessionState.RECOVERY_PEERS) {
      if (b4a.equals(p.remotePublicKey, r)) {
        actual.push(p)
        break
      }
    }
  }

  return actual
}

function validateRecoveryPeers(peers, length) {
  if (peers.length < 1) return false

  for (const p of peers) {
    if (p.remoteLength > length) return false
    if (p.remoteLength === 0 && !p.remoteSynced) return false
  }

  return true
}
