/* DEV DOCS
  Every hypercore has one Replicator object managing its connections to other peers.
  There is one Peer object per peer connected to the Hypercore.
  Hypercores do not know about other hypercores, so when a peer is connected to multiple cores, there exists one Peer object per core.

  Hypercore indicates block should be downloaded through methods like Replicator.addRange or Replicator.addBlock
  Hypercore calls Replicator.updateActivity every time a hypercore session opens/closes
  Replicator.updateActivity ensures the Hypercore is downloading blocks as expected
  Replicator keeps track of:
    - Which blocks need to be downloaded (Replicator._blocks)
    - Which blocks currently have inflight requests (Replicator._inflight)

  Blocks are requested from remote peers by Peer objects. The flow is:
    - The replicator's updatePeer method gets called
    - The replicator detects whether the Peer can accept more requests (for example by checking if it's maxed out on inflight blocks)
    - The replicator then tells the Peer what to request (e.g. Peer_requestRange or Peer._requestBlock methods)

  The Peer object is responsible for tracking
    - Which blocks does the Peer have available (tracked in remoteBitfield)
    - Which blocks are you actively looking for from this peer (tracked in missingBlocks)
    - How many blocks are currently inflight (tracked in inflight)
  The Peer uses this information to decide which blocks to request from the peer in response to _requestRange requests and the like.
*/

const b4a = require('b4a')
const safetyCatch = require('safety-catch')
const RandomIterator = require('random-array-iterator')
const flatTree = require('flat-tree')
const Mutex = require('./mutex')
const ReceiverQueue = require('./receiver-queue')
const HotswapQueue = require('./hotswap-queue')
const RemoteBitfield = require('./remote-bitfield')
const { MerkleTree } = require('./merkle-tree')
const { LocalWants, RemoteWants, WANT_BATCH } = require('./wants')
const {
  REQUEST_CANCELLED,
  REQUEST_TIMEOUT,
  INVALID_CAPABILITY,
  SNAPSHOT_NOT_AVAILABLE,
  ASSERTION
} = require('hypercore-errors')
const m = require('./messages')
const caps = require('./caps')

const DEFAULT_MAX_INFLIGHT = [16, 512]
const SCALE_LATENCY = 50
const NOT_DOWNLOADING_SLACK = (20000 + Math.random() * 20000) | 0
const MAX_PEERS_UPGRADE = 3
const LAST_BLOCKS = 256
const MAX_RANGES = 64
const MIN_PEER_UPDATE_ALL = 40
const MAX_REMOTE_PAGES = 2048

const NOT_AVAILABLE = 1
const INVALID_REQUEST = 2
const MAX_INVALID_REQUESTS = 64
const MAX_BACKOFFS = MAX_INVALID_REQUESTS / 2

const PRIORITY = {
  NORMAL: 0,
  HIGH: 1,
  VERY_HIGH: 2,
  CANCELLED: 255 // reserved to mark cancellation
}

class Attachable {
  constructor(replicator) {
    this.replicator = replicator
    this.resolved = false
    this.processing = 0
    this.refs = []
    this.wants = null
  }

  addWant(w) {
    if (this.wants === null) this.wants = new Set()
    this.wants.add(w)
  }

  removeWant(w) {
    if (this.wants === null) return
    this.wants.delete(w)
  }

  attach(session) {
    const r = {
      context: this,
      session,
      sindex: 0,
      rindex: 0,
      snapshot: true,
      resolve: null,
      reject: null,
      promise: null,
      timeout: null
    }

    r.sindex = session.push(r) - 1
    r.rindex = this.refs.push(r) - 1
    r.promise = new Promise((resolve, reject) => {
      r.resolve = resolve
      r.reject = reject
    })

    return r
  }

  detach(r, err = null) {
    if (r.context !== this) return false

    this._detach(r)
    this._cancel(r, err)
    this.gc()

    return true
  }

  _detach(r) {
    const rh = this.refs.pop()
    const sh = r.session.pop()

    if (r.rindex < this.refs.length) this.refs[(rh.rindex = r.rindex)] = rh
    if (r.sindex < r.session.length) r.session[(sh.sindex = r.sindex)] = sh

    destroyRequestTimeout(r)
    r.context = null

    return r
  }

  gc() {
    if (this.refs.length > 0 || this.processing > 0) return
    this._unref()

    if (this.wants === null) return

    const wants = this.wants
    this.wants = null

    let update = null

    for (const w of wants) {
      if (w.any) {
        const removed = w.wants.removeAnyRange(w.start, w.length, this)
        if (!removed) continue
        if (update === null) update = new Set()
        update.add(w.wants.peer)
        // TODO: should also use a free list for simplicity
        w.wants.peer.wireUnwant.send(removed)
        continue
      }

      if (w.wants.removeBatch(w.start, this)) {
        if (update === null) update = new Set()
        update.add(w.wants.peer)
      }
    }

    if (update === null) return
    for (const peer of update) {
      this.replicator.updatePeer(peer)
    }
  }

  processed() {
    if (--this.processing === 0) this.gc()
  }

  _cancel(r, err) {
    r.reject(err || REQUEST_CANCELLED())
  }

  _unref() {
    // overwrite me
  }

  resolve(val) {
    this.resolved = true
    while (this.refs.length > 0) {
      this._detach(this.refs[this.refs.length - 1]).resolve(val)
    }
    this.gc()
  }

  reject(err) {
    this.resolved = true
    while (this.refs.length > 0) {
      this._detach(this.refs[this.refs.length - 1]).reject(err)
    }
    this.gc()
  }

  setTimeout(r, ms) {
    destroyRequestTimeout(r)
    r.timeout = setTimeout(onrequesttimeout, ms, r)
  }
}

class BlockRequest extends Attachable {
  constructor(replicator, tracker, index, priority, force) {
    super(replicator)

    this.index = index
    this.priority = priority
    this.inflight = []
    this.queued = false
    this.hotswap = null
    this.tracker = tracker
    this.force = force
  }

  _unref() {
    if (this.resolved) return
    this.queued = false

    for (const req of this.inflight) {
      req.peer._cancelRequest(req)
    }

    this.tracker.remove(this.index)
    removeHotswap(this)
  }
}

class RangeBatchRequest extends Attachable {
  constructor(replicator, batch) {
    super(replicator)

    this.batch = batch
    this.index = 0
  }
}

class RangeRequest extends Attachable {
  constructor(replicator, ranges, start, end, linear, blocks) {
    super(replicator)

    this.start = start
    this.end = end
    this.linear = linear
    this.blocks = blocks
    this.ranges = ranges
    this.batches = []

    ranges.push(this)

    if (this.end === -1) {
      this.replicator._alwaysLatestBlock++
    }

    // As passed by the user, immut
    this.userStart = start
    this.userEnd = end
  }

  addBatch(batch) {
    for (let i = 0; i < this.batches.length; i++) {
      const b = this.batches[i]
      if (b.batch === batch) return false
    }
    const b = new RangeBatchRequest(this.replicator, batch)
    b.index = this.batches.length
    this.batches.push(b)
    return true
  }

  removeBatch(batch) {
    const head = this.batches.pop()

    if (head !== batch) {
      head.index = batch.index
      this.batches[head.index] = head
    }

    batch.gc()
  }

  _unref() {
    const rangeIndex = this.ranges.indexOf(this)
    if (rangeIndex === -1) return

    const h = this.ranges.pop()
    if (h !== this) {
      this.ranges[rangeIndex] = h
    }

    if (!this.resolved && this.replicator._updatesRunning) {
      this.replicator._updatesQueued = true
    }

    if (this.end === -1) {
      this.replicator._alwaysLatestBlock--
    }

    while (this.batches.length) {
      this.batches.pop().gc()
    }
  }

  _cancel(r) {
    r.resolve(false)
  }
}

class UpgradeRequest extends Attachable {
  constructor(replicator, fork, length) {
    super(replicator)

    this.fork = fork
    this.length = length
    this.inflight = []
  }

  _unref() {
    if (this.resolved) return
    if (this.replicator.eagerUpgrade === true || this.inflight.length > 0) return
    this.replicator._upgrade = null
  }

  _cancel(r) {
    r.resolve(false)
  }
}

class SeekRequest extends Attachable {
  constructor(replicator, seeks, seeker) {
    super(replicator)

    this.seeker = seeker
    this.inflight = []
    this.seeks = seeks
  }

  _unref() {
    if (this.resolved) return
    if (this.inflight.length > 0) return
    const i = this.seeks.indexOf(this)
    if (i === -1) return
    const h = this.seeks.pop()
    if (i < this.seeks.length) this.seeks[i] = h
  }
}

class ForkRequest extends Attachable {
  constructor(replicator, fork) {
    super(replicator)
    this.fork = fork
    this.inflight = []
    this.batch = null
  }
}

class InflightTracker {
  constructor() {
    this._requests = []
    this._free = []
    this._active = 0
  }

  get idle() {
    return this._active === 0
  }

  *[Symbol.iterator]() {
    for (const req of this._requests) {
      if (req !== null) yield req
    }
  }

  add(req) {
    const id = this._free.length ? this._free.pop() : this._requests.push(null)
    req.id = id
    this._requests[id - 1] = req
    this._active++
    return req
  }

  get(id) {
    return id <= this._requests.length ? this._requests[id - 1] : null
  }

  remove(id, roundtrip) {
    if (id > this._requests.length) return
    if (this._requests[id - 1]) this._active--
    this._requests[id - 1] = null
    if (roundtrip === true) this._free.push(id)
  }

  reusable(id) {
    this._free.push(id)
  }
}

class BlockTracker {
  constructor(replicator) {
    this._replicator = replicator
    this._map = new Map()
  }

  [Symbol.iterator]() {
    return this._map.values()
  }

  isEmpty() {
    return this._map.size === 0
  }

  has(index) {
    return this._map.has(index)
  }

  get(index) {
    return this._map.get(index) || null
  }

  add(index, priority, force) {
    let b = this._map.get(index)

    if (b) {
      if (priority > b.priority) {
        b.priority = priority
        if (b.hotswap !== null) this._replicator.hotswaps.add(b)
      }
      return b
    }

    b = new BlockRequest(this._replicator, this, index, priority, force)
    this._map.set(index, b)

    return b
  }

  remove(index) {
    const b = this.get(index)
    this._map.delete(index)
    return b
  }
}

class RoundtripQueue {
  constructor() {
    this.queue = []
    this.tick = 0
  }

  clear() {
    const ids = new Array(this.queue.length)
    for (let i = 0; i < ids.length; i++) {
      ids[i] = this.queue[i][1]
    }

    this.queue = []

    return ids
  }

  add(id) {
    this.queue.push([++this.tick, id])
  }

  flush(tick) {
    let flushed = null

    for (let i = 0; i < this.queue.length; i++) {
      if (this.queue[i][0] > tick) break
      if (flushed === null) flushed = []
      flushed.push(this.queue[i][1])
    }

    if (flushed !== null) this.queue.splice(0, flushed.length)
    return flushed
  }
}

class ProofRequest {
  constructor(msg, proof, block, manifest) {
    this.msg = msg
    this.proof = proof
    this.block = block
    this.manifest = manifest
  }

  async fulfill() {
    if (this.proof === null) return null

    const [proof, block] = await Promise.all([this.proof.settle(), this.block])

    if (this.manifest) proof.manifest = this.manifest
    if (!block && proof.block) return null

    if (block) proof.block.value = block
    return proof
  }
}

class Peer {
  constructor(replicator, protomux, channel, inflightRange) {
    this.core = replicator.core
    this.replicator = replicator
    this.stream = protomux.stream
    this.protomux = protomux
    this.remotePublicKey = this.stream.remotePublicKey
    this.remoteSupportsSeeks = false
    this.inflightRange = inflightRange
    this.fullyDownloadedSignaled = 0

    this.paused = false
    this.removed = false

    this.channel = channel
    this.channel.userData = this

    this.wireSync = this.channel.messages[0]
    this.wireRequest = this.channel.messages[1]
    this.wireCancel = this.channel.messages[2]
    this.wireData = this.channel.messages[3]
    this.wireNoData = this.channel.messages[4]
    this.wireWant = this.channel.messages[5]
    this.wireUnwant = this.channel.messages[6]
    this.wireBitfield = this.channel.messages[7]
    this.wireRange = this.channel.messages[8]
    this.wireExtension = this.channel.messages[9]

    // Same stats as replicator, but for this specific peer
    this.stats = {
      wireSync: { tx: 0, rx: 0 },
      wireRequest: { tx: 0, rx: 0 },
      wireCancel: { tx: 0, rx: 0 },
      wireData: { tx: 0, rx: 0 },
      wireWant: { tx: 0, rx: 0 },
      wireUnwant: { tx: 0, rx: 0 },
      wireBitfield: { tx: 0, rx: 0 },
      wireRange: { tx: 0, rx: 0 },
      wireExtension: { tx: 0, rx: 0 },
      hotswaps: 0,
      invalidData: 0,
      invalidRequests: 0,
      backoffs: 0,
      notAvailableBackoffs: 0
    }

    this.receiverQueue = new ReceiverQueue()
    this.receiverBusy = false

    // most often not used, so made on demand
    this.roundtripQueue = null

    this.inflight = 0
    this.dataProcessing = 0

    this.canUpgrade = true

    this.needsSync = false
    this.syncsProcessing = 0
    this.lastUpgradableLength = 0
    this.lastUpgradableFork = 0

    this._remoteContiguousLength = 0

    // TODO: tweak pipelining so that data sent BEFORE remoteOpened is not cap verified!
    // we might wanna tweak that with some crypto, ie use the cap to encrypt it...
    // or just be aware of that, to only push non leaky data

    this.remoteOpened = false
    this.remoteBitfield = new RemoteBitfield()
    this.missingBlocks = new RemoteBitfield()

    this.pushedLength = 0

    this.remoteFork = 0
    this.remoteLength = 0
    this.remoteCanUpgrade = false
    this.remoteUploading = true
    this.remoteDownloading = true
    this.remoteSynced = false
    this.remoteHasManifest = false
    this.remoteAllowPush = false
    this.remoteRequests = new Map()

    this.segmentsWanted = new Set()
    this.broadcastedNonSparse = false

    this.wants = new LocalWants(this)
    this.remoteWants = new RemoteWants(this)

    this.lengthAcked = 0

    this.extensions = new Map()
    this.lastExtensionSent = ''
    this.lastExtensionRecv = ''

    replicator._ifAvailable++
    replicator._active++
  }

  get remoteContiguousLength() {
    return this.remoteBitfield.findFirst(false, this._remoteContiguousLength)
  }

  getMaxInflight() {
    const stream = this.stream.rawStream
    if (!stream.udx) return Math.min(this.inflightRange[1], this.inflightRange[0] * 3)

    const scale =
      stream.rtt <= SCALE_LATENCY
        ? 1
        : (stream.rtt / SCALE_LATENCY) * Math.min(1, 2 / this.replicator.peers.length)
    return Math.max(
      this.inflightRange[0],
      Math.round(Math.min(this.inflightRange[1], this.inflightRange[0] * scale))
    )
  }

  getMaxHotswapInflight() {
    const inf = this.getMaxInflight()
    return Math.max(16, inf / 2)
  }

  signalUpgrade() {
    if (this._shouldUpdateCanUpgrade() === true) this._updateCanUpgradeAndSync(false)
    else this.sendSync()
  }

  _markInflight(index) {
    this.missingBlocks.set(index, false)
  }

  broadcastRange(start, length, drop) {
    if (!this.isActive()) return

    if (drop) this._unclearLocalRange(start, length)
    else this._clearLocalRange(start, length)

    const fullyContig = this.core.header.hints.contiguousLength === this.core.state.length

    if (start + LAST_BLOCKS < this.core.state.length && !drop && !fullyContig) {
      if (!this.remoteWants.hasRange(start, length)) return
    }

    let force = false
    if (fullyContig && !drop) {
      start = 0
      length = this.core.state.length

      // Always send the broadcast when we switch from sparse to fully contiguous, so remote knows too
      if (this.fullyDownloadedSignaled < length) {
        this.fullyDownloadedSignaled = length
        force = true
      }
    }

    // TODO: consider also adding early-returns on the drop===true case
    if (!force && !drop) {
      // No need to broadcast if the remote already has this range

      if (this._remoteContiguousLength >= start + length) return

      if (length === 1) {
        if (this.remoteBitfield.get(start)) return
      } else {
        if (this.remoteBitfield.firstUnset(start) >= start + length) return
      }
    }

    this.wireRange.send({
      drop,
      start,
      length
    })
    incrementTx(this.stats.wireRange, this.replicator.stats.wireRange)
  }

  extension(name, message) {
    this.wireExtension.send({ name: name === this.lastExtensionSent ? '' : name, message })
    incrementTx(this.stats.wireExtension, this.replicator.stats.wireExtension)
    this.lastExtensionSent = name
  }

  onextension(message) {
    const name = message.name || this.lastExtensionRecv
    this.lastExtensionRecv = name
    const ext = this.extensions.get(name)
    if (ext) {
      ext._onmessage({ start: 0, end: message.message.byteLength, buffer: message.message }, this)
    }
  }

  sendSync() {
    // Skip syncs if in repair mode
    if (this.core._repairMode) return

    if (this.syncsProcessing !== 0) {
      this.needsSync = true
      return
    }

    if (this.core.state.fork !== this.remoteFork) {
      this.canUpgrade = false
    }

    this.needsSync = false

    this.wireSync.send({
      fork: this.core.state.fork,
      length: this.core.state.length,
      remoteLength: this.core.state.fork === this.remoteFork ? this.remoteLength : 0,
      canUpgrade: this.canUpgrade,
      uploading: true,
      downloading: this.replicator.isDownloading(),
      hasManifest: !!this.core.header.manifest && this.core.compat === false,
      allowPush: this.replicator.isAllowingPush()
    })
    incrementTx(this.stats.wireSync, this.replicator.stats.wireSync)
  }

  onopen({ seeks, capability }) {
    const expected = caps.replicate(
      this.stream.isInitiator === false,
      this.core.key,
      this.stream.handshakeHash
    )

    if (b4a.equals(capability, expected) !== true) {
      // TODO: change this to a rejection instead, less leakage
      throw INVALID_CAPABILITY('Remote sent an invalid replication capability')
    }

    if (this.remoteOpened === true) return
    this.remoteOpened = true
    this.remoteSupportsSeeks = seeks

    this.protomux.cork()

    this.sendSync()

    const contig = Math.min(this.core.state.length, this.core.header.hints.contiguousLength)
    if (contig > 0) {
      this.broadcastRange(0, contig, false)

      if (contig === this.core.state.length) {
        this.broadcastedNonSparse = true
      }
    }

    this.replicator._ifAvailable--
    this.replicator._addPeer(this)

    this.protomux.uncork()

    this.core.checkIfIdle()
  }

  onclose(isRemote) {
    // we might have signalled to the remote that we are done (ie not downloading) and the remote might agree on that
    // if that happens, the channel might be closed by the remote. if so just renegotiate it.
    // TODO: add a CLOSE_REASON to mux to we can make this cleaner...
    const reopen =
      isRemote === true &&
      this.remoteOpened === true &&
      this.remoteDownloading === false &&
      this.remoteUploading === true &&
      this.replicator.downloading === true

    if (this.remoteOpened === false) {
      this.replicator._ifAvailable--
      this.replicator.queueUpdateAll()
      return
    }

    this.remoteOpened = false
    this.removed = true
    this.remoteRequests.clear() // cancel all
    this.receiverQueue.clear()

    if (this.roundtripQueue !== null) {
      for (const id of this.roundtripQueue.clear()) this.replicator._inflight.reusable(id)
    }

    this.replicator._removePeer(this)

    if (reopen) {
      this.replicator._makePeer(this.protomux)
    }
  }

  closeIfIdle() {
    if (this.remoteDownloading === false && this.replicator.isDownloading() === false) {
      // idling, shut it down...
      this.channel.close()
      return true
    }

    return false
  }

  async onsync(msg) {
    const {
      fork,
      length,
      remoteLength,
      canUpgrade,
      uploading,
      downloading,
      hasManifest,
      allowPush
    } = msg

    const lengthChanged = length !== this.remoteLength
    const sameFork = fork === this.core.state.fork

    this.remoteSynced = true
    this.remoteFork = fork
    this.remoteLength = length
    this.remoteCanUpgrade = canUpgrade
    this.remoteUploading = uploading
    this.remoteDownloading = downloading
    this.remoteHasManifest = hasManifest
    this.remoteAllowPush = allowPush

    if (this.closeIfIdle()) return

    this.lengthAcked = sameFork ? remoteLength : 0
    this.syncsProcessing++

    this.replicator._updateFork(this)

    if (this.remoteLength > this.core.state.length && this.lengthAcked === this.core.state.length) {
      if (this.replicator._addUpgradeMaybe() !== null) this._update()
    }

    const upgrade =
      lengthChanged === false || sameFork === false
        ? this.canUpgrade && sameFork
        : await this._canUpgrade(length, fork)

    if (length === this.remoteLength && fork === this.core.state.fork) {
      this.canUpgrade = upgrade
      if (upgrade) {
        this.lastUpgradableFork = fork
        this.lastUpgradableLength = length
      }
    }

    if (--this.syncsProcessing !== 0) return // ie not latest

    if (
      this.needsSync === true ||
      (this.core.state.fork === this.remoteFork && this.core.state.length > this.remoteLength)
    ) {
      this.signalUpgrade()
    }

    this._update()
  }

  _shouldUpdateCanUpgrade() {
    return (
      this.core.state.fork === this.remoteFork &&
      this.core.state.length > this.remoteLength &&
      this.canUpgrade === false &&
      this.syncsProcessing === 0
    )
  }

  async _updateCanUpgradeAndSync(onlyIfChanged) {
    const { length, fork } = this.core.state

    const remoteLength = this.remoteLength
    const remoteFork = this.remoteFork
    const canUpgrade = await this._canUpgrade(this.remoteLength, this.remoteFork)

    if (length !== this.core.state.length || fork !== this.core.state.fork) {
      return
    }
    if (this.syncsProcessing > 0) {
      this.needsSync = true // the in-flight onsync sends when it finishes
      return
    }
    if (remoteLength !== this.remoteLength || remoteFork !== this.remoteFork) {
      // if we are still longer, the onsync that changed it already signalled
      if (fork === this.remoteFork && length > this.remoteLength) return
      this.signalUpgrade() // remote changed while we checked, re-evaluate
      return
    }

    if (canUpgrade !== this.canUpgrade) {
      this.canUpgrade = canUpgrade
      if (canUpgrade) {
        this.lastUpgradableLength = this.remoteLength
        this.lastUpgradableFork = this.remoteFork
      }
    } else if (onlyIfChanged === true) {
      return
    }

    this.sendSync()
  }

  // Safe to call in the background - never fails
  async _canUpgrade(remoteLength, remoteFork) {
    if (remoteFork !== this.core.state.fork) return false

    if (remoteLength === 0) return true
    if (remoteLength >= this.core.state.length) return false

    try {
      // Rely on caching to make sure this is cheap...
      const canUpgrade = await MerkleTree.upgradeable(this.core.state, remoteLength)

      if (remoteFork !== this.core.state.fork) return false

      return canUpgrade
    } catch {
      return false
    }
  }

  async _getProof(batch, msg, pushing) {
    let block = null

    if (msg.block) {
      const index = msg.block.index

      if (!pushing && (msg.fork !== this.core.state.fork || !this.core.bitfield.get(index))) {
        return new ProofRequest(msg, null, null, null)
      }

      block = batch.getBlock(index)
      block.catch(noop)
    }

    const manifest = msg.manifest && !this.core.compat ? this.core.header.manifest : null

    try {
      const proof = await MerkleTree.proof(this.core.state, batch, msg)
      return new ProofRequest(msg, proof, block, manifest)
    } catch (err) {
      batch.destroy()

      // Seek proofs read nodes here, before fulfill. A missing node is not an
      // invalid request: counting it can close the stream after enough of them.
      if (isMissingTreeNode(err)) return missingNodeRequest(msg)

      this.replicator._oninvalidrequest(err, msg, this)

      if (this.stats.invalidRequests >= MAX_INVALID_REQUESTS) throw err

      await backoff(this.stats.invalidRequests)
      return null
    }
  }

  async onrequest(msg) {
    const size = this.remoteRequests.size
    this.remoteRequests.set(msg.id, msg)

    // if size didnt change -> id overwrite -> old one is deleted, cancel current and re-add
    if (size === this.remoteRequests.size) {
      this._cancel(msg.id)
      this.remoteRequests.set(msg.id, msg)
    }

    if (!this.protomux.drained || this.receiverQueue.length) {
      this.receiverQueue.push(msg)
      return
    }

    if (this.replicator.destroyed) return

    await this._handleRequest(msg)
  }

  oncancel(msg) {
    this._cancel(msg.request)
  }

  _cancel(id) {
    this.remoteRequests.delete(id)
    this.receiverQueue.delete(id)
  }

  ondrain() {
    return this._handleRequests()
  }

  async _handleRequests() {
    if (this.receiverBusy || this.replicator.destroyed) return
    this.receiverBusy = true
    this.protomux.cork()

    while (
      this.remoteOpened &&
      this.protomux.drained &&
      this.receiverQueue.length > 0 &&
      !this.removed
    ) {
      const msg = this.receiverQueue.shift()
      await this._handleRequest(msg)
    }

    this.protomux.uncork()
    this.receiverBusy = false
  }

  async push(index) {
    if (this.destroyed) return
    if (!this.remoteAllowPush) return
    if (!this.remoteDownloading) return
    if (this.core.state.length <= index) return
    if (this.core.state.fork !== this.remoteFork) return
    if (this.remoteBitfield.get(index)) return

    const msg = {
      id: 0,
      fork: this.core.state.fork,
      block: null,
      hash: null,
      seek: null,
      upgrade: null,
      manifest: this.remoteLength === 0,
      priority: 0
    }

    await this.replicator._txLock.lock()
    try {
      if (this.replicator.destroyed) return

      const remoteLength = Math.max(this.remoteLength, this.pushedLength)

      msg.block = {
        index,
        nodes: MerkleTree.maxMissingNodes(2 * index, remoteLength)
      }

      if (index >= remoteLength) {
        msg.upgrade = {
          start: remoteLength,
          length: this.core.state.length - remoteLength
        }
      }

      let req = null
      const batch = this.core.storage.read(this.core.state.fork)
      try {
        req = await this._getProof(batch, msg, true)
      } catch (err) {
        this.replicator._oninvalidrequest(err, msg, this)
        return
      }

      if (req === null) return
      if (req.missingNode !== true) batch.tryFlush()

      await this._fulfillRequest(req, true)
    } finally {
      this.replicator._txLock.unlock()
    }
  }

  async _handleRequest(msg) {
    const locked = !!msg.upgrade && this.remoteAllowPush

    if (locked) {
      // ensure contig push proofs
      await this.replicator._txLock.lock()
      const end = msg.upgrade.start + msg.upgrade.length

      if (this.pushedLength < end) {
        msg.upgrade.start = this.pushedLength
        msg.upgrade.length = end - this.pushedLength
      }
    }

    try {
      const batch = this.core.storage.read(this.core.state.fork)

      // TODO: could still be answerable if (index, fork) is an ancestor of the current fork
      const req =
        msg.fork === this.core.state.fork
          ? await this._getProof(batch, msg, false)
          : new ProofRequest(msg, null, null, null)

      if (req === null) {
        this.wireNoData.send({ request: msg.id, reason: INVALID_REQUEST })
        return
      }

      if (req.missingNode !== true) batch.tryFlush()

      await this._fulfillRequest(req, false)
    } finally {
      if (locked) this.replicator._txLock.unlock()
    }
  }

  async _fulfillRequest(req, pushing) {
    if (this.core._repairMode) {
      // if cancelled do not reply
      if (this.remoteRequests.get(req.msg.id) !== req.msg) {
        return
      }

      // sync from now on, so safe to delete from the map
      this.remoteRequests.delete(req.msg.id)

      // If cutting off the fulfillment, ensure promise is caught.
      // While repairing merkle tree nodes can be `nil` so can throw.
      req.fulfill().catch(safetyCatch)
      return
    }

    let proof = null
    let missingNode = req.missingNode === true

    if (!missingNode) {
      try {
        proof = await req.fulfill()
      } catch (err) {
        // A missing local tree node must not tear down the whole stream.
        if (!isMissingTreeNode(err)) throw err
        missingNode = true
      }
    }

    if (!pushing) {
      // if cancelled do not reply
      if (this.remoteRequests.get(req.msg.id) !== req.msg) {
        return
      }

      // sync from now on, so safe to delete from the map
      this.remoteRequests.delete(req.msg.id)
    } else if (!this.remoteAllowPush) {
      // if pushing but remote disabled it, just drop it
      return
    }

    // A manifest-only data reply would finish the round trip without clearing
    // the block request. This failure has no block to apply.
    if (missingNode) {
      this.wireNoData.send({ request: req.msg.id, reason: NOT_AVAILABLE })
      return
    }

    if (!this.isActive() && proof !== null && proof.block !== null) {
      return
    }

    if (proof === null) {
      if (req.msg.manifest && this.core.header.manifest) {
        const manifest = this.core.header.manifest
        this.wireData.send({
          request: req.msg.id,
          fork: this.core.state.fork,
          block: null,
          hash: null,
          seek: null,
          upgrade: null,
          manifest
        })
        incrementTx(this.stats.wireData, this.replicator.stats.wireData)
        return
      }

      this.wireNoData.send({ request: req.msg.id, reason: NOT_AVAILABLE })
      return
    }

    if (proof.block !== null) {
      this.replicator._onupload(proof.block.index, proof.block.value.byteLength, this)
    }

    if (proof.upgrade && proof.coreLength > this.pushedLength) {
      this.pushedLength = proof.coreLength
    }

    this.wireData.send({
      request: req.msg.id,
      fork: req.msg.fork,
      block: proof.block,
      hash: proof.hash,
      seek: proof.seek,
      upgrade: proof.upgrade,
      manifest: proof.manifest
    })
    incrementTx(this.stats.wireData, this.replicator.stats.wireData)
  }

  _cancelRequest(req) {
    if (req.priority === PRIORITY.CANCELLED) return
    // mark as cancelled also and avoid re-entry
    req.priority = PRIORITY.CANCELLED

    this.inflight--
    this.replicator._requestDone(req.id, false)

    // clear inflight state
    if (isBlockRequest(req)) this.replicator._unmarkInflight(req.block.index)
    if (isUpgradeRequest(req)) this.replicator._clearInflightUpgrade(req)

    if (this.roundtripQueue === null) this.roundtripQueue = new RoundtripQueue()
    this.roundtripQueue.add(req.id)
    this.wireCancel.send({ request: req.id })
    incrementTx(this.stats.wireCancel, this.replicator.stats.wireCancel)
  }

  _checkIfConflict() {
    this.paused = true

    const length = Math.min(this.core.state.length, this.remoteLength)
    if (length === 0) return // pause and ignore

    this.wireRequest.send({
      id: 0, // TODO: use an more explicit id for this eventually...
      fork: this.remoteFork,
      block: null,
      hash: null,
      seek: null,
      upgrade: {
        start: 0,
        length
      }
    })

    incrementTx(this.stats.wireRequest, this.replicator.stats.wireRequest)
  }

  _unmarkInflightBlockRequest(req, data) {
    if (isBlockRequest(req)) this.replicator._unmarkInflight(req.block.index)
    else if (data.block && !req) this.replicator._unmarkInflight(data.block.index)
  }

  async ondata(data) {
    if (data.request !== 0 && !data.upgrade) return this._handleData(data)

    await this.replicator._rxLock.lock()
    try {
      await this._handleData(data)
    } finally {
      this.replicator._rxLock.unlock()
    }
  }

  async _handleData(data) {
    // always allow a fork conflict proof to be sent
    if (data.request === 0 && data.upgrade && data.upgrade.start === 0) {
      if (await this.core.checkConflict(data, this)) return
      this.paused = false
    }

    const req = data.request > 0 ? this.replicator._inflight.get(data.request) : null
    const reorg = data.fork > this.core.state.fork

    // no push atm, TODO: check if this satisfies another pending request
    // allow reorg pushes tho as those are not written to storage so we'll take all the help we can get
    if (req === null && reorg === false && !this.replicator.allowPush) {
      return
    }

    // Skip accepting data if in repair mode to avoid corruption
    if (this.core._repairMode) {
      this.replicator._onnodata(this, req, NOT_AVAILABLE)
      return
    }

    if (req === null && reorg === false && data.block) {
      // mark this as inflight to avoid parallel requests
      this.replicator._markInflight(data.block.index)
    }

    if (req !== null) {
      if (req.peer !== this) return
      this._onrequestroundtrip(req)
    }

    try {
      if (reorg === true) return await this.replicator._onreorgdata(this, req, data)
    } catch (err) {
      safetyCatch(err)
      this._unmarkInflightBlockRequest(req, data)

      this.paused = true
      this.replicator._oninvaliddata(err, req, data, this)
      return
    }

    this.dataProcessing++
    const processing = isBlockRequest(req) ? this.replicator._markProcessing(req.block.index) : null

    try {
      if (!this.replicator._matchingRequest(req, data) || !(await this.core.verify(data, this))) {
        this.replicator._onnodata(this, req, 0)
        return
      }
    } catch (err) {
      safetyCatch(err)
      this._unmarkInflightBlockRequest(req, data)

      if (err.code === 'WRITE_FAILED') {
        // For example, we don't want to keep pulling data when storage is full
        // TODO: notify the user somehow
        this.paused = true
        return
      }

      if (this.replicator.destroyed && !isCriticalError(err)) return

      if (err.code !== 'INVALID_OPERATION') {
        // might be a fork, verify
        this._checkIfConflict()
      }

      // if push mode, we MIGHT get an occasional bad message
      // no need to mega bail for that. TODO: rate limit instead as a general thing
      if (!this.replicator.allowPush) {
        this.paused = true
      }

      this.replicator._onnodata(this, req, 0)
      this.replicator._oninvaliddata(err, req, data, this)
      return
    } finally {
      if (processing !== null) processing.processed()
      this.dataProcessing--
    }

    this.replicator._ondata(this, req, data)

    if (this._shouldUpdateCanUpgrade() === true) {
      this._updateCanUpgradeAndSync(true)
    }
  }

  onnodata({ request, reason }) {
    const req = request > 0 ? this.replicator._inflight.get(request) : null

    if (req === null || req.peer !== this) {
      this.replicator.queueUpdateAll()
      return
    }

    this._onrequestroundtrip(req)
    this.replicator._onnodata(this, req, reason)
  }

  _onrequestroundtrip(req) {
    if (req.priority === PRIORITY.CANCELLED) return
    // to avoid re-entry we also just mark it as cancelled
    req.priority = PRIORITY.CANCELLED

    this.inflight--
    this.replicator._requestDone(req.id, true)
    if (this.roundtripQueue === null) return
    const flushed = this.roundtripQueue.flush(req.rt)
    if (flushed === null) return
    for (const id of flushed) this.replicator._inflight.reusable(id)
  }

  onwant(range) {
    if (!this.remoteWants.add(range)) return
    this.replicator._onwant(this, range.start, range.length, range.any)
  }

  onunwant(range) {
    this.remoteWants.remove(range)
  }

  _maxRemoteBitfieldLength() {
    const pages = Math.ceil(this.core.state.length / RemoteBitfield.BITS_PER_PAGE)
    return (pages + MAX_REMOTE_PAGES) * RemoteBitfield.BITS_PER_PAGE
  }

  _updateRemoteBitfieldLimit() {
    const maxLength = this._maxRemoteBitfieldLength()

    this.remoteBitfield.maxLength = maxLength
    this.missingBlocks.maxLength = maxLength
  }

  onbitfield({ start, bitfield }) {
    this._updateRemoteBitfieldLimit()
    if (start < this._remoteContiguousLength) this._remoteContiguousLength = start // bitfield is always the truth
    this.remoteBitfield.insert(start, bitfield)
    this.missingBlocks.insert(start, bitfield)
    this._remoteContiguousLength = this.remoteContiguousLength
    this._clearLocalRange(start, bitfield.byteLength * 8)
    this._update()
  }

  _clearLocalRange(start, length) {
    const bitfield = this.core.skipBitfield === null ? this.core.bitfield : this.core.skipBitfield

    if (length === 1) {
      this.missingBlocks.set(start, this._remoteHasBlock(start) && !bitfield.get(start))
      return
    }

    const contig = Math.min(this.core.state.length, this.core.header.hints.contiguousLength)

    if (start + length < contig) {
      this.missingBlocks.setRange(start, contig, false)
      return
    }

    const rem = start & 32767
    if (rem > 0) {
      start -= rem
      length += rem
    }

    const end = start + Math.min(length, this.core.state.length)
    while (start < end) {
      const local = bitfield.getBitfield(start)

      if (local && local.bitfield) {
        this.missingBlocks.clear(start, local.bitfield)
      }

      start += 32768
    }
  }

  _resetMissingBlock(index) {
    const bitfield = this.core.skipBitfield === null ? this.core.bitfield : this.core.skipBitfield
    this.missingBlocks.set(index, this._remoteHasBlock(index) && !bitfield.get(index))
  }

  _unclearLocalRange(start, length) {
    if (length === 1) {
      this._resetMissingBlock(start)
      return
    }

    const rem = start & (RemoteBitfield.BITS_PER_PAGE - 1)
    if (rem > 0) {
      start -= rem
      length += rem
    }

    const fixedStart = start

    const end = start + Math.min(length, this.remoteLength)
    while (start < end) {
      const remote = this.remoteBitfield.getBitfield(start)
      if (remote && remote.bitfield) {
        this.missingBlocks.insert(start, remote.bitfield)
      }

      start += RemoteBitfield.BITS_PER_PAGE
    }

    this._clearLocalRange(fixedStart, length)
  }

  async onrange({ drop, start, length }) {
    const has = drop === false

    this._updateRemoteBitfieldLimit()

    if (drop === true && start < this._remoteContiguousLength) {
      const end = start + length
      if (end < this._remoteContiguousLength) {
        this.remoteBitfield.setRange(end, this._remoteContiguousLength, true)
        this.missingBlocks.setRange(end, this._remoteContiguousLength, true)
        this._clearLocalRange(end, this._remoteContiguousLength - end)
      }
      this._remoteContiguousLength = start
    }

    if (start === 0 && drop === false) {
      if (length > this._remoteContiguousLength) {
        this._remoteContiguousLength = length
      }

      if (
        this.remoteFork === this.core.state.fork &&
        length > this.core.header.hints.remoteContiguousLength
      ) {
        this.core.updateRemoteContiguousLength(length)
      }
    } else if (length === 1) {
      const bitfield = this.core.skipBitfield === null ? this.core.bitfield : this.core.skipBitfield
      this.remoteBitfield.set(start, has)
      this.missingBlocks.set(start, has && !bitfield.get(start))
    } else {
      const rangeStart = this.remoteBitfield.findFirst(!has, start)
      const rangeEnd = length + start

      if (rangeStart !== -1 && rangeStart < rangeEnd) {
        this.remoteBitfield.setRange(rangeStart, rangeEnd, has)
        this.missingBlocks.setRange(rangeStart, rangeEnd, has)
        if (has) this._clearLocalRange(rangeStart, rangeEnd - rangeStart)

        if (
          has &&
          start <= this._remoteContiguousLength &&
          this._remoteContiguousLength < rangeEnd
        ) {
          this._remoteContiguousLength = rangeEnd
        }
      }
    }

    if (has && start <= this._remoteContiguousLength) {
      this._remoteContiguousLength = this.remoteContiguousLength
    }

    if (this.core.hintsChanged) await this.core.flushHints()
    if (drop === false) this._update()

    this.core.emitRemoteContiguousLength()
  }

  onreorghint() {
    // TODO
  }

  _update() {
    // TODO: if this is in a batch or similar it would be better to defer it
    // we could do that with nextTick/microtick mb? (combined with a property on the session to signal read buffer mb)
    this.replicator.updatePeer(this)
  }

  async _onconflict() {
    this.protomux.cork()
    if (this.remoteLength > 0 && this.core.state.fork === this.remoteFork) {
      await this.onrequest({
        id: 0,
        fork: this.core.state.fork,
        block: null,
        hash: null,
        seek: null,
        upgrade: {
          start: 0,
          length: Math.min(this.core.state.length, this.remoteLength)
        }
      })
    }
    this.channel.close()
    this.protomux.uncork()
  }

  _makeRequest(needsUpgrade, priority, minLength) {
    if (needsUpgrade === true && this.replicator._shouldUpgrade(this) === false) {
      return null
    }

    // ensure that the remote has signalled they have the length we request
    if (this.remoteLength < minLength) {
      return null
    }

    if (needsUpgrade === false && this.replicator._autoUpgrade(this) === true) {
      needsUpgrade = true
    }

    return {
      peer: this,
      rt: this.roundtripQueue === null ? 0 : this.roundtripQueue.tick,
      id: 0,
      fork: this.remoteFork,
      block: null,
      hash: null,
      seek: null,
      upgrade:
        needsUpgrade === false
          ? null
          : { start: this.core.state.length, length: this.remoteLength - this.core.state.length },
      // remote manifest check can be removed eventually...
      manifest: this.core.header.manifest === null && this.remoteHasManifest === true,
      priority,
      timestamp: Date.now(),
      elapsed: 0
    }
  }

  _requestManifest() {
    const req = this._makeRequest(false, 0, 0)
    if (req === null) return

    this._send(req)
  }

  _includeLastBlock() {
    if (this.replicator._alwaysLatestBlock === 0) return null

    const index = this.remoteLength - 1

    // only valid if its an OOB get
    if (index < this.core.state.length) return null

    // do the normal checks
    if (!this._remoteHasBlock(index)) return null
    if (!this._canRequest(index, false)) return null

    // atm we only ever do one upgrade request in parallel, if that changes
    // then we should add some check here for inflights to avoid over requesting
    const b = this.replicator._blocks.add(index, PRIORITY.NORMAL, false)
    return b
  }

  _requestUpgrade(u) {
    if (this.replicator.pushOnly) return false

    const req = this._makeRequest(true, 0, 0)
    if (req === null) return false

    const b = this._includeLastBlock()

    if (b) this._sendBlockRequest(req, b)
    else this._send(req)

    return true
  }

  _requestSeek(s) {
    // if replicator is updating the seeks, bail and wait for it to drain
    if (this.replicator._updatingSeeks) return false
    if (this.replicator.pushOnly) return false

    const { length, fork } = this.core.state

    if (fork !== this.remoteFork) return false

    if (s.seeker.start >= length) {
      const req = this._makeRequest(true, 0, 0)

      // We need an upgrade for the seek, if non can be provided, skip
      if (req === null) return false

      req.seek = this.remoteSupportsSeeks
        ? { bytes: s.seeker.bytes, padding: s.seeker.padding }
        : null

      s.inflight.push(req)
      this._send(req)

      return true
    }

    const len = s.seeker.end - s.seeker.start
    const off = s.seeker.start + Math.floor(Math.random() * len)

    for (let i = 0; i < len; i++) {
      let index = off + i
      if (index >= s.seeker.end) index -= len

      if (this._remoteHasBlock(index) === false) continue
      if (this.core.bitfield.get(index) === true) continue
      if (!this._canRequest(index, false)) continue

      // Check if this block is currently inflight - if so pick another
      const b = this.replicator._blocks.get(index)
      if (b !== null && b.inflight.length > 0) continue

      // Block is not inflight, but we only want the hash, check if that is inflight
      const h = this.replicator._hashes.add(index, PRIORITY.NORMAL, false)
      if (h.inflight.length > 0) continue

      const req = this._makeRequest(false, h.priority, index + 1)
      if (req === null) continue

      const nodes = flatTree.depth(s.seeker.start + s.seeker.end - 1)

      req.hash = { index: 2 * index, nodes }
      req.seek = this.remoteSupportsSeeks
        ? { bytes: s.seeker.bytes, padding: s.seeker.padding }
        : null

      s.inflight.push(req)
      h.inflight.push(req)
      this._send(req)

      return true
    }

    this._maybeWantAnyRange(s.seeker.start, len, s)
    return false
  }

  _canRequest(index, force) {
    if (!(index >= 0)) throw ASSERTION('bad index to _canRequest: ' + index)

    if (!force && this.replicator.pushOnly) {
      return false
    }

    if (this.remoteLength >= this.core.state.length) {
      return true
    }

    if (index < this.lastUpgradableLength && this.lastUpgradableFork === this.core.state.fork) {
      return true
    }

    if (this.canUpgrade && this.syncsProcessing === 0) {
      return true
    }

    return false
  }

  _remoteHasBlock(index) {
    return index < this._remoteContiguousLength || this.remoteBitfield.get(index) === true
  }

  _sendBlockRequest(req, b) {
    if (this.core._repairMode) return

    req.block = { index: b.index, nodes: 0 }
    this.replicator._markInflight(b.index)

    b.inflight.push(req)
    this.replicator.hotswaps.add(b)
    this._send(req)
  }

  _requestBlock(b) {
    const { length, fork } = this.core.state

    if (this._remoteHasBlock(b.index) === false || fork !== this.remoteFork) {
      if (!this.core.bitfield.get(b.index)) this._maybeWant(b.index, b)
      return false
    }

    if (!this._canRequest(b.index, b.force)) return false

    const req = this._makeRequest(b.index >= length, b.priority, b.index + 1)
    if (req === null) return false

    this._sendBlockRequest(req, b)

    return true
  }

  _maybeWant(index, handle) {
    if (index < this.remoteContiguousLength) return
    if (index >= this._maxRemoteBitfieldLength()) return

    const res = this.wants.add(index, handle)
    if (!res) return

    const batch = res.want && res.unwant
    if (batch) this.protomux.cork()

    if (res.unwant) {
      this.wireUnwant.send(res.unwant)
      incrementTx(this.stats.wireUnwant, this.replicator.stats.wireUnwant)
    }
    if (res.want) {
      this.wireWant.send(res.want)
      incrementTx(this.stats.wireWant, this.replicator.stats.wireWant)
    }

    if (batch) this.protomux.uncork()
  }

  _maybeWantAnyRange(start, length, handle) {
    if (handle.wants) {
      for (const w of handle.wants) {
        if ((w.start !== start || w.length !== length) && w.any) {
          const req = this.wants.removeAnyRange(w.start, w.length, handle)
          if (req) this.wireUnwant.send(req)
        }
      }
    }

    if (start + length <= this.remoteContiguousLength) return
    if (start >= this._maxRemoteBitfieldLength()) return

    const req = this.wants.addAnyRange(start, length, handle)
    if (req) this.wireWant.send(req)
  }

  _requestRangeBlock(index, length) {
    if (this.core.bitfield.get(index) === true || !this._canRequest(index, false)) return false

    const b = this.replicator._blocks.add(index, PRIORITY.NORMAL, false)
    if (b.inflight.length > 0) {
      this.missingBlocks.set(index, false) // in case we missed some states just set them ondemand, nbd
      return false
    }

    const req = this._makeRequest(index >= length, b.priority, index + 1)

    // If the request cannot be satisfied, dealloc the block request if no one is subscribed to it
    if (req === null) {
      b.gc()
      return false
    }

    this._sendBlockRequest(req, b)

    // Don't think this will ever happen, as the pending queue is drained before the range queue
    // but doesn't hurt to check this explicitly here also.
    if (b.queued) b.queued = false
    return true
  }

  _findNext(i) {
    if (i < this._remoteContiguousLength) {
      if (this.core.skipBitfield === null) this.replicator._openSkipBitfield()
      i = this.core.skipBitfield.findFirst(false, i)
      if (i < this._remoteContiguousLength && i > -1) return i
      i = this._remoteContiguousLength
    }

    return this.missingBlocks.findFirst(true, i)
  }

  _addRangeBatch(r, offset, end) {
    while (offset < end) {
      const next = this.core.bitfield.findFirst(false, offset)
      if (next === -1 || next >= end) return false

      const b = (next - (next & (WANT_BATCH - 1))) / WANT_BATCH

      if (r.addBatch(b)) return true

      offset = (b + 1) * WANT_BATCH
    }

    return false
  }

  _addLastRangeBatch(r, start, end) {
    const next = this.core.bitfield.findLast(false, end - 1)
    if (next === -1 || next < start) return false

    const b = (next - (next & (WANT_BATCH - 1))) / WANT_BATCH

    return r.addBatch(b)
  }

  _populateRangeBatches(r) {
    for (let i = r.batches.length - 1; i >= 0; i--) {
      const b = r.batches[i]
      const minStart = b.batch * WANT_BATCH
      const maxEnd = minStart + WANT_BATCH

      const start = Math.max(r.start, minStart)
      const end = Math.min(r.end === -1 ? maxEnd : r.end, maxEnd)

      if (start < end && this.core.bitfield.hasUnset(start, end - start)) continue

      r.removeBatch(b)
    }

    const end = r.end === -1 ? this.core.state.length : r.end
    if (end <= r.start) return

    // always keep the last batch in the range selected
    if (r.batches.length < 3) this._addLastRangeBatch(r, r.start, end)

    while (r.batches.length < 3) {
      const len = end - r.start
      const off = r.start + (r.linear ? 0 : Math.floor(Math.random() * len))

      if (!this._addRangeBatch(r, off, end) && !this._addRangeBatch(r, r.start, end)) break
    }
  }

  _requestRangeBatch(start, end, length) {
    let tries = this.inflight

    do {
      start = this._findNext(start)
      if (start === -1 || start >= end) break

      if (this._requestRangeBlock(start, length)) return true
      start++
    } while (tries-- > 0)

    return false
  }

  _getValidEnd(maxEnd) {
    // if we can upgrade the remote, or the remote is ahead, then all the remotes blocks are valid
    // otherwise truncate to the last length the remote has acked for us
    const maxLocalLength =
      this.canUpgrade || this.remoteLength >= this.core.state.length
        ? this.core.state.length
        : this.core.state.fork === this.lastUpgradableFork
          ? Math.min(this.lastUpgradableLength, this.core.state.length)
          : 0

    return Math.min(
      maxLocalLength,
      Math.min(maxEnd === -1 ? this.remoteLength : maxEnd, this.remoteLength)
    )
  }

  _requestRange(r) {
    if (this.syncsProcessing > 0) return false

    const { length, fork } = this.core.state

    if (r.blocks) {
      for (let i = r.start; i < r.end; i++) {
        const index = r.blocks[i]
        const has = index < this._remoteContiguousLength || this.missingBlocks.get(index) === true
        if (has === true && this._requestRangeBlock(index, length)) return true
        this._maybeWant(index, r)
      }

      return false
    }

    this._populateRangeBatches(r)

    const end = this._getValidEnd(r.end)

    if (end <= r.start || fork !== this.remoteFork) return false

    for (let i = 0; i < r.batches.length; i++) {
      const b = r.batches[i]

      const batchStart = Math.max(b.batch * WANT_BATCH, r.start)
      const batchEnd = Math.min((b.batch + 1) * WANT_BATCH, end)
      const len = batchEnd - batchStart
      const off = batchStart + (r.linear ? 0 : Math.floor(Math.random() * len))

      if (
        this._requestRangeBatch(off, end, length) ||
        this._requestRangeBatch(batchStart, off, length)
      ) {
        return true
      }

      this._maybeWant(batchStart, b)
    }

    // Here we should consider making an OOB request (ie if the remote says they have a newer block)
    // but the upgrade code already does that, so no big deal for now

    return false
  }

  _requestForkProof(f) {
    if (!this.remoteLength) return
    if (this.replicator.pushOnly) return

    const req = this._makeRequest(false, 0, 0)
    if (req === null) return

    req.upgrade = { start: 0, length: this.remoteLength }
    req.manifest = !this.core.header.manifest

    f.inflight.push(req)
    this._send(req)
  }

  _requestForkRange(f) {
    if (f.fork !== this.remoteFork || f.batch.want === null) return false
    if (this.replicator.pushOnly) return false

    const end = Math.min(f.batch.want.end, this.remoteLength)
    if (end < f.batch.want.start) return false

    const len = end - f.batch.want.start
    const off = f.batch.want.start + Math.floor(Math.random() * len)

    for (let i = 0; i < len; i++) {
      let index = off + i
      if (index >= end) index -= len

      if (this._remoteHasBlock(index) === false) continue

      const req = this._makeRequest(false, 0, 0)
      if (req === null) return false

      req.hash = { index: 2 * index, nodes: f.batch.want.nodes }

      f.inflight.push(req)
      this._send(req)

      return true
    }

    this._maybeWantAnyRange(f.batch.want.start, len, f)
    return false
  }

  isActive() {
    if (this.paused || this.removed || this.core.header.frozen) return false
    return true
  }

  async _send(req) {
    const fork = this.core.state.fork

    this.inflight++
    this.replicator._inflight.add(req)

    if (req.upgrade !== null && req.fork === fork) {
      const u = this.replicator._addUpgrade()
      u.inflight.push(req)
    }

    try {
      if (req.block !== null && req.fork === fork) {
        req.block.nodes = await MerkleTree.missingNodes(
          this.core.state,
          2 * req.block.index,
          this.core.state.length
        )
        if (req.priority === PRIORITY.CANCELLED) return
      }
      if (req.hash !== null && req.fork === fork && req.hash.nodes === 0) {
        req.hash.nodes = await MerkleTree.missingNodes(
          this.core.state,
          req.hash.index,
          this.core.state.length
        )
        if (req.priority === PRIORITY.CANCELLED) return

        // nodes === 0, we already have it, bail
        if (req.hash.nodes === 0 && (req.hash.index & 1) === 0) {
          this.inflight--
          this.replicator._resolveHashLocally(this, req)
          return
        }
      }
    } catch (err) {
      if (!this.removed) this.stream.destroy(err)

      return
    }

    this.wireRequest.send(req)
    incrementTx(this.stats.wireRequest, this.replicator.stats.wireRequest)
  }
}

module.exports = class Replicator {
  static Peer = Peer // hack to be able to access Peer from outside this module

  constructor(
    core,
    {
      notDownloadingLinger = NOT_DOWNLOADING_SLACK,
      eagerUpgrade = true,
      allowFork = true,
      allowPush = false,
      alwaysLatestBlock = false,
      inflightRange = null
    } = {}
  ) {
    this.core = core
    this.eagerUpgrade = eagerUpgrade
    this.allowFork = allowFork
    this.allowPush = allowPush
    this.ondownloading = null // optional external hook for monitoring downloading status
    this.peers = []
    this.findingPeers = 0 // updatable from the outside
    this.destroyed = false
    this.downloading = false
    this.pushOnly = false
    this.activeSessions = 0

    this.hotswaps = new HotswapQueue()
    this.inflightRange = inflightRange || DEFAULT_MAX_INFLIGHT

    // Note: nodata and unwant not currently tracked
    // tx = transmitted, rx = received
    this.stats = {
      wireSync: { tx: 0, rx: 0 },
      wireRequest: { tx: 0, rx: 0 },
      wireCancel: { tx: 0, rx: 0 },
      wireData: { tx: 0, rx: 0 },
      wireWant: { tx: 0, rx: 0 },
      wireUnwant: { tx: 0, rx: 0 },
      wireBitfield: { tx: 0, rx: 0 },
      wireRange: { tx: 0, rx: 0 },
      wireExtension: { tx: 0, rx: 0 },
      hotswaps: 0,
      invalidData: 0,
      invalidRequests: 0,
      backoffs: 0,
      notAvailableBackoffs: 0
    }

    this._attached = new Set()
    this._inflight = new InflightTracker()
    this._blocks = new BlockTracker(this)
    this._hashes = new BlockTracker(this)

    this._alwaysLatestBlockEnabled = !!alwaysLatestBlock
    this._alwaysLatestBlock = this._alwaysLatestBlockEnabled ? 1 : 0
    this._queued = []

    this._seeks = []
    this._upgrade = null
    this._reorgs = []
    this._ranges = []

    this._rxLock = new Mutex()
    this._txLock = new Mutex()

    this._hadPeers = false
    this._active = 0
    this._ifAvailable = 0
    this._updatingSeeks = false
    this._updatesRunning = false
    this._updatesQueued = false
    this._applyingReorg = null
    this._manifestPeer = null
    this._notDownloadingLinger = notDownloadingLinger
    this._notDownloadingTimer = null

    this._updateAllBump = null
    this._updateAllBound = this.updateAll.bind(this)
    this._eagerQueued = false
    this._updateEagerBound = this._updateEager.bind(this)

    const self = this
    this._onstreamclose = onstreamclose

    function onstreamclose() {
      self.detachFrom(this.userData)
    }
  }

  setInflightRange(min, max) {
    const def = this.inflightRange
    this.inflightRange = [min, max]
    for (const peer of this.peers) {
      if (peer.inflightRange !== def) continue
      peer.inflightRange = this.inflightRange
    }
  }

  updateActivity(inc, session) {
    this.activeSessions += inc
    this.setDownloading(this.activeSessions !== 0, session)
  }

  isDownloading() {
    return this.downloading || !this._inflight.idle
  }

  async push(index) {
    const all = []
    for (const peer of this.peers) {
      all.push(peer.push(index))
    }
    await Promise.all(all)
  }

  setAllowPush(allowPush) {
    if (allowPush === this.allowPush) return
    this.allowPush = allowPush
    for (const peer of this.peers) peer.sendSync()
  }

  isAllowingPush() {
    if (!this.allowPush) return false
    if (this._notDownloadingTimer) return false
    return this.downloading
  }

  setPushOnly(pushOnly) {
    if (pushOnly === this.pushOnly) return
    this.pushOnly = pushOnly
  }

  setDownloading(downloading) {
    const allowPush = this.isAllowingPush()
    const linger = this._notDownloadingLinger

    if (this._notDownloadingTimer) {
      clearTimeout(this._notDownloadingTimer)
      this._notDownloadingTimer = null
    }

    if (this.destroyed) return

    if (downloading || linger === 0) {
      if (!this._setDownloadingNow(downloading)) this.signalAllowPush(allowPush)
      return
    }

    this._notDownloadingTimer = setTimeout(setNotDownloadingLater, linger, this)
    if (this._notDownloadingTimer.unref) this._notDownloadingTimer.unref()
    this.signalAllowPush(allowPush)
  }

  signalAllowPush(allowPush) {
    if (allowPush === this.isAllowingPush()) return
    for (const peer of this.peers) peer.signalUpgrade()
  }

  _setDownloadingNow(downloading) {
    this._notDownloadingTimer = null

    if (this.downloading === downloading) return false
    this.downloading = downloading

    if (!downloading && this.isDownloading()) return false

    for (const peer of this.peers) peer.signalUpgrade()

    if (downloading) {
      // restart channel if needed...
      for (const protomux of this._attached) {
        if (!protomux.stream.handshakeHash) continue
        if (protomux.opened({ protocol: 'hypercore/alpha', id: this.core.discoveryKey })) continue
        this._makePeer(protomux, true)
      }
    } else {
      for (const peer of this.peers) peer.closeIfIdle()
    }

    if (this.ondownloading !== null && downloading) this.ondownloading()
    return true
  }

  cork() {
    for (const peer of this.peers) peer.protomux.cork()
  }

  uncork() {
    for (const peer of this.peers) peer.protomux.uncork()
  }

  // Called externally when a range of new blocks has been processed/removed
  onhave(start, length, drop = false) {
    for (const peer of this.peers) peer.broadcastRange(start, length, drop)
  }

  // Called externally when a truncation upgrade has been processed
  ontruncate(newLength, truncated) {
    const notify = []

    for (const blk of this._blocks) {
      if (blk.index < newLength) continue
      notify.push(blk)
    }

    for (const blk of notify) {
      // detach swaps the last ref into the removed slot, so walk backwards
      for (let i = blk.refs.length - 1; i >= 0; i--) {
        const r = blk.refs[i]
        if (r.snapshot === false) continue
        blk.detach(r, SNAPSHOT_NOT_AVAILABLE())
      }
    }

    for (const peer of this.peers) {
      peer.fullyDownloadedSignaled = Math.min(newLength, peer.fullyDownloadedSignaled)
      peer._unclearLocalRange(newLength, truncated)
    }
  }

  // Called externally when a upgrade has been processed
  onupgrade() {
    for (const peer of this.peers) peer.signalUpgrade()
    if (this._blocks.isEmpty() === false) this._resolveBlocksLocally()
    if (this._upgrade !== null) this._resolveUpgradeRequest(null)
    if (!this._blocks.isEmpty() || this._ranges.length !== 0 || this._seeks.length !== 0) {
      this._updateNonPrimary(true)
    }
  }

  // Called externally when a conflict has been detected and verified
  async onconflict() {
    const all = []
    for (const peer of this.peers) {
      all.push(peer._onconflict())
    }
    await Promise.allSettled(all)
  }

  async applyPendingReorg() {
    if (this.destroyed) return false

    if (this._applyingReorg !== null) {
      await this._applyingReorg
      return true
    }

    for (let i = this._reorgs.length - 1; i >= 0; i--) {
      const f = this._reorgs[i]
      if (f.batch !== null && f.batch.finished) {
        await this._applyReorg(f)
        return true
      }
    }

    return false
  }

  addUpgrade(session) {
    if (this._upgrade !== null) {
      const ref = this._upgrade.attach(session)
      this._checkUpgradeIfAvailable()
      return ref
    }

    const ref = this._addUpgrade().attach(session)

    this.queueUpdateAll()

    return ref
  }

  addBlock(session, index, force) {
    const b = this._blocks.add(index, PRIORITY.HIGH, force)
    const ref = b.attach(session)

    this._queueBlock(b)
    this.queueUpdateAll()

    return ref
  }

  addSeek(session, seeker) {
    const s = new SeekRequest(this, this._seeks, seeker)
    const ref = s.attach(session)

    this._seeks.push(s)
    this.queueUpdateAll()

    return ref
  }

  addRange(
    session,
    { start = 0, end = -1, length = toLength(start, end), blocks = null, linear = false } = {}
  ) {
    if (blocks !== null) {
      // if using blocks, start, end just acts as frames around the blocks array
      start = 0
      end = length = blocks.length
    }

    const r = new RangeRequest(
      this,
      this._ranges,
      start,
      length === -1 ? -1 : start + length,
      linear,
      blocks
    )

    const ref = r.attach(session)

    // Trigger this to see if this is already resolved...
    // Also auto compresses the range based on local bitfield
    clampRange(this.core, r)

    if (r.end !== -1 && r.start >= r.end) {
      this._resolveRangeRequest(r)
      return ref
    }

    this.queueUpdateAll()

    return ref
  }

  cancel(ref) {
    ref.context.detach(ref, null)
  }

  static clearRequests(session, err) {
    if (session.length === 0) return
    if (session.length === 1 && session[0] === null) return

    const updated = new Set()

    while (session.length > 0) {
      const ref = session[session.length - 1]
      updated.add(ref.context.replicator)
      ref.context.detach(ref, err)
    }

    for (const replicator of updated) {
      replicator.queueUpdateAll()
    }
  }

  clearRequests(session, err = null) {
    let cleared = false
    while (session.length > 0) {
      const ref = session[session.length - 1]
      ref.context.detach(ref, err)
      cleared = true
    }

    if (cleared) this.queueUpdateAll()
  }

  _matchingRequest(req, data) {
    if (this.allowPush) {
      return true
    }
    if (data.block !== null && (req.block === null || req.block.index !== data.block.index)) {
      return false
    }
    if (data.hash !== null && (req.hash === null || req.hash.index !== data.hash.index)) {
      return false
    }
    if (data.seek !== null && (req.seek === null || req.seek.bytes !== data.seek.bytes)) {
      return false
    }
    if (data.upgrade !== null && req.upgrade === null) {
      return false
    }
    return req.fork === data.fork
  }

  _addUpgradeMaybe() {
    return this.eagerUpgrade === true ? this._addUpgrade() : this._upgrade
  }

  // TODO: this function is OVER called atm, at each updatePeer/updateAll
  // instead its more efficient to only call it when the conditions in here change - ie on sync/add/remove peer
  // Do this when we have more tests.
  _checkUpgradeIfAvailable() {
    if (this._ifAvailable > 0 && this.peers.length < MAX_PEERS_UPGRADE) return
    if (this._upgrade === null || this._upgrade.refs.length === 0) return
    if (this._hadPeers === false && this.findingPeers > 0) return

    const maxPeers = Math.min(this.peers.length, MAX_PEERS_UPGRADE)

    // check if a peer can upgrade us

    for (let i = 0; i < maxPeers; i++) {
      const peer = this.peers[i]

      if (peer.remoteSynced === false) return

      if (this.core.state.length === 0 && peer.remoteLength > 0) return

      if (peer.remoteLength <= this._upgrade.length || peer.remoteFork !== this._upgrade.fork) {
        continue
      }

      if (peer.syncsProcessing > 0) return

      if (peer.lengthAcked !== this.core.state.length && peer.remoteFork === this.core.state.fork) {
        return
      }

      if (peer.remoteCanUpgrade === true) return
    }

    // check if reorgs in progress...

    if (this._applyingReorg !== null) return

    // TODO: we prob should NOT wait for inflight reorgs here, seems better to just resolve the upgrade
    // and then apply the reorg on the next call in case it's slow - needs some testing in practice

    for (let i = 0; i < this._reorgs.length; i++) {
      const r = this._reorgs[i]
      if (r.inflight.length > 0) return
    }

    // if something is inflight, wait for that first
    if (this._upgrade.inflight.length > 0) return

    // nothing to do, indicate no update avail

    const u = this._upgrade
    this._upgrade = null
    u.resolve(false)
  }

  _addUpgrade() {
    if (this._upgrade !== null) return this._upgrade

    // TODO: needs a reorg: true/false flag to indicate if the user requested a reorg
    this._upgrade = new UpgradeRequest(this, this.core.state.fork, this.core.state.length)

    return this._upgrade
  }

  _addReorg(fork, peer) {
    if (this.allowFork === false) return null

    // TODO: eager gc old reorgs from the same peer
    // not super important because they'll get gc'ed when the request finishes
    // but just spam the remote can do ...

    for (const f of this._reorgs) {
      if (f.fork > fork && f.batch !== null) return null
      if (f.fork === fork) return f
    }

    const f = new ForkRequest(this, fork)

    this._reorgs.push(f)

    // maintain sorted by fork
    let i = this._reorgs.length - 1
    while (i > 0 && this._reorgs[i - 1].fork > fork) {
      this._reorgs[i] = this._reorgs[i - 1]
      this._reorgs[--i] = f
    }

    return f
  }

  _shouldUpgrade(peer) {
    if (this._upgrade !== null && this._upgrade.inflight.length > 0) return false
    return (
      peer.remoteCanUpgrade === true &&
      peer.remoteLength > this.core.state.length &&
      peer.lengthAcked === this.core.state.length
    )
  }

  _autoUpgrade(peer) {
    return (
      this._upgrade !== null &&
      peer.remoteFork === this.core.state.fork &&
      this._shouldUpgrade(peer)
    )
  }

  _addPeer(peer) {
    this._hadPeers = true
    this.peers.push(peer)
    this.updatePeer(peer)
    this._onpeerupdate(true, peer)
  }

  _requestDone(id, roundtrip) {
    this._inflight.remove(id, roundtrip)
    if (this.isDownloading() === true) return
    for (const peer of this.peers) peer.signalUpgrade()
  }

  _removePeer(peer) {
    this.peers.splice(this.peers.indexOf(peer), 1)
    peer.wants.destroy()

    if (this._manifestPeer === peer) this._manifestPeer = null
    if (this._reorgs.length > 0) this._gcReorgs()

    let inflight = false
    for (const req of this._inflight) {
      if (req.peer !== peer) continue
      inflight = true
      this._inflight.remove(req.id, true)
      this._clearRequest(peer, req)
    }

    this._onpeerupdate(false, peer)
    if (inflight) {
      this.queueUpdateAll()
    } else {
      this._checkUpgradeIfAvailable()
    }
  }

  _queueBlock(b) {
    if (b.inflight.length > 0 || b.queued === true) return
    b.queued = true
    this._queued.push(b)
  }

  _resolveHashLocally(peer, req) {
    this._requestDone(req.id, false)
    this._resolveBlockRequest(this._hashes, req.hash.index / 2, null, req)
    this.updatePeer(peer)
  }

  // Runs in the background - not allowed to throw
  async _resolveBlocksLocally() {
    if (this.destroyed) return

    // TODO: check if fork compat etc. Requires that we pass down truncation info

    const clear = []
    const blocks = []

    const reader = this.core.storage.read()
    for (const b of this._blocks) {
      if (this.core.bitfield.get(b.index) === false) continue
      blocks.push(this._resolveLocalBlock(b, reader, clear))
    }
    reader.tryFlush()

    await Promise.all(blocks)

    if (!clear.length) return

    // Currently the block tracker does not support deletes during iteration, so we make
    // sure to clear them afterwards.
    for (const b of clear) {
      this._blocks.remove(b.index)
      removeHotswap(b)
    }
  }

  async _resolveLocalBlock(b, reader, resolved) {
    try {
      b.resolve(await reader.getBlock(b.index))
    } catch (err) {
      b.reject(err)
      return
    }

    resolved.push(b)
  }

  _resolveBlockRequest(tracker, index, value, req) {
    const b = tracker.remove(index)
    if (b === null) return false

    removeInflight(b.inflight, req)
    removeHotswap(b)
    b.queued = false

    b.resolve(value)

    if (b.inflight.length > 0) {
      // if anything is still inflight, cancel it
      for (let i = b.inflight.length - 1; i >= 0; i--) {
        const req = b.inflight[i]
        req.peer._cancelRequest(req)
      }
    }

    return true
  }

  _resolveUpgradeRequest(req) {
    if (req !== null) removeInflight(this._upgrade.inflight, req)

    if (
      this.core.state.length === this._upgrade.length &&
      this.core.state.fork === this._upgrade.fork
    ) {
      return false
    }

    const u = this._upgrade
    this._upgrade = null
    u.resolve(true)

    return true
  }

  _resolveRangeRequest(req) {
    req.resolve(true)
    req.gc()
  }

  _clearInflightBlock(tracker, req) {
    const isBlock = tracker === this._blocks
    const index = isBlock === true ? req.block.index : req.hash.index / 2
    const b = tracker.get(index)

    if (b === null || removeInflight(b.inflight, req) === false) return

    if (removeHotswap(b) === true && b.inflight.length > 0) {
      this.hotswaps.add(b)
    }

    if (b.refs.length > 0 && isBlock === true) {
      this._queueBlock(b)
      return
    }

    b.gc()
  }

  _clearInflightUpgrade(req) {
    if (this._upgrade === null || removeInflight(this._upgrade.inflight, req) === false) return
    this._upgrade.gc()
  }

  _clearInflightSeeks(req) {
    for (const s of this._seeks) {
      if (removeInflight(s.inflight, req) === false) continue
      s.gc()
    }
  }

  _clearInflightReorgs(req) {
    for (const r of this._reorgs) {
      removeInflight(r.inflight, req)
    }
  }

  _getReorg(fork) {
    for (const f of this._reorgs) {
      if (f.fork === fork) return f
    }
    return null
  }

  _gcReorgs() {
    for (let i = this._reorgs.length - 1; i >= 0; i--) {
      const f = this._reorgs[i]
      if (f.batch !== null || this._hasRemoteFork(f.fork)) continue
      this._reorgs.splice(i, 1)
    }
  }

  _hasRemoteFork(fork) {
    for (const peer of this.peers) {
      if (peer.remoteFork === fork) return true
    }
    return false
  }

  _clearOldReorgs(fork) {
    for (let i = 0; i < this._reorgs.length; i++) {
      const f = this._reorgs[i]
      if (f.fork >= fork) continue
      if (i === this._reorgs.length - 1) this._reorgs.pop()
      else this._reorgs[i] = this._reorgs.pop()
      i--
    }
  }

  _updateRanges(index, limit) {
    index = Math.min(index, this._ranges.length - 1)

    let checked = 0
    let resolved = 0
    let updateAll = false
    let remaining = Math.min(limit, this._ranges.length)

    while (remaining-- > 0 && this._ranges.length > 0) {
      if (index >= this._ranges.length) index = 0

      const r = this._ranges[index]

      clampRange(this.core, r)
      checked++

      if (r.end !== -1 && r.start >= r.end) {
        this._resolveRangeRequest(r)
        resolved++
        // Crossing into the capped window exposes another range to peer scheduling.
        if (this._ranges.length === MAX_RANGES) updateAll = true
      } else {
        index++
      }
    }

    index = this._ranges.length === 0 ? 0 : index % this._ranges.length

    return { checked, resolved, index, updateAll }
  }

  // "slow" updates here - async but not allowed to ever throw
  async _updateNonPrimary(updateAll) {
    this._updatesQueued = true
    if (this._updatesRunning) {
      if (this._inflight.idle || updateAll) this.queueUpdateAll()
      return
    }

    this._updatesRunning = true

    while (this._updatesQueued) {
      this._updatesQueued = false

      let checkedSinceResolve = 0
      let rangeIndex = 0
      const drain = this._inflight.idle || updateAll
      const checkedSeeks = new Set()

      while (true) {
        const limit = Math.min(MAX_RANGES, this._ranges.length - checkedSinceResolve)
        const {
          checked,
          resolved,
          index,
          updateAll: resultUpdateAll
        } = this._updateRanges(rangeIndex, limit)
        rangeIndex = index

        if (resultUpdateAll) updateAll = true

        if (resolved > 0) checkedSinceResolve = 0
        else checkedSinceResolve += checked

        const continueRanges = checked > 0 && checkedSinceResolve < this._ranges.length && drain

        this._updatingSeeks = true

        let checkedSeek = false
        for (const s of this._seeks.slice()) {
          if (checkedSeeks.has(s) || !this._seeks.includes(s)) continue
          checkedSeeks.add(s)
          checkedSeek = true

          let err = null
          let res = null

          try {
            res = await s.seeker.update()
          } catch (error) {
            err = error
          }

          const seekIndex = this._seeks.indexOf(s)
          if (seekIndex === -1 || (!res && !err)) continue

          const h = this._seeks.pop()
          if (h !== s) this._seeks[seekIndex] = h

          if (err) s.reject(err)
          else s.resolve(res)
        }

        this._updatingSeeks = false

        if (
          (!continueRanges || (checkedSeek && this._seeks.length > 0)) &&
          (this._inflight.idle || updateAll)
        ) {
          this.queueUpdateAll()
        }
        if (!continueRanges) break

        await yieldToLoop()
        if (this.destroyed) break
      }

      if (this.destroyed) break
    }

    this._updatesRunning = false
  }

  _clearRequest(peer, req) {
    if (req.block !== null) {
      this._clearInflightBlock(this._blocks, req)
      this._unmarkInflight(req.block.index)
    }

    if (req.hash !== null) {
      this._clearInflightBlock(this._hashes, req)
    }

    if (req.upgrade !== null && this._upgrade !== null) {
      this._clearInflightUpgrade(req)
    }

    if (this._seeks.length > 0) {
      this._clearInflightSeeks(req)
    }

    if (this._reorgs.length > 0) {
      this._clearInflightReorgs(req)
    }
  }

  _onnodata(peer, req, reason) {
    if (reason === NOT_AVAILABLE) {
      peer.stats.notAvailableBackoffs++
      this.stats.notAvailableBackoffs++

      if (peer.stats.notAvailableBackoffs >= MAX_BACKOFFS) {
        peer.paused = true
      }
    }

    if (reason === INVALID_REQUEST) {
      peer.stats.backoffs++
      this.stats.backoffs++

      if (peer.stats.backoffs >= MAX_BACKOFFS) {
        peer.paused = true
      }
    }

    if (req) {
      this._clearRequest(peer, req)
    }

    this.queueUpdateAll()
  }

  _openSkipBitfield() {
    // technically the skip bitfield gets bits cleared if .clear() is called
    // also which might be in inflight also, but that just results in that section being overcalled shortly
    // worst case, so ok for now

    const bitfield = this.core.openSkipBitfield()

    for (const req of this._inflight) {
      if (req.block) bitfield.set(req.block.index, true) // skip
    }
  }

  _markProcessing(index) {
    const b = this._blocks.get(index) || this._hashes.get(index)
    if (!b) return null
    b.processing++
    return b
  }

  _markInflight(index) {
    if (this.core.skipBitfield !== null) this.core.skipBitfield.set(index, true)
    for (const peer of this.peers) peer._markInflight(index)
  }

  _unmarkInflight(index) {
    if (this.core.skipBitfield !== null) {
      this.core.skipBitfield.set(index, this.core.bitfield.get(index))
    }
    for (const peer of this.peers) peer._resetMissingBlock(index)
  }

  _ondata(peer, req, data) {
    if (req) {
      req.elapsed = Date.now() - req.timestamp
    }

    if (data.block !== null) {
      this._resolveBlockRequest(this._blocks, data.block.index, data.block.value, req)
      this._ondownload(data.block.index, data.block.value.byteLength, peer, req)
    }

    if (data.hash !== null && (data.hash.index & 1) === 0) {
      this._resolveBlockRequest(this._hashes, data.hash.index / 2, null, req)
    }

    if (this._upgrade !== null) {
      this._resolveUpgradeRequest(req)
    }

    if (this._seeks.length > 0) {
      this._clearInflightSeeks(req)
    }

    if (this._reorgs.length > 0) {
      this._clearInflightReorgs(req)
    }

    if (this._manifestPeer === peer && this.core.header.manifest !== null) {
      this._manifestPeer = null
    }

    if (this._seeks.length > 0 || this._ranges.length > 0) {
      this._updateNonPrimary(this._seeks.length > 0)
    }

    this.updatePeer(peer)
  }

  _onwant(peer, start, length, any) {
    if (!peer.isActive()) return

    const contig = Math.min(this.core.state.length, this.core.header.hints.contiguousLength)

    if (start + length < contig || this.core.state.length === contig || (any && start < contig)) {
      peer.wireRange.send({
        drop: false,
        start: 0,
        length: contig
      })
      incrementTx(peer.stats.wireRange, this.stats.wireRange)
      return
    }

    length = Math.min(length, this.core.state.length - start)

    if (any) {
      const bit = this.core.bitfield.firstSet(start)
      if (bit > -1 && bit < start + length) {
        peer.wireRange.send({
          drop: false,
          start: bit,
          length: 1
        })
      }
      return
    }

    for (const msg of this.core.bitfield.want(start, length)) {
      peer.wireBitfield.send(msg)
      incrementTx(peer.stats.wireBitfield, this.stats.wireBitfield)
    }
  }

  async _onreorgdata(peer, req, data) {
    const newBatch = data.upgrade && (await this.core.verifyReorg(data))
    const f = newBatch ? this._addReorg(data.fork, peer) : this._getReorg(data.fork)

    if (f === null) {
      this.queueUpdateAll()
      return
    }

    removeInflight(f.inflight, req)

    if (f.batch) {
      await f.batch.update(data)
    } else if (data.upgrade) {
      f.batch = newBatch

      // Remove "older" reorgs in progress as we just verified this one.
      this._clearOldReorgs(f.fork)
    }

    if (f.batch && f.batch.finished) {
      if (this._addUpgradeMaybe() !== null) {
        await this._applyReorg(f)
      }
    }

    this.queueUpdateAll()
  }

  // Never throws, allowed to run in the background
  async _applyReorg(f) {
    // TODO: more optimal here to check if potentially a better reorg
    // is available, ie higher fork, and request that one first.
    // This will request that one after this finishes, which is fine, but we
    // should investigate the complexity in going the other way

    const u = this._upgrade
    const old = this._reorgs

    this._reorgs = [] // clear all as the nodes are against the old tree - easier
    this._applyingReorg = this.core.reorg(f.batch, null) // TODO: null should be the first/last peer?

    try {
      await this._applyingReorg
    } catch (err) {
      this._upgrade = null
      if (u !== null) u.reject(err)
    } finally {
      this._applyingReorg = null
    }

    if (this._upgrade !== null) {
      this._resolveUpgradeRequest(null)
    }

    for (const peer of this.peers) this._updateFork(peer)

    // TODO: all the remaining is a tmp workaround until we have a flag/way for ANY_FORK
    for (const r of this._ranges) {
      r.start = r.userStart
      r.end = r.userEnd
    }

    for (const f of old) f.resolve()
    f.resolve()

    this.queueUpdateAll()
  }

  _maybeUpdate() {
    return this._upgrade !== null && this._upgrade.inflight.length === 0
  }

  _maybeRequestManifest() {
    return this.core.header.manifest === null && this._manifestPeer === null
  }

  _updateFork(peer) {
    if (this._reorgs.length > 0) this._gcReorgs()

    if (
      this._applyingReorg !== null ||
      this.allowFork === false ||
      peer.remoteFork <= this.core.state.fork
    ) {
      return false
    }

    const f = this._addReorg(peer.remoteFork, peer)

    // TODO: one per peer is better
    if (f !== null && f.batch === null && f.inflight.length === 0) {
      return peer._requestForkProof(f)
    }

    return false
  }

  _updateHotswap(peer, eager) {
    const maxHotswaps = peer.getMaxHotswapInflight()
    if (!peer.isActive() || peer.inflight >= maxHotswaps || !peer.remoteUploading) return

    for (const b of this.hotswaps.pick(peer, eager)) {
      if (peer._requestBlock(b) === false) continue
      peer.stats.hotswaps++
      peer.replicator.stats.hotswaps++
      if (peer.inflight >= maxHotswaps) break
    }
  }

  _updateEager() {
    this._eagerQueued = false
    if (this.destroyed || this._applyingReorg !== null) return

    const len = this.peers.length
    const max = Math.min(len, MIN_PEER_UPDATE_ALL)
    const offset = Math.floor(Math.random() * len)

    for (let i = 0; i < max && this.hotswaps.eager.length > 0; i++) {
      this._updateHotswap(this.peers[(offset + i) % len], true)
    }
  }

  _updatePeer(peer) {
    if (!peer.isActive() || peer.inflight >= peer.getMaxInflight() || !peer.remoteUploading) {
      return false
    }

    // Eagerly request the manifest even if the remote length is 0. If not 0 we'll get as part of the upgrade request...
    if (
      this._maybeRequestManifest() === true &&
      peer.remoteLength === 0 &&
      peer.remoteHasManifest === true
    ) {
      this._manifestPeer = peer
      peer._requestManifest()
    }

    for (const s of this._seeks) {
      if (s.inflight.length > 0) continue // TODO: one per peer is better
      if (peer._requestSeek(s) === true) {
        return true
      }
    }

    // Implied that any block in the queue should be requested, no matter how many inflights
    const blks = new RandomIterator(this._queued)

    for (const b of blks) {
      if (b.queued === false) {
        blks.dequeue()
        continue
      }
      if (peer._requestBlock(b) === true) {
        b.queued = false
        blks.dequeue()
        return true
      }
    }

    return false
  }

  _updatePeerNonPrimary(peer) {
    if (!peer.isActive() || peer.inflight >= peer.getMaxInflight() || !peer.remoteUploading) {
      return false
    }

    const ranges = new RandomIterator(this._ranges)
    let tried = 0

    for (const r of ranges) {
      if (peer._requestRange(r) === true) {
        return true
      }
      if (++tried >= MAX_RANGES) break
    }

    // Iterate from newest fork to oldest fork...
    for (let i = this._reorgs.length - 1; i >= 0; i--) {
      const f = this._reorgs[i]
      if (f.batch !== null && f.inflight.length === 0 && peer._requestForkRange(f) === true) {
        return true
      }
    }

    if (this._maybeUpdate() === true && peer._requestUpgrade(this._upgrade) === true) {
      return true
    }

    return false
  }

  updatePeer(peer) {
    // Quick shortcut to wait for flushing reorgs - not needed but less waisted requests
    if (this._applyingReorg !== null) return

    while (this._updatePeer(peer) === true);
    while (this._updatePeerNonPrimary(peer) === true);

    if (this.peers.length > 1 && this._blocks.isEmpty() === false) {
      this._updateHotswap(peer, false)
    }

    this._checkUpgradeIfAvailable()
  }

  updateSubset() {
    return this.updateAll(false)
  }

  updateAll(all = true) {
    // Clear queued scan if a full scan
    if (this._updateAllBump !== null && all) {
      clearTimeout(this._updateAllBump)
      this._updateAllBump = null
    }

    // Quick shortcut to wait for flushing reorgs - not needed but less waisted requests
    if (this._applyingReorg !== null) return

    const peers = new RandomIterator(this.peers)

    const limit = all ? peers.length : MIN_PEER_UPDATE_ALL
    let tried = 0
    for (const peer of peers) {
      tried++
      if (this._updatePeer(peer) === true) {
        peers.requeue()
      }
      if (tried >= limit) break
    }

    if (this._eagerQueued === false && this.hotswaps.eager.length > 0 && this.peers.length > 1) {
      this._eagerQueued = true
      setImmediate(this._updateEagerBound)
    }

    // Check if we can skip the non primary check fully
    if (this._maybeUpdate() === false && this._ranges.length === 0 && this._reorgs.length === 0) {
      this._checkUpgradeIfAvailable()
      return
    }

    tried = 0
    for (const peer of peers.restart()) {
      tried++
      if (this._updatePeerNonPrimary(peer) === true) {
        peers.requeue()
      }
      if (tried >= limit) break
    }

    this._checkUpgradeIfAvailable()
  }

  getUpdateAllDelay(peers) {
    return Math.min(3000, Math.max(100, (peers.length - MIN_PEER_UPDATE_ALL) * 5))
  }

  queueUpdateAll() {
    if (this.peers.length < MIN_PEER_UPDATE_ALL) return this.updateAll()

    // Immediately scan subset
    this.updateSubset()

    // Schedule full scan
    if (this._updateAllBump !== null) return //skip if already scheduled
    this._updateAllBump = setTimeout(this._updateAllBound, this.getUpdateAllDelay(this.peers))
  }

  onpeerdestroy() {
    if (--this._active === 0) this.core.checkIfIdle()
  }

  attached(protomux) {
    return this._attached.has(protomux)
  }

  attachTo(protomux) {
    if (this.destroyed) return
    if (protomux.stream.destroying) return

    const makePeer = this._makePeer.bind(this, protomux)

    this._attached.add(protomux)
    protomux.pair({ protocol: 'hypercore/alpha', id: this.core.discoveryKey }, makePeer)
    protomux.stream.setMaxListeners(0)
    protomux.stream.on('close', this._onstreamclose)

    this._ifAvailable++
    this._active++

    protomux.stream.opened.then((opened) => {
      this._ifAvailable--
      this._active--

      if (opened && !this.destroyed) makePeer()
      this._checkUpgradeIfAvailable()

      this.core.checkIfIdle()
    })
  }

  detachFrom(protomux) {
    if (this._attached.delete(protomux)) {
      protomux.stream.removeListener('close', this._onstreamclose)
      protomux.unpair({ protocol: 'hypercore/alpha', id: this.core.discoveryKey })
    }
  }

  idle() {
    return this.peers.length === 0 && this._active === 0
  }

  close() {
    const waiting = []

    for (const peer of this.peers) {
      waiting.push(peer.channel.fullyClosed())
    }

    this.destroy()
    return Promise.all(waiting)
  }

  destroy() {
    if (this.destroyed) return
    this.destroyed = true

    if (this._notDownloadingTimer) {
      clearTimeout(this._notDownloadingTimer)
      this._notDownloadingTimer = null
    }

    if (this._updateAllBump) {
      clearTimeout(this._updateAllBump)
      this._updateAllBump = null
    }

    while (this.peers.length) {
      const peer = this.peers[this.peers.length - 1]
      this.detachFrom(peer.protomux)
      peer.channel.close() // peer is removed from array in onclose
    }

    for (const protomux of this._attached) {
      this.detachFrom(protomux)
    }
  }

  _makePeer(protomux) {
    const replicator = this
    if (protomux.opened({ protocol: 'hypercore/alpha', id: this.core.discoveryKey })) {
      return onnochannel()
    }

    const channel = protomux.createChannel({
      userData: null,
      protocol: 'hypercore/alpha',
      aliases: ['hypercore'],
      id: this.core.discoveryKey,
      handshake: m.wire.handshake,
      messages: [
        { encoding: m.wire.sync, onmessage: onwiresync },
        { encoding: m.wire.request, onmessage: onwirerequest },
        { encoding: m.wire.cancel, onmessage: onwirecancel },
        { encoding: m.wire.data, onmessage: onwiredata },
        { encoding: m.wire.noData, onmessage: onwirenodata },
        { encoding: m.wire.want, onmessage: onwirewant },
        { encoding: m.wire.unwant, onmessage: onwireunwant },
        { encoding: m.wire.bitfield, onmessage: onwirebitfield },
        { encoding: m.wire.range, onmessage: onwirerange },
        { encoding: m.wire.extension, onmessage: onwireextension }
      ],
      onopen: onwireopen,
      onclose: onwireclose,
      ondrain: onwiredrain,
      ondestroy: onwiredestroy
    })

    if (channel === null) return onnochannel()

    const peer = new Peer(replicator, protomux, channel, this.inflightRange)
    const stream = protomux.stream

    peer.channel.open({
      seeks: true,
      capability: caps.replicate(stream.isInitiator, this.core.key, stream.handshakeHash)
    })

    return true

    function onnochannel() {
      return false
    }
  }

  _onpeerupdate(added, peer) {
    const name = added ? 'peer-add' : 'peer-remove'
    const sessions = this.core.monitors

    for (let i = sessions.length - 1; i >= 0; i--) {
      sessions[i].emit(name, peer)

      if (added) {
        for (const ext of sessions[i].extensions.values()) {
          peer.extensions.set(ext.name, ext)
        }
      }
    }
  }

  _ondownload(index, byteLength, from, req) {
    const sessions = this.core.monitors

    for (let i = sessions.length - 1; i >= 0; i--) {
      const s = sessions[i]
      s.emit('download', index, byteLength - s.padding, from, req)
    }
  }

  _onupload(index, byteLength, from) {
    const sessions = this.core.monitors

    for (let i = sessions.length - 1; i >= 0; i--) {
      const s = sessions[i]
      s.emit('upload', index, byteLength - s.padding, from)
    }
  }

  _oninvaliddata(err, req, res, from) {
    const sessions = this.core.monitors

    this.stats.invalidData++
    from.stats.invalidData++
    for (let i = 0; i < sessions.length; i++) {
      sessions[i].emit('verification-error', err, req, res, from)
    }
  }

  _oninvalidrequest(err, req, from) {
    const sessions = this.core.monitors

    from.stats.invalidRequests++
    this.stats.invalidRequests++
    for (let i = 0; i < sessions.length; i++) {
      sessions[i].emit('invalid-request', err, req, from)
    }
  }
}

function removeHotswap(block) {
  if (block.hotswap === null) return false
  block.hotswap.ref.remove(block)
  return true
}

function removeInflight(inf, req) {
  const i = inf.indexOf(req)
  if (i === -1) return false
  if (i < inf.length - 1) inf[i] = inf.pop()
  else inf.pop()
  return true
}

function toLength(start, end) {
  return end === -1 ? -1 : end < start ? 0 : end - start
}

function clampRange(core, r) {
  if (r.blocks === null) {
    const start = core.bitfield.firstUnset(r.start)

    if (r.end === -1) r.start = start === -1 ? core.state.length : start
    else if (start === -1 || start >= r.end) r.start = r.end
    else {
      r.start = start

      const end = core.bitfield.lastUnset(r.end - 1)

      if (end === -1 || start >= end + 1) r.end = r.start
      else r.end = end + 1
    }
  } else {
    while (r.start < r.end && core.bitfield.get(r.blocks[r.start])) r.start++
    while (r.start < r.end && core.bitfield.get(r.blocks[r.end - 1])) r.end--
  }
}

function onrequesttimeout(req) {
  if (req.context) req.context.detach(req, REQUEST_TIMEOUT())
}

function destroyRequestTimeout(req) {
  if (req.timeout !== null) {
    clearTimeout(req.timeout)
    req.timeout = null
  }
}

function isCriticalError(err) {
  // TODO: expose .critical or similar on the hypercore errors that are critical (if all not are)
  return err.name === 'HypercoreError'
}

function onwireopen(m, c) {
  return c.userData.onopen(m)
}

function onwireclose(isRemote, c) {
  return c.userData.onclose(isRemote)
}

function onwiredestroy(c) {
  c.userData.replicator.onpeerdestroy()
}

function onwiredrain(c) {
  return c.userData.ondrain()
}

function onwiresync(m, c) {
  incrementRx(c.userData.stats.wireSync, c.userData.replicator.stats.wireSync)
  return c.userData.onsync(m)
}

function onwirerequest(m, c) {
  incrementRx(c.userData.stats.wireRequest, c.userData.replicator.stats.wireRequest)
  return c.userData.onrequest(m)
}

function onwirecancel(m, c) {
  incrementRx(c.userData.stats.wireCancel, c.userData.replicator.stats.wireCancel)
  return c.userData.oncancel(m)
}

function onwiredata(m, c) {
  incrementRx(c.userData.stats.wireData, c.userData.replicator.stats.wireData)
  return c.userData.ondata(m)
}

function onwirenodata(m, c) {
  return c.userData.onnodata(m)
}

function onwirewant(m, c) {
  incrementRx(c.userData.stats.wireWant, c.userData.replicator.stats.wireWant)
  return c.userData.onwant(m)
}

function onwireunwant(m, c) {
  return c.userData.onunwant(m)
}

function onwirebitfield(m, c) {
  incrementRx(c.userData.stats.wireBitfield, c.userData.replicator.stats.wireBitfield)
  return c.userData.onbitfield(m)
}

function onwirerange(m, c) {
  incrementRx(c.userData.stats.wireRange, c.userData.replicator.stats.wireRange)
  return c.userData.onrange(m)
}

function onwireextension(m, c) {
  incrementRx(c.userData.stats.wireExtension, c.userData.replicator.stats.wireExtension)
  return c.userData.onextension(m)
}

function setNotDownloadingLater(repl, session) {
  repl._setDownloadingNow(false, session)
}

function missingNodeRequest(msg) {
  const req = new ProofRequest(msg, null, null, null)
  req.missingNode = true
  return req
}

function isMissingTreeNode(err) {
  return (
    !!err &&
    err.code === 'INVALID_OPERATION' &&
    err.message.indexOf('from storage, got (nil)') !== -1
  )
}

function isBlockRequest(req) {
  return req !== null && req.block !== null
}

function isUpgradeRequest(req) {
  return req !== null && req.upgrade !== null
}

function incrementTx(stats1, stats2) {
  stats1.tx++
  stats2.tx++
}

function incrementRx(stats1, stats2) {
  stats1.rx++
  stats2.rx++
}

function noop() {}

function yieldToLoop() {
  return new Promise((resolve) => setImmediate(resolve))
}

function backoff(times) {
  const sleep = times < 2 ? 200 : times < 5 ? 500 : times < 40 ? 1000 : 5000
  return new Promise((resolve) => setTimeout(resolve, sleep))
}
