# ha-raft CLAUDE.md

Guidance for working under `ha-raft/`. This file records things the code does not tell you, or actively misleads you about. It is not a tour of the module - use `Glob` and the package names for that.

## Replay position comes only from the Ratis snapshot marker

What a restarted node replays is decided **solely** by the Ratis snapshot marker file `snapshot.<term>_<index>` under `.raft-storage/.../sm/`. `ArcadeStateMachine.reinitialize()` seeds `lastAppliedIndex` from `storage.getLatestSnapshot()`; with no marker it seeds -1 and Ratis replays the whole retained log.

The persisted `.raft/applied-index` JSON is read in `reinitialize()` but **never** feeds the replay position. It has exactly four consumers:

1. the snapshot-gap check that decides whether to download from the leader,
2. the per-database bootstrap replay-skip in `applyBootstrapFingerprintEntry`,
3. `hasNeverAppliedApplicationEntry()`, the offline-bootstrap gate,
4. its `quarantine` object, which carries `divergedDatabases` across a restart (#7735) - the file is only the courier here, chosen so the quarantine and the applied position it qualifies land in one atomic rename.

**Consequence:** to make a committed-but-unapplied entry replayable you must control what `takeSnapshot()` reports. Clamping the applied-index file changes bootstrap behavior and does nothing for durability. This is the single most common wrong turn when chasing a lost-write bug in this module.

**`takeSnapshot()` therefore refuses while any database is quarantined** (#7735). A quarantine skips a committed entry on purpose and lets every later entry advance `lastAppliedIndex` past it, so checkpointing that index authorises Ratis to purge the one entry a restart still has to replay - which is how a per-database quarantine used to turn into permanent silent divergence. The trade is a log that keeps growing while a database is quarantined; that is deliberate, because no `DivergenceCause` heals without a resync and the node is out of the ready set the whole time.

**It also clamps below an entry left for replay** (#9550). An apply that fails because its database was closed under the apply thread while the node is shutting down (Raft stop requested, server `SHUTTING_DOWN`, or the JVM running its shutdown hooks) is neither applied nor quarantined: it raises `EntryLeftForReplayException`, records `replayFloor`, and `takeSnapshot()` checkpoints at most `replayFloor - 1`. While shutting down, `databaseFor()` also refuses to reopen a closed database. Any new apply path that resolves a database should go through `databaseFor()` so it inherits both. The `BOOTSTRAP_FINGERPRINT_ENTRY` path (#9568) is the exception. A refused read there used to fall back to a leader install, so routing the read alone was not enough. It checks first: when the database is not open on a shutting-down node, the entry is left for replay before any arm runs. `readLocalBootstrapState` and the failed-install safety net also refuse to reopen.

**The rule behind all of it (#10086): an entry that did not advance `lastAppliedIndex` must leave a quarantine, a replay floor or a halt behind**, because those are the only things `takeSnapshot()` consults. A later committed entry for ANY database carries the index over the skipped one, so a failure that leaves none of the three lets the next checkpoint authorise Ratis to purge an entry this node never applied, and the restart does not replay it. `applyWithRetry` is where this is enforced by construction: a `ReplicationException` passes through only when it is an `EntryLeftForReplayException` or its database is already quarantined, and anything else takes the disposition an unexpected error takes (quarantine and resync for a named database, halt for one that names none). A throw site added later is therefore covered without anyone remembering the rule; `AppliedIndexCheckpointTest.AppliedIndexDurability.SkippedEntryHoldsTheCheckpoint` is a table over the dispositions, add a row when you add a way to fail.

The ones that cannot be quarantined are **held** (`heldEntryFloors`, `holdEntryForReplay`): a security document or a database configuration already in force in memory whose file could not be written, and a retry loop that gave up on an entry that names no database or because the node is going down. A hold lowers the checkpoint like `replayFloor`, but a security document and a configuration heal: the next entry of the same security document that persists supersedes the held one (the document is applied whole, and an entry whose precondition no longer holds installs nothing, so it does not release), a configuration (`heldConfigurations`, one value per database) is released when the file carries every setting the held entry named - written by a later entry, or by `retryHeldConfigurationsIfDue`, which rewrites the settings the held entries COMMITTED (never the configuration in memory, which may hold a local change still in flight) on the apply thread at most every 30 s (#10124) - a dropped database or a completed resync releases its configuration, and a Raft install past the entry drops any hold. The two retry keys (`retry-exhausted`, `retry-interrupted`) do NOT heal: nothing supersedes an entry that could not be applied, so they last until a restart replays the entry or an install covers it, and the Raft log grows meanwhile. `takeSnapshot()` says so at WARNING every five minutes while any hold stands. A `DROP_DATABASE_ENTRY` whose files could not be removed (#12611: the rename aside failed and the inline delete was refused, so the directory is still there under the name the server loads) is held too (`drop:<database>`), with the database marked closed so no request reopens the copy the cluster dropped; it heals when a drop of the name completes: `DropDatabaseApplier.retryUndeletedDropsIfDue` tries the deletion again on the apply thread at most every 30 s, a restart replays the entry, or a copy created after it stands under the name. The retry leaves a copy an operator reopened with `open database` alone (it is registered again, and is not closed under them), so that hold lasts until the restart whose replay drops it. It is not quarantined: the targeted resync of a database the leader no longer holds ends in "the leader does not hold it", which lifts the quarantine and leaves the files with a purgeable entry. Do not reach for `markStateDiverged` for these: a quarantine needs a resync to clear, and there is nothing to resync from a full config volume.

**Security entries are also held for the compare-and-set record** (#7752), which the hold above cannot see: `server-security-cluster.json`, the baseline the next entry is judged against, is written after the document and its failure is swallowed (failing the apply would be the #7137 crash loop). `SecurityDurabilityFloor` pins the first entry per document until `ServerSecurity.isReplicatedDocumentDurable` says both the document AND its record are on disk; `takeSnapshot()` clamps below the lower of the two. A failed record write keeps the previous record rather than removing it: against a guaranteed replay, the previous record is the baseline every peer judged the entry against, and no baseline is the harmful state. The pinned documents are rewritten from memory on the apply thread at most every 30 s, for every entry type (it is the single writer of these files, so a retry elsewhere would race the next security apply; the accepted cost is that a config volume that HANGS stalls the apply path once per interval), and once a document is durable again its `heldEntryFloors` hold is released too, so a fixed volume stops pinning the log without waiting for the next security change. A Raft install past a pin drops it and has `SecurityCatchUp` ask the leader to re-seed even when the fingerprints match; that request is kept in `security-reseed-required` beside the snapshot markers until a forced seed fully commits, so a restart does not forget it.

**Every snapshot install leaves the security documents unconfirmed** (`SecurityCatchUp.isUnconfirmedSinceInstall`, kept in `security-unconfirmed-since-install` beside the same markers) until a leader answers a catch-up made after that install with nothing left uncommitted. While it holds, `ArcadeStateMachine.securitySeedRefusal()` refuses every seed this node would run (the membership seed, the owed re-run, an admission, a catch-up: `PostSecuritySeedHandler` answers every request 503 so the caller retries, a matching catch-up included, because an up-to-date answer is what confirms the caller) and `hasLeaderServiceGap()` reports it, so leadership moves to a peer that is not in this state. A follower in this state asks again every 30 s from the capability monitor's schedule (`askAgainIfUnconfirmed`), so a catch-up that ran out of attempts does not leave it set until the next leader change. A closed `SecurityCatchUp` never clears the marker: a replacement state machine may have written it. A new path that publishes this node's security documents cluster-wide must ask `securitySeedRefusal()` first: it is the one check those seeds share.


**The leader's WAL is not a durability layer for replicated commits (#11746).** The leader publishes its own entry on the apply thread through `TransactionContext.publishReplicatedCommittedPages`, which writes the WAL record without a flush whatever `arcadedb.txWalFlush` says; followers write no record at all. A restart replays every entry past the marker from the Raft log, with the same page deltas and page-version rule local WAL recovery uses, and `takeSnapshot()` forces the data files before it writes a marker. It forces only the OPEN databases, so it also refuses while `DatabaseFactory.getDatabasesClosedWithPagesLeftToRecovery()` lists one of this server's databases (#12025): a crash-equivalent close (fence, wedged flush, failed fsync) forces nothing, and the node-global applied index would otherwise carry the marker past its entries. The hold lifts when a newer instance of that database is synced by a checkpoint, closes cleanly, or the database is dropped. Do not put a per-entry fsync back on the apply thread: it is single, shared by every database of the node, and the forced record bought nothing the replay does not already give.

Note that `globalAppliedIndex` and `lastAppliedIndex` track the same value on the apply path but are seeded independently, so they can briefly differ right after `reinitialize()`. Do not assert equality across that window.

### The creation boundary: what a replay does NOT apply (#11919)

A drop followed by a create of the same name leaves the log with two incarnations of one database, and a restart whose marker is older than the drop replays both. The create of the first is a no-op (the name exists), so everything that followed it - its schema entries, its transactions, its drop - used to reach the copy the second create made. `.raft/created-index` holds, per database, the index of the `INSTALL_DATABASE_ENTRY` that made the copy (`servedAt + 1` for a copy acquired from the leader), and `applyTransaction` applies no entry naming the database below it, whatever its type: the position still advances, the database's own position and boundary stay the copy's.

- **It is its own fsynced file on purpose.** `.raft/applied-index` is rewritten on every entry without an fsync, so a power loss can leave it empty and a boundary kept there is lost exactly when a replay needs it. The file is written only when a copy is created, acquired or dropped. A failed write only WARNs and is retried with every applied entry (failing the apply would turn a full `.raft` volume into a crash loop); until it succeeds a restart falls back to the old replay for that database.
- **Do not skip by the previous session's applied position instead.** `appliedByPreviousSession` (#11946) keeps the older schema document of a replayed entry off the copy and still applies its pages: a restart replays transactions past the marker to recover pages not yet flushed, so skipping them by the position the last session reached loses data. Only entries below the incarnation boundary are skipped.
- **The file-name check of a replayed schema entry runs only for a copy with NO boundary on record (#14578).** `SchemaEntryApplier.applySchemaEntry` counts an entry the previous session applied as already applied unless it creates a file id the copy holds under another name (#11946: an entry of an earlier incarnation, whose ids the current copy reuses). With a boundary on record that entry never gets there (it is skipped above), so a file id held under another name is this incarnation's own file renamed by a later entry of the replayed stretch (`ALTER TYPE ... NAME`, #9762), and refusing it quarantined the database at every restart that followed a rename, on every node of a cluster restarted together. A copy with no boundary (a database that existed on the first node before the cluster, a `forceSnapshot` restore, data from before #11919, a lost `.raft/created-index`) keeps the check and answers it from the names its files carried before a rename (#14585): `PaginatedComponent` records them in the schema (`formerFileNames`), so they travel with a snapshot install and go with a drop, which a record under `.raft` would not do. Do not move it there. Not covered: a rename made by a build without the record, and an entry ABOVE the previous session's position (a power loss that lost the unsynced applied-index), which is applied in full and quarantines as before.
- **A type rename holds the schema session marker (#14592) from its first file move (#14585).** It moves files before it opens the publishing session; `DatabaseInternal.runFileRenames` brackets both. Keep any new code that moves component files ahead of a `recordFileChanges` frame inside it: with the former names on record, a replay no longer trips over such a copy.
- **A file a change creates and renames is announced under its last name (#14585).** `FileManager.recordRename` rewrites the pending create instead of shipping a rename beside it, which asked a follower to move a file it did not have. When an instalment (#6136) already announced the create, the rename is shipped and `SchemaEntryApplier.renameFiles` moves the delivered file, which no component is built on until the publishing entry loads the schema.
- **It is read under the install gate.** An entry that waited for an install of its database reads the boundary that install recorded; read before the wait, it would miss it.
- **A restore (`forceSnapshot`) records no boundary** (`createdDatabase` leaves it out): the entries older than a restore are still replayed over the restored copy, and a replayed restore reinstalls it from the leader unless the persisted position says a previous session did (#7143). Whether those older entries should be skipped too is not settled here.

## A database closed for idleness is still held by this node (#15621)

`arcadedb.server.databaseIdleTimeout` and `arcadedb.server.maxOpenDatabases` close replicated databases too, each node on its own clock: nothing goes into the log, no peer is told, and the apply of the next entry reopens the copy through `databaseFor()`. So "not in the registry" has three meanings now, and `ArcadeDBServer.existsDatabase` / `getDatabaseNames` tell none of them apart:

- **closed for idleness**: in service. Every entry for it has reopened it, so it is no more behind than an open copy;
- **closed by an operator, restored or dropped** (`isDatabaseHeld`): out of service on purpose;
- **on disk and never opened since the start** (`databaseLoadAtStartup=false`).

**Anything that answers a peer, or decides what this node holds, asks `isDatabaseOpenOrIdle` / `getOpenOrIdleDatabaseNames`.** The one that hurts is the leader's 404: a follower that resyncs takes it for "the cluster does not hold this database" and marks its own closed copy unverified, which locks it out of that follower (#8589). `existsDatabase` stays right only where the question is whether an instance is open now (the installer's close and swap, the alerts and statistics that must not open a database to report on it).

`IdleDatabaseClose` closes under the database's `InstallApplyGate`, the lock the apply thread holds for a whole entry and an install for its whole run, and only tries it. The order is gate first, `databasesLock` inside it, as on the apply path. Two things a new feature owes it:

- state of a database that lives in memory only, or that a check of the open databases has to lift (a quarantine, a held configuration, a schema change delivered in part), goes into `mustStayOpen`;
- work that uses a database for long and moves no activity count (shipping or hashing its files) takes `DatabaseIdleCloser.keepOpen` before it resolves the database.

The reopen runs on the apply thread, so every database of the node waits for it: `arcadedb.ha.apply.database_reopen` is that time.

## `RaftHAServer.getLastAppliedIndex()` does not read ArcadeDB's counter

It reads Ratis: `division.getInfo().getLastAppliedIndex()` -> `StateMachineUpdater.appliedIndex`, which Ratis seeds from `getLatestSnapshot().getIndex()` (in its constructor, and again in `reload()` right *after* `reinitialize()` returns). `ArcadeStateMachine.lastAppliedIndex`, the `AtomicLong`, feeds `takeSnapshot()` and the phase-2 replay floor and is **not** on that path.

Two consequences that have already cost debugging time:

- Changing what `reinitialize()` writes into the `AtomicLong` does **not** change what a `waitForAppliedIndex()` / `waitForLocalApply()` waiter observes. If you are chasing "a read was released too early", the value to reason about is the marker index, not the counter.
- Because the value comes from the marker, a node whose marker runs ahead of the entries it actually applied advertises an applied index covering data it does not hold. That is issue #6111: `reinitialize()`'s snapshot-gap branch now publishes `staleSnapshotAppliedFloor` and the waiters use `getTrustedAppliedIndex()` (the raw value clamped to that floor). **Reporting** paths - cluster status, lag detection - deliberately keep the raw Ratis value; only read guarantees clamp. The floor is cleared where a resync actually restored the state, never where one is merely requested.

### The stale-gap failure mode an operator will meet

A node holding an unfilled gap fails LINEARIZABLE reads (503) and reports not-ready via `isResyncInProgress()`, by design: it is genuinely missing committed entries, and the alternative is serving short data silently. Two things about how it recovers:

- **The lag backstop cannot see it.** `isFollowerLaggingBeyond()` is driven by `commitIndex - appliedIndex`, and the applied index comes from the marker that is ahead - so the node reports *zero lag* while the gap is open. `retryUnfilledSnapshotGap()` (a `HealthMonitor.HealthTarget` hook, throttled to one attempt per snapshot-watchdog timeout) exists specifically because of this; do not try to fold it back into `recoverFromPersistentLag()`.
- **A node that becomes leader while holding a gap wedges, deliberately.** `triggerSnapshotDownload()` refuses to resync when this node is the leader (or when the resolved leader address is its own), because copying its own incomplete databases onto themselves would report success and durably record the marker index as applied - re-opening #6111 permanently. So a single-node cluster, or a node that wins the election because every peer is unreachable, retries and refuses on every tick until a peer that actually holds the entries takes leadership. The health tick moves leadership to such a peer on its own (issue #8529, `ArcadeStateMachine.hasLeaderServiceGap()`): the targeted transfer only picks a peer that is not lagging, and it backs off while no peer takes over, or while leadership keeps coming back with the gap still open (a gap every node shares). Where no peer can take over - a single-node cluster, every peer unreachable - the wedge is the intended terminal state, not a hang; the refusal is logged at WARNING on every attempt. On a sole voter, where no peer can ever take over, the operator's way out is `POST /api/v1/cluster/accept-stale-snapshot` (gRPC `AcceptStaleSnapshot`, issue #9498): root only, refused on a node with a peer, it accepts the gap, persists the marker index as the applied position so the next `reinitialize()` does not raise the floor again, and logs who did it. It lifts only the node-wide floor; a per-database quarantine or floor is `accept-diverged`'s (#9449).

## Ratis commit infos are a monotonic cache, never the commit index of a log (#15393)

Every Ratis reply (`getGroupInfo`, a ReadIndex, a write) carries `CommitInfoProto`s that `RaftServerImpl` serves from a `CommitInfoCache`: a `ConcurrentHashMap` that keeps the LARGER of the old and the new figure of each peer, and that every append request feeds with the commit infos of the sender, about every peer INCLUDING the receiver. A figure from a longer history (a Raft storage rebuilt or restored under a node that stayed up) therefore never leaves the cluster while any node stays up: a restarted node is handed it back by the others on its first append, so restarting one node, or rebuilding one from scratch, changes nothing, and only restarting every node together clears it. #15393 was exactly that: the leader's log was at 185778 and its commit infos said 496020, so both followers measured a lag of 310242 forever and re-downloaded 35 GiB after 35 GiB.

**Never read a commit index out of `getCommitInfos()` for a decision.** The authority is the log: a group-info reply carries `LogInfoProto.committed` read from the real log, and `LeaderCommitIndex.read` uses it. When the committed entry is no longer in the log it reads the snapshot index instead, which then IS the commit index (a log purges only what a snapshot covers, and a snapshot covers only what is committed); the last entry is no stand-in, since it can be one nobody committed yet and would read as lag. With neither, the commit index is unknown, never the cached figure. The cached figure is kept only to detect the disagreement, which the follower logs at WARNING (`noteLeaderCommitCache`). A ReadIndex reply has no log info, so `RaftHAServer.boundReadIndex` holds it to the replier's own log when the replier is this node (free, and safe because a log only moves forward) and, on a follower, only while the last probe saw the leader's cache ahead of its log (one extra group-info call per read, so a healthy cluster pays nothing; started only while the read has budget left, and bounded by the 2 s probe timeout, not by the read's budget). A test of this cannot make the cache stale through the API: `Issue15393StaleCommitInfoCacheIT` writes into the division's private `commitInfoCache` by reflection.

## Snapshots are taken far more often than you would guess

Three triggers, not one: the Ratis auto-trigger (`arcadedb.ha.snapshotThreshold`, default 100k entries), ArcadeDB's own wall-clock `RaftLogCompactionScheduler` (`arcadedb.ha.snapshotInterval` 300 s, `arcadedb.ha.snapshotMinEntries` 64), **and shutdown**, via Ratis's `StateMachineUpdater.stop()`.

`takeSnapshot()` forces every open database's data files (#11258) and runs on the StateMachineUpdater, which is the apply thread, so whoever asks for a checkpoint forces the files on its own thread first (`ArcadeStateMachine.syncDataFilesAheadOfCheckpoint`, #11989) and leaves the apply thread only what was written in between. The entry count is not asked by the Ratis auto-trigger in practice any more (#12587): at three quarters of the threshold the apply path wakes the compaction scheduler (`setEarlyCheckpointWake`, once per window, re-armed by `registerSnapshotMarker`), whose thread runs even with `snapshotInterval=0` for this. The auto-trigger stays ON as the backstop, and must: Ratis takes the shutdown snapshot only while it is on. A new caller of `takeLocalSnapshot` off the apply thread runs the early pass first, as `RaftStorageFiles.compactRaftLogBeforeSnapshotInstall` does.

The shutdown trigger has a counterintuitive consequence when reproducing durability bugs: a graceful `server.stop()` takes a snapshot and makes an apply-ordering gap **permanent**, while a `SIGKILL` takes no snapshot and replays cleanly. If a durability test passes under kill -9 and fails under a clean stop, this is why. Choose the shutdown mode deliberately.

## Peer-list filtering is duplicated across three methods

`RaftHAServer` applies its own copy of the leader-exclusion criterion in three places:

- `getStats()` - feeds `ha.network.replicas` in `/api/v1/server?mode=cluster`
- `getReplicaAddresses()` - feeds `ha.replicaAddresses` in the same response
- `getRoutingTable(protocol)` - the client routing table, one resolver shared by Bolt and gRPC

Each has its own local `excludeId` derivation (`leaderId != null ? leaderId : localPeerId`, or the leader directly). They are not factored into a shared helper, so a fix applied to one silently leaves the others wrong and the cluster API response internally inconsistent.

**Any change to what "replica" means must be applied to all three.** This has already caused one incomplete fix that review caught, twice: the second time (#7040) `/api/v1/cluster` learned to tell a declared peer from a member of the live Raft configuration while these three still iterated the static `raftGroup.getPeers()`. Since then the membership itself comes from one place - `ClusterMembership.of(raftGroup.getPeers(), getLivePeers()).configuredPeers()`, read through `RaftHAServer.configuredPeers()` - and `GetClusterHandler` reads the same reconciliation. Grep the module for `raftGroup.getPeers()` before claiming such a fix is complete. `raftGroup.getPeers()` is the server list as declared at startup, never the membership, and a direct read of it is legitimate only when the caller wants exactly that, for one of these reasons, stated at its own site:

- it IS the declared list: an accessor that hands it out under that name (`getConfiguredServers()`, `getDeclaredPeers()`);
- it is an INPUT of the reconciliation with the live configuration, which then decides (`configuredPeers()`, `knownPeers()`, `GetClusterHandler`), or the fallback when the live configuration cannot be read (`getLivePeers()`, the second lookup of `peerRaftAddress()`);
- an operator named a server, and the answer is the peer that name declares, even one a configuration change has not finished committing (`RaftHAPlugin.resolveShutdownTarget`);
- it answers before (or instead of) a read of the live configuration on the misdirected-request path (#10088), where the Ratis division can be parked while it initializes. On the gRPC handler thread nothing may read the division: `isMemberWithoutReadingTheDivision` answers from the declared list and the copy of the last configuration seen, and `resolvePeerAddresses` names a peer for a diagnostic from the declared list only. On the channel recovery worker `isMisdirectedPeerMember` asks the declared list first, so the common case never touches the division, and only then reads the live configuration (`readCommittedPeers`), which a peer added after startup needs;
- it runs before this node is a member of anything: the Kubernetes auto-join probes the declared peers for a leader and finds its own declared definition there (`KubernetesAutoJoin`).

Anything that reports membership, routes a client or picks a replica reads `configuredPeers()` or `knownPeers()` instead. `RaftGroupDeclaredPeerReadersCensusTest` (in the `census` module) holds every direct reader to this list: it reads every call of `RaftGroup.getPeers()` in the compiled classes of every module, so a read through a local, across a line break or in a nested class is a call site like any other (#11270), and a new one fails it until it is either moved to the reconciliation or added there with its reason.

**Addresses follow the same rule as membership (#10861).** A peer that joined at runtime (the Kubernetes auto-join,
`addPeer`) is in the live configuration only, so every path that turns a peer into an ADDRESS for a client or an
operator must see it: `peerRaftAddress()` asks the live configuration first and the server list second (a declared peer
the configuration dropped still resolves, the step-down and handoff paths rely on it), `routingTableFor` resolves each
reader from the `RaftPeer` it iterates, and the reporting / fan-out loops (`getPeerHttpEndpoints`,
`unambiguousPeerAddress`, `getClusterPeers`, the logout revocation, `VERIFY DATABASE`) iterate `knownPeers()`, the server
list reconciled with the live configuration. The presence matrix of `GET /api/v1/cluster?presence=true` iterates the same
reconciliation through the `ClusterMembership` sample its response's `peers` array is built from (#10933), so a joined pod is
a row of the matrix or listed `unreachable`, never absent from both. Before that the Bolt `ROUTE` table silently dropped every joined pod and
`/api/v1/cluster` reported it without an `httpAddress`, although the leader replicated to it and had learnt its address.

`getDeclaredPeers()` is the newest of those (#7136): `RaftClusterStatusExporter` reconciles the declared list against the committed membership itself, to decide which declared peers are still *pending a join* rather than *removed*. It reads the committed side through `getCommittedPeersOrNull()`, not `getLivePeers()` - the latter substitutes the declared list when the division is unreadable, and folding that fallback into the "have I ever seen this peer committed" record would mark every declared peer as once-committed and silence the convergence note for good. A caller that must not mistake the declared list for a committed membership reads `getCommittedPeersOrNull()` and treats `null` as "no information this tick".

**A precondition of a membership change reads the committed configuration too, whatever class it lives in (#10937).** `RaftHAServer.addPeer` runs its duplicate-address refusal (#7515) and its reachability probe (#7514) against `RaftClusterManager.readCommittedConfiguration`, the bounded read the compare-and-set is built from, not `getLivePeers()`: in the window where the division is unreadable the declared list makes a declared peer that is not a member read as one, and both checks skip it.

## A peer's HTTP address is LEARNT, and the capability round is what writes it

Since #9255 `RaftHAServer.httpAddresses` is not only what the server list, `connect cluster` and the #8689 seed wrote:
every capability round records the address each peer answered on under its own id, and a peer that does not answer
where this node resolves it is asked on candidates (`PeerHttpAddressCandidates`) - the port it pushes in its own
capability request body, and the addresses other members relay in their reply (`peerHttpAddresses`). An entry equal to
this node's own server-list declaration is never replaced; nothing writes a `raftPort + offset` guess at admission any
more.

The consequence for tests: a test that injects a wrong or missing address into the live map (`getHttpAddresses()`) to
simulate a misconfigured node now races the capability monitor, which heals it within a round or two. Pause it for the
window - `raft.stopCapabilityMonitor()` before the mutation, `raft.startCapabilityMonitor()` in the `finally` - as
`Issue6191FollowerForwardLoopIT`, `VerifyFanOutGuardIT` and `Issue6267AmbiguousAddressVisibilityIT` do. The
fixture's server list declares placeholder HTTP ports (`2480 + i`), so an entry patched to a different bound port is not
"in force" and can be learnt over.

## A targeted leadership transfer deposes the leader even when the target cannot win (#15637)

Ratis sends the target `StartLeaderElection`, the target raises its term, and the first reply carrying that term makes the old leader a follower. If the target then collects no majority, nothing gives the leadership back: the cluster waits on election timers, and a target that receives but cannot send keeps answering the other candidates with its higher term, which fails their elections too. Two things keep a transfer away from such a target:

- **A named target is screened like a picked one.** `RaftHAServer.transferLeadership(String, long)` (the HTTP endpoint with a `peerId`, the Java API, `stepDown()`, the wedged-follower escalation, the bootstrap election) goes through `RaftClusterManager.transferLeadershipToNamedPeer`, which waits up to 3 s for the target to be in `followerContactPeers()` and otherwise throws `LeadershipTransferTargetUnreachableException` (HTTP 503) with nothing sent. The unscreened `RaftClusterManager.transferLeadership(String, long)` is for the candidate loop of the no-target `transferLeadership(long, boolean)`, whose peers `selectStepDownTargets` screened: that loop, not the named path, is what `/cluster/leave`, the shutdown hand-off and a leader replacing a database use.
- **A node that does not lead rebuilds its channel to a peer whose address was replaced** (`StalePeerChannelDetector`, from the health tick). A follower uses its outbound Raft channels only to ask for votes, so nothing else notices that they point at the old address of every pod a rolling restart recreated after it. The leader's view of the target says nothing about this: it is the target's outbound side. The detector follows the JVM's name cache, so a transfer sent within that TTL of the restart can still meet a stale channel. The 503 above does not cover that window: the screen asks whether the leader reaches the target, so it passes, the transfer is sent and it can still cost the cluster its leader until the election timers settle it.

## Anything that commits must hold the WRAPPED database instance, not the inner one

`LocalDatabase.commit()` writes pages locally. `RaftReplicatedDatabase.commit()` proposes them to Raft and *then* writes them. Code holding the wrong one of the two commits successfully, applies its pages on the leader, and replicates nothing. Followers trail by exactly those page versions, and the next replicated entry touching one of them fails its version check - `WALVersionGapException`, database marked diverged, snapshot resync, and the entry after it breaks the same way. Nothing throws at the point of the mistake, so the symptom always surfaces somewhere else.

`getWrappedDatabaseInstance()` returns the Raft wrapper under HA and the instance itself off it, so resolving it is always correct and never costs anything.

This was #5492. `SQLQueryEngine` handed statements the raw instance, so `CommandContext.getDatabase()` was the inner `LocalDatabase`, and every statement that commits mid-execution bypassed replication: `TRUNCATE TYPE`/`BUCKET` batching every `TRUNCATE_BATCH_SIZE` (default **1000**) records, `REBUILD INDEX`, `BatchStep`. `SQLScriptQueryEngine` had always resolved the wrapper before running the *same statement classes*, which is why an identical `TRUNCATE` replicated under `sqlscript` and not under `sql`.

Two things about how it hid, both worth generalizing:

- **A default-sized threshold can look like a heisenbug.** It reproduced only above 1000 records in one statement, so every in-process attempt (180 to 450 records) saw a clean cluster and the failure was written off as needing container-level concurrency. If a replication bug reproduces in containers and not in process, compare the *sizes* before theorizing about timing.
- **A materialized view was the trigger only because it truncates constantly.** `MaterializedViewRefresher` truncates and rebuilds its backing type on every source commit, so a view over 1000+ rows crossed the boundary on every refresh. The view was the amplifier, not the defect - `TRUNCATE TYPE` over 1000 records through `/api/v1/command` with `language=sql` was enough on its own.

Since #6220 `TRUNCATE` only batches when **it** owns the transaction - when none was active as it started. Inside a caller's transaction it commits nothing at all, because committing through a caller silently breaks that caller's `ROLLBACK`. So the shape that reproduces #5492 is now `command("sql", "TRUNCATE ...")` with **no** enclosing transaction; wrapping it in one, which `Issue5492TruncateBatchNotReplicatedIT` used to do, leaves nothing mid-execution to commit and the test passes for the wrong reason. `REBUILD INDEX` and `BatchStep` still commit unconditionally.

When adding any code path that commits, ask which instance it holds. `Issue5492TruncateBatchNotReplicatedIT` guards the statement path; it asserts the WAL gap counter *before* querying the follower, because the resync reinstalls the follower's database and a stale handle then throws `DatabaseIsClosed`, which reads like infrastructure noise rather than divergence.

## The callbacks a leader commit owes run AFTER its recording-session gate and its locks, never inside them (#12251)

A callback of a transaction (`addAfterCommitCallback`, `addAfterCompletionCallbackIfAbsent`: the refresh of a continuous aggregate or a materialized view) is work of its own, with a transaction and a commit of its own, and that commit waits at the recording-session gate (`passRecordingSessionGate`) for any schema session in progress. The session waits for the leader commits counted at the gate (`awaitCommitsPastRecordingSessionGate`, #12098) and then for the database WRITE lock. A callback run while its commit is still counted, or while it holds a read lock, is therefore waited for by the very session it waits for, and both give up at `arcadedb.ha.quorumTimeout` (10 s), every writer behind them with them. A TIMESERIES insert into a type with a continuous aggregate hits it on every out-of-order sample (the append commits its own transaction, the statement's transaction owes the refresh), which is how it was found: 1.3 inserts/s against 185.6/s.

So a leader `commit()` calls `TransactionContext.deferCallbacks()` on its transaction, and every arm that concludes it (the read-only one, `completeCommit()`, `commit2ndPhase()`, a rollback of a refused commit) hands the callbacks back instead of running them; `commitCountedAtTheRecordingSessionGate` runs them once the commit has left the gate and every lock. `rollback()` and `rollbackAllNested()` do the same on the leader (`rollbackDeferringCallbacks`), since the engine's rollback runs the after-completion callbacks under the read lock; the HTTP handler ends a request that left a transaction open with the second. A new arm that concludes a transaction inside `commit()` inherits this for free; one that fires callbacks by itself does not, so do not call a callback from inside `executeInReadLock` or between the gate and its release.

Two things that are easy to get wrong:

- **The context of the transaction stays on the stack until its callbacks have run.** Off HA the callbacks run before the pop, so a nested commit's callback finds the concluded (inactive) context on top and its `database.transaction()` opens a transaction of its own. Popped first, the enclosing transaction is on top, the callback joins it, and the enclosing rollback takes back work whose own commit had returned. The tails therefore pop through `popEndedTransaction`, which leaves the pop to the commit while it defers, and the commit pops once, after the callbacks, only if its context is still on top.
- **A test of this must raise `HA_QUORUM_TIMEOUT` above the time it waits.** A session that gives up on the gate by timing out looks exactly like one that did not have to wait, and the stall is a timeout by construction: with the default 10 s a callback that waits 20 s for the schema change passes on the broken code. `Issue12251CommitCallbacksOutsideLocksTest` sets 60 s and waits 20 s.

## A follower creates the types a client's transaction needs THROUGH the leader, and re-bases the transaction (#10067)

Since #10040 a write sent to a follower inside a transaction the CLIENT opened (`TransactionContext.isClientManaged()`: Bolt/Postgres `BEGIN`, an HTTP session) runs there instead of being forwarded. An openCypher `CREATE`/`MERGE` of a label with no type yet is not DDL to the analyzer: it creates the type while it executes, a schema change a follower cannot make. `TypeBuilder.create()` therefore asks `DatabaseInternal.createMissingTypeOnTheLeader` BEFORE it takes the schema write lock (the follower has to apply the leader's schema entry before the statement goes on, and that apply needs the same lock), and `RaftReplicatedDatabase` forwards the idempotent `CREATE ... TYPE` the builder renders (`TypeBuilder.toSQL()`). The DATA write stays in the client's transaction. Outside a client transaction the refusal of a schema change stands.

Two things that are easy to get wrong:

- **The forward is the node's own command, not the client's request** (`forwardCommandToLeaderViaRaft(..., clientRequest=false, ...)`): it must not release the statement's admission slot, take a forward ordinal, relay the client's idempotency key or register a termination relay - the statement carries on here afterwards.
- **The transaction was stamped with the applied index at `begin()` (#8686), and the leader refuses an entry prepared before a schema change it has applied.** A transaction that has written nothing is simply re-stamped (`stampReplicationBase`) at the position that includes the type. One that has written is re-stamped too, but only when the type was the ONLY schema change since it was prepared and THIS command made it: `lastSchemaChangeIndexOf(db) <= preparedAt` before the request, the leader's answer row says `created=true` (a type that was there already was made by an entry this replica had not applied, which may be a script that changed more than the type), and `ArcadeStateMachine.schemaChangesAppliedBetween(db, appliedBeforeTheRequest, appliedNow) == 1` over the retained history, where a history too short to vouch for the stretch counts as more than one. All of it is `RaftReplicatedDatabase.transactionStaysValidPastTheType`. An additive new type changes nothing a record already saved depended on, which is the one thing the leader's check cannot tell from a change to a type the transaction wrote to. Anything else (somebody else's DDL) fails the statement at once with a retryable `ConcurrentModificationException` instead of at the commit; the type exists by then, so the retry goes through. Do not widen the re-base beyond that without changing the leader's check itself.

The `== 1` rests on one invariant of the engine, not of this module: **creating a type is ONE outermost schema frame, so one `SCHEMA_ENTRY`, whatever it declares and whichever route makes it** (#10147 for the statement, #10537 for the rest). `CreateTypeAbstractStatement.executeDDL` runs the create, every super type link, the index of a UNIQUE edge type and the CUSTOM values inside one `schema.bulkChange`, with the async quiescence taken outside it (the quiescence waits for workers that need the write lock the frame holds). Before that a composite label (`A~B EXTENDS A, B`) was three entries and a UNIQUE edge four, so a client transaction that had already written was refused every first time it met a multi-label node, with a message blaming a schema change nobody made.

The statement is not the only route, and the frame is not installed in it alone: `TypeBuilder.create()` is the authority every other route goes through (the Java API, `getOrCreate*Type`, the statement itself), and it makes the type, its buckets, its super types and the UNIQUE edge's properties and index in one `recordFileChanges` frame, the same one that completes a type that exists but lacks buckets or super types. A refused constraint takes the type back like a refused super type link. `Labels.ensureCompositeType`, which every openCypher route to a label set reaches (`CREATE`, `MERGE`, `SET n:L`, `REMOVE`, `merge.node`), opens one `schema.bulkChange` around the labels it has to make and the composite, and ONLY when something is missing: the labels of almost every CREATE exist, and that path must not take the database write lock, nor ask for the right to change the schema, to find that out. A new route that creates, grows or links a type must keep the invariant: `TypeCreationTest.CreateTypeOneSchemaEntry` (the statement shapes) and `TypeCreationTest.TypeCreationOneSchemaEntry` (the builder, the label routes, the completion of an existing type and `ALTER TYPE ... WITH unique`) count the outermost frames (the same count Raft publishes) and the `LocalSchema.getVersion()` delta, and the IT above is parameterised over the label shapes.

What the follower checks of the type the leader made is its KIND and its SUPER TYPES, not its bucket count: a count the caller chose is rendered into the statement, one it did not choose is the leader's own `arcadedb.typeDefaultBuckets`, which a follower configured differently must not count against its own (that would send a type the leader just made back to a local schema change the follower cannot make). The statement is always `IF NOT EXISTS`, so two clients creating the same new label through two followers both end with the type; the leader's `created` row tells the two apart for the re-base above. `TypeBuilder.toSQL()` renders every field of the builder and `TypeCreationTest.TypeBuilderToSQL.everyFieldOfTheBuilderIsAccountedFor` fails when a field is added without being rendered.

The bookmark that says when the type is applied locally is the `X-ArcadeDB-Commit-Index` header of the leader's answer (its last applied index, at or past the schema entry): the follower waits for its own applied index to reach it, because a schema entry is recorded as a schema change BEFORE the applied index advances past it.

## A write a follower forwarded is durable on the leader: nothing may replay it (#12635)

`engine/CLAUDE.md` calls an INSERT safe to retry because the rollback takes the failed attempt back. A statement a follower forwards (`forwardCommandToLeaderViaRaft`) was committed by the LEADER, and no rollback here reaches it. Every request a follower serves runs inside a retry loop (`DatabaseAbstractHandler.executeInTransaction` -> `Database.transaction(..., arcadedb.txRetries)`), so any retryable failure after the forward - the classic one was the HTTP answer serializing the returned records from this node's copy before it had applied them, a miss that surfaces as a `ConcurrentModificationException` - ran the client's script on the leader again. `RaftHTTPGraphConcurrentIT` saw it as 402 edges for 400 scripts, on every node, and reported it as "missing" edges.

Two things hold it now: a forward that can write (DDL, or not idempotent) reports itself on every transaction stacked on the thread (`DatabaseContextTL.reportWriteCommittedByAnotherNode`; the innermost alone is popped by a nested commit before an enclosing loop looks), which every loop that consults `isPartiallyCommitted` reads as "do not replay"; and the forward returns only once this node has applied the leader's bookmark, whatever its role by then (lenient, like a follower's own commit), so the records are there to serialize. The mark is counted apart from local commits: `getCommitCount()` (the retry loops' witness) includes it, `getLocalCommitCount()` does not, because the async worker asks the latter whether its shared batch was published, and a forward publishes none of the local writes buffered there. A new retry loop must consult `isPartiallyCommitted`, and a new forward path must report itself the same way. The leader-side request-id deduplication (#8323) covers only a client that sends an id.

Stopping the retry LOOP is not enough: a failure that the error mapping (`AbstractServerHttpHandler.classifyError`) answers 503 because of a `NeedRetryException` or a `DatabaseIsReopeningException` is answered so, and a client that honours the 503 replays the write (#12889). Two places on a follower turned a committed forward into one while its own copy was replaced by a resync (an operator resync, a WAL gap, a bootstrap reinstall): the commit gates of `RaftReplicatedDatabase.commit()` (the #8363 directory-replacement gate and the #9411 closed-state-machine gate) refused the EMPTY transaction the HTTP handler holds around the forward, and whatever read this node's copy after the forward (the serialization of the rows, `getSchema()` of a database closed for reopen) raised the reopening refusal. The gates now exempt only that transaction (`commitsOnlyAWriteForwardedToTheLeader`: it carries the forwarded-write mark and `TransactionContext.hasChangedNothing()`), asked only once a refusal is about to be raised; an empty transaction that forwarded nothing, or one that also wrote, is refused as before, and so is one whose before-commit callback wrote during phase 1 (the replicate arm asks both gates again when phase 1 returns a payload for a transaction carrying the mark). For everything else `DatabaseAbstractHandler.execute` answers 200 with the leader's own body (`ForwardedRequestIdContext.takeCommittedWriteAnswer`), and only when that body can stand for the request: the route's body is one command (`commandForwardIsWholeRequest()`, so `POST /command` and nothing else), exactly one write was forwarded and answered, no forward of the request failed after it (`writeForwardStarted`/`writeForwardEnded`, which a retried first attempt does not trip) and no command ran on this node (`markExecutedLocally`). What is a refusal to retry is the error mapping's call, so a failure it answers otherwise (a security refusal wrapping a retryable one is a 403) keeps its answer. Anything else keeps the 503, because the leader's answer would then hide a write that never ran, or a local part of the request. The body is in the leader's rendering of the forwarded statement: the client's own only when that forward was the whole request with its key relayed, the default shape (`record`, default limit, no type hints) otherwise. A new forward path that can write must call `writeForwardStarted()`/`writeForwardEnded()` around the forward and `publishCommittedWriteAnswer` once the leader answered.

## Adding a field to a Raft log entry: use `writeExtensionSection`, never bare trailing bytes

A Raft log entry has no version field. The type byte is the whole envelope, and the decoder for each type reads exactly the fields it knows about. Anything left over is checked afterwards, and until #7138 that check was flat: for every type except `SCHEMA_ENTRY`, one trailing byte was a fatal `IllegalStateException`.

Fatal in the worst arm, too. `RaftLogEntryCodec.decode` runs *outside* `applyWithRetry`, so the throw was neither a `NeedRetryException` nor a `ReplicationException`, could not be quarantined per database, and landed in `applyTransaction`'s `catch (Throwable)` node-halt - which deliberately does not advance the applied index, so the node halted again on the same entry on every restart. A newer leader adding one field to, say, `DROP_DATABASE_ENTRY` would therefore have permanently halted every not-yet-upgraded peer: on a three-node rolling upgrade, two nodes down.

So: **append a new field with `RaftLogEntryCodec.writeExtensionSection(dos, payload)`**, after the type's own fields, and make its absence mean "the peer that wrote this predates the field". The frame is `[EXTENSION_MAGIC][length][payload]`, repeatable; a decoder skips every section it does not recognise. The magic is what keeps the corruption signal the old check existed for - a truncated entry does not carry it - which is why "just tolerate anything trailing", the thing `SCHEMA_ENTRY` does, was not the answer for the other five.

Two constraints that are easy to miss:

- **A version or length prefix on the envelope cannot fix this**, however much tidier it looks. No already-deployed decoder knows to look for one. The only change that helps an existing peer is one it can act on without being upgraded, which means tolerating what comes *after* what it understands.
- **Tolerating is not the same as emitting.** Peers older than the release carrying this still halt on an extension section. A new field may only be *written* once every peer in the supported upgrade range tolerates them; from that release on, adding one is safe by construction.

`SCHEMA_ENTRY` is **excluded**, not merely exempt, and the distinction matters: its optional sections are unframed and positional, so a decoder that has consumed the file maps reads whatever comes next as the #4382 WAL section's count. Append a frame to one and it is not skipped - the magic is read as that count and the entry is rejected as corrupt. Extend `SCHEMA_ENTRY` by adding another section to its own mechanism in `decodeSchemaEntry`, exactly as #5443 and #4416 did.

The same issue moved decode failures off the node-halt path: a `RaftLogEntryDecodeException` naming a database quarantines that one database and resyncs it, and only a failure with no database name still halts the node. An *unknown type* is a different failure and still halts - skipping a committed mutation nobody can read is a silent divergence (#4798).

## A new optional wire-format section needs a capability, not a setting

`SCHEMA_ENTRY` is the one entry type that can be extended with unframed trailing sections (see above), and #6989 used that to append a schema delta. That is safe to *read* on any build that has the decoder, and unsafe to *write* to any build that does not: a peer that predates the section stops decoding before it, sees an entry with an empty `schemaJson`, applies nothing, logs nothing, and diverges. The divergence surfaces much later, as a WAL version gap or a `checkDatabase`.

The first answer was a setting - `arcadedb.ha.schemaDelta`, off by default, with "upgrade every node first, then turn it on" in its javadoc. That is an operator instruction enforced by nothing, which is #7219.

**Do not add another one.** Since #7219 a node publishes what it can decode at `POST /api/v1/cluster/capabilities`, every node polls every peer in its Raft configuration every `PeerCapabilityRegistry.REFRESH_PERIOD_MS` (the leader alone until #7549 moved it onto every role), and an optional section is written only when every peer has answered that it understands it. To add a section:

1. add a token to `PeerCapabilities` (permanent spelling - renaming one makes every older peer read as incapable, which is safe but silently turns the feature off cluster-wide) and put it in `PeerCapabilities.LOCAL`;
2. gate the *emission* on the capability - but **pick the accessor by asking who can WRITE the section, not by
   what happens on a "no"**. `RaftHAServer.peersMissingCapability` reads the registry the background monitor
   fills, and is the right accessor for a section none but the leader ever emits - which is what
   `RaftReplicatedDatabase.schemaDeltaEnabled()` is. A section any node may emit reads
   `RaftHAServer.peersMissingCapabilityNow`, which consults that cache first and runs one bounded synchronous
   round when it is not already a full "yes".
   **The rule survived #7549 but its reason changed, so do not re-derive it from the old one.** Until then the
   monitor ran on the leader alone, so a follower's registry was empty by construction and the cached accessor
   was simply wrong there. Now every node fills its own, and a follower's answer is as good as a leader's once
   its first round has landed - but "once its first round has landed" is the whole of what is left: a node that
   has just started has an empty registry and would read every peer as incapable. So the accessor is still
   picked by who can WRITE the section, and the ask-now variant still exists, for a window rather than for a
   role;
3. leave decoding unconditional, so the upgrade stays a one-way ratchet - every node reads the section before any node writes one.

**The three optional TX_ENTRY sections are the one documented exception to "ask now" (#11196).** `tx-prepared-at-index`
(#8686), `tx-fulltext-corpus-deltas` (#10018) and `fixed-width-float-arrays` (#10856) are emitted by any node, since a
follower commits a client-managed transaction with its own registry (#10040), and they are asked on every commit, so the
synchronous round of `peersMissingCapabilityNow` is the wrong remedy there. They read `allPeersSupportOnceAsked`: a peer
`PeerCapabilityRegistry.neverAsked` (no answer, no failed probe, no refusal recorded) is a cold registry, not a "no", and
one single-flight round runs before the verdict; a peer that answered without the capability is a settled "no" and costs
nothing more. Treating the cold state as a "yes" is not an option, the cheap-failure rule below still holds. Do not move a
section onto the plain cached read because it degrades on a "no": that is the reading above.

**For the two FRAMED sections an unreachable peer is not a "no" (#12122).** `tx-prepared-at-index` and
`tx-fulltext-corpus-deltas` read `PeerCapabilityRegistry.peersMissingFramedSection` (through `allPeersSupportOnceAsked(cap,
true)`), which keeps the capabilities of a peer's last answer while it cannot be reached: otherwise one node's outage
switched the #8686 refusal and the BM25 deltas off on every other node (#12119). The hold survives an `UNREACHABLE` probe,
the TTL, and an `ADDRESS_REFUSED` dial for a peer the round still asks at a shared address (#7256); it ends on the peer's
next answer, a 404 (on its own address or the shared one it sits behind), a refused address with nowhere else to ask,
`retainOnly` and `clear()`. It is safe only because both sections are framed (#7138) and a downgrade below the framing
halts loudly. `fixed-width-float-arrays` is a record-level form, not framed, so it passes `false` and stays strict, as does
every other reader; do not widen the hold to anything that is not framed.

Step 2 is where #7559 came from, and it is worth being precise about why, because the obvious reading of the
paragraph below - "a degrading section may read the cache, only a refusing one must ask" - is the reading that
produced the bug. #7509 appends a compare-and-set precondition to a security entry, which degrades safely: no
precondition is the pre-#7509 behaviour. It still gated on the cached answer and was therefore correct on the
leader alone, and **any** node submits a security entry - the REST group and API-token routes do not forward,
nor do the openCypher `CREATE USER` / `ALTER USER` / `DROP USER` commands, which arrive through `SecurityManager`
on the engine side and have no exchange to forward. On a follower the registry named every peer as missing,
the precondition was dropped, and the feature was off wherever it was needed most. The inverse case is just as
real: a node demoted from leadership keeps its advertisements until they age out
(`PeerCapabilityRegistry.ADVERTISEMENT_TTL_MS`, 20 s), so a cache can also answer "all clear" about a cluster that
has since taken on an older node - and two nodes disagreeing about whether to write a section is a DIVERGENCE, not
a degradation. Uniformity of the verdict across nodes is the property, and only the ask-now accessor has it.

Three things about that mechanism that are easy to get wrong:

- **A 404 is the answer, not an error.** A peer running a build with no capability route replies 404, which `PeerCapabilityQuery` raises as an `IOException` exactly like an unreachable peer, and the refresh *forgets* that peer. Forgetting rather than keeping matters: the peer may have been replaced by an older build, and believing its last answer until the TTL expires would be believing it for a reason that has gone away. Every unknown - never probed, unreachable, unidentifiable, stale - is a "no", and the reason is kept beside it so `GET /api/v1/cluster` can report `capabilitiesUnknownReason` rather than leaving an absent `capabilities` field to mean two unrelated things (#7256). Since #8655 the reason carries a machine-readable kind (`PeerCapabilityRegistry.UnknownKind`, published as `capabilitiesUnknownKind`): a 404 is raised as `PeerCapabilityQuery.RouteMissingException` and recorded as `ROUTE_MISSING`, the one kind that is a property of the peer and so reads the same from every node. Studio on a follower gates on it; every other kind is that node's own view and gates nothing there.
- **It cannot ride the Raft log.** The obvious design, a `PEER_CAPABILITIES_ENTRY` every node applies, halts every not-yet-upgraded peer: an unrecognised type byte is a deliberate `triggerCriticalHalt()` in `ArcadeStateMachine.applyTransaction` (#4798), not a skip. HTTP is the module's other node-to-node transport for exactly this reason.
- **The answer is bound to the peer that gave it.** `PeerDialAddress` withholds an address that identifies no single peer, and `PeerCapabilityQuery.parse` independently refuses an advertisement whose `peerId` is not the peer being probed. On a cluster that declares no `http` ports, several peers derive onto one address (#6202, #6267), and crediting one peer's answer to another is how a capability gets believed for a node that never claimed it.

  That binding is also why the withheld address is dialled anyway. #7256: on such a cluster the probe never ran, so the negotiated feature was permanently unreachable there - it failed the safe way and said nothing. The capability probe is the one peer RPC that may dial an ambiguous address, because it is read-only and its reply names its own author: `refreshPeerCapabilities` asks each distinct withheld address ONCE (`PeerDialAddress.sharedEndpoint()`, `PeerCapabilityQuery.fetchFromSharedEndpoint`) and credits the answer to whichever *configured* peer actually answered - never to this node, never to a stranger, never to a peer that already answered for itself. Anything that acts on the peer it addressed - a resync, a verify, a forwarded write - must keep treating that refusal as a refusal.

  **A collapsed address that is *this node's own* still needs a candidate (#7332).** Two peers sharing a host that is not ours collapse onto an address one of them is really listening on, and that is the case #7256 recovers. Push the same shape to its limit - every node on ONE host, differing only by port - and the derived address is `<our host>:<our HTTP port>` for every peer, so `sharedEndpointOf` withheld it every time and the second pass never had an endpoint at all: the recovery was dead on the shape it was written for. `RaftHAServer.getPortOffsetPeerHttpAddress` supplies the only signal left, `localHttpPort + (peerRaftPort - localRaftPort)`, which names the peer's listener whenever the cluster moves both ports in step (`2424/2480`, `2425/2481`, ...) and names nothing when it does not. It is a guess, and it is confined to `sharedEndpoint()` for that reason - the second pass is the one caller that does not care who it addressed, only who answered.

The cost of getting it wrong is asymmetric and worth restating: withholding a section that a peer could actually have read costs one larger Raft entry. Writing one a peer cannot read costs a silent schema divergence. Every arm of `PeerCapabilityRegistry` is written to fail the cheap way.

### A new entry TYPE needs a capability too, and its "no" is a refusal

The three steps above describe an optional *section*. A new `RaftLogEntryType` is the same negotiation with one
difference that changes what step 2 can do: an unknown section is invisible to an old peer, while an unknown type
byte is a deliberate `triggerCriticalHalt()` (#4798). There is nothing to degrade to. `SCHEMA_ENTRY` can ship the
whole document instead of a delta; a `SECURITY_GROUPS_ENTRY` either is written, and halts the peer, or is not
written and the operation is refused.

So #7511 gates the two types #7373 added - `SECURITY_GROUPS_ENTRY` (7) and `SECURITY_API_TOKENS_ENTRY` (8) - and
refuses: `ClusterCapabilityNotReadyException`, HTTP 409 / gRPC `FAILED_PRECONDITION`, naming the peer and the
reason its answer is missing. `SecurityEntryCapabilityGate.capabilityFor` is an exhaustive `switch` over
`RaftLogEntryType` with no `default`, so **adding a ninth constant does not compile** until you decide whether it
needs a token. That is the mechanism, not a reminder.

Two things that are specific to a refusal and do not apply to a withheld section:

- **It must not read a cache that has not been filled yet.** The background capability monitor ran on the LEADER
  only until #7549, because #7219's only consumer was leader-side. A refusal is not: the group and API-token REST
  routes do not forward, so `ServerSecurity.saveGroupClusterWide` runs on whichever node the client hit and
  submits through a Raft client that routes to the leader. `peersMissingCapability` alone therefore refused every
  group change ever made on a FOLLOWER, on a healthy single-version cluster - which is #7559. #7549 has since put
  the monitor on every node, so that is now a cold-start window rather than a permanent property of the role, and
  the remedy is unchanged: gate on **`peersMissingCapabilityNow`**, which reads the cache first and runs one
  synchronous round only when that is not already a full "yes".
- **Strictness costs availability, so it needs an escape hatch.** "Every unknown is a no" turns an unreachable node
  into a refusal, and for `SECURITY_API_TOKENS_ENTRY` that includes a REVOCATION during an incident.
  `arcadedb.ha.securityEntryCapabilityGate` (default true) is how an operator who knows the unreachable node
  understands the entry submits anyway; the refusal message names it. Do not remove it in the name of safety -
  without it the only way past a down node is to remove it from the cluster.
  The escape hatch is per operation, not a pattern to copy by reflex: the `schema-file-renames` refusal of
  `ALTER TYPE ... NAME` (#9762) deliberately has none (#9891). A rename is not urgent the way a revocation is, so a
  down peer refusing it costs a wait rather than an incident, and the refusal says there is no override. Decide per
  refusal whether its operation can wait for the peer; do not reuse `securityEntryCapabilityGate` for a non-security
  entry. `SecurityEntryCapabilityGate.isOverridable` enforces it: only the two security entry types honour the
  setting, and `DATABASE_CONFIGURATION_ENTRY` (ALTER DATABASE) is refused whatever it says (#11195).

**A capability can guard CONTENT of an entry the peer decodes fine.** `fine-grained-privileges` is not about bytes: a build that
predates the `privileges` array of a group's `types.<T>` entry (and of an API token's `permissions.types.<T>`) decodes the document
and enforces the `access` arrays only, so one node would show a user what the others hide. `SecurityEntryCapabilityGate.requireEveryPeerCanEnforcePrivileges`
refuses a write that INTRODUCES a privilege (one the document in force, `RaftHAPlugin.groupsInForce` / `apiTokensInForce`, does not
already hold at the same place, matched one rule at a time by the keys down to its `privileges` array, a token by its `tokenHash`, and by
its content, so a rule moved to another type, group or token is new there and a rule dropped from an array is a removal) while any peer
lacks the token. It is asked with
`peersMissingCapabilityNow` like the entry-type gate and has **no override**: `arcadedb.ha.securityEntryCapabilityGate` is for a peer that
cannot be probed, and what it would unlock here is a silent loosening of access, not a halt.

Two decisions in it that a later change must not undo:

- **It gates what a write BRINGS, not the document it travels in.** The documents replicate whole, so a gate on "the document carries a
  privilege" refused a token revocation, the one operation the escape hatch above exists for, as soon as any token held a rule. A write that
  brings none (a revocation, a group deletion, a removed privilege, an unrelated edit, a narrower `access` array) leaves a peer that
  ignores privileges exactly as it was, and is never refused; so urgent tightening never waits for a peer. Introducing a rule waits for
  the peer, as `ALTER TYPE ... NAME` does. The seed (no fingerprint) is compared with an empty document: it gives everything to a peer
  that has nothing.
- **It reads the strict `peersMissingCapabilityNow`, not `peersMissingFramedSection`.** The hold of a peer's last answer through an
  outage is safe for a framed section, where a build that no longer knows it halts. `PeerCapabilityRegistry.peersMissingFramedSection`
  says the security entry types keep the strict read, and so does this: a peer replaced by an older build while it was down would
  enforce less without a sound. `peersWithholdingSecurityEntries` names these peers for the seed while this node's own documents carry
  a privilege. The same applies to any future setting whose absence on a peer makes it enforce LESS than the others.

### Negotiation governs what is written next, never what is already committed

This is the boundary of the mechanism, and it is a **downgrade boundary rather than a code one** (#7255). The Raft log is durable: a delta entry committed while every peer was capable stays in it. A node restarted onto a build that predates #7211 replays it through the old `applySchemaEntry`, sees an empty `schemaJson`, applies nothing, logs nothing, and diverges - exactly the failure #6989 and #7219 exist to prevent, arriving from the one direction neither can reach. A node *joining* on an older build installs a snapshot rather than replaying the whole log, so its exposure is narrower: only the entries committed between that snapshot and the leader's next capability round.

Nothing in the tree can catch it, and it is worth being precise about why, because every proposal for catching it founders on the same fact. Any receiver-side check - the trailing-bytes refusal #7219 added to `decodeSchemaEntry`, a schema fingerprint on the entry, a boot-time refusal to start on a log carrying shapes this build cannot read - lives in a build that HAS the decoder. The node in trouble is the one that does not, and it will not run a check that shipped after it.

**So the rule is operational: a cluster whose Raft log has ever carried a schema-delta entry cannot be rolled back past #7211.** A node that must go back that far is rebuilt from a snapshot (its databases reinstalled from a current leader, its Raft storage discarded) rather than restarted on its retained log. The same reasoning covers every optional section added after this one, which is the general form worth remembering: **the capability ratchet makes an upgrade safe and says nothing about a downgrade.**

## A snapshot restore that fails part way must not depend on the filesystem's listing order (#10426)

`Files.newDirectoryStream` lists a directory in whatever order the filesystem keeps: APFS sorts it, ext4 (hashed), overlayfs and tmpfs do not. `RestoreAndBackupProtectionTest.RetainedBackupNotDestroyed` was green on every macOS laptop and red on every Linux runner for a week because `restoreBackup` moved the entries back in listing order and the test failed the restore on `bucket`: on macOS `bucket` came before `schema.json`, on Linux after, so `schema.json` had already left `.snapshot-backup`.

So `restoreBackup` moves the schema files LAST (`schema.prev.json`, then `schema.json`), whatever the listing says: a restore that cannot finish leaves the backup holding the file that makes it a database, and never leaves a live directory that `looksLikeADatabaseDirectory` accepts while entries are still in the backup. A test of a failing restore asserts the order off `SnapshotInstaller.swapProgressForTesting` (`RESTORING:<name>`), not off what a directory listing happens to give on the machine that wrote it (`RestoreAndBackupProtectionTest.RestoreBackupOrder`). The same hazard is in any new code that moves or deletes the entries of a directory one at a time and can fail between two of them.

The refusal message for a retained backup that could not be reconciled sends the operator to the restart-time recovery and tells them to delete nothing by hand. Do not put a "delete the entries that are not in `.snapshot-backup`" step back: after a failure during `BACKING_UP` a live entry absent from the backup can be an original the install never moved into it, and after a partial restore it can be an entry already moved back, so the name does not say which it is.
