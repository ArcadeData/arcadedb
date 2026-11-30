# LSM_VECTOR delta segments (#13954)

## Intent

Under sustained writes an `LSM_VECTOR` index buffers every vector written since the last graph build in `deltaVectors`, and the
buffer only empties when a full rebuild publishes. A full rebuild is from scratch and its cost grows with the corpus, so under a
write rate that outruns it the buffer grows without bound. Two costs grow with it, and today one is traded for the other:

- **Memory.** Each entry holds its vector on the heap (`dimensions * 4` bytes, 3 KB at 768) until
  `arcadedb.vectorIndex.deltaCacheSize` (#7357), then 32 bytes plus list overhead. The soak (#13737) showed the floor still
  climbing.
- **Search latency.** Every query brute-force scans the whole buffer (`mergeWithDeltaScan`). Past the cache cap the scan reads each
  payload back from the pages, so capping memory makes search slower still. `maxDeltaScanRatio` bounds this only by asking for a
  full rebuild, which is the slow thing that let the buffer grow.

The goal is to bound both at once, independent of how long the full rebuild takes.

## Goals

- The delta buffer never holds more than `segmentSize` entries in steady state, whatever the write rate and corpus size.
- A query's delta work is bounded: at most `segmentSize` brute-force scores plus one graph search per segment, segments bounded
  by `maxSegments`.
- The heap cost of vectors drained from the buffer is zero: they live in files on disk, read through the OS page cache.
- Recall stays within an agreed margin of a single fully rebuilt graph (see Acceptance).
- Restart loads segments instead of rebuilding the buffer from the gap.

## Non-goals

- Making the main graph mutable or incremental (approach B below).
- Replacing the full rebuild. It stays the only way the main graph changes and becomes the step that absorbs segments.
- Product quantization or binary quantization inside segments. Segments are searched at full precision.
- Changing the delta buffer for an index that never reaches `segmentSize` between rebuilds: small indexes behave as today.

## Anti-goals

- A segment build that waits behind a full rebuild. Segments exist to drain the buffer while a rebuild runs, so they must not take
  `REBUILD_SEMAPHORE` or `graphBuildLock`.
- Shipping segment files between HA nodes, or flagging two replicas as divergent because their segments differ.
- Duplicate results: a vector must be answered by exactly one of main graph, segment, or buffer.
- Engine work on `ForkJoinPool.commonPool()` (see the `engine-concurrency` skill).

## Approaches

| | How | Memory | Search | Cost |
|---|---|---|---|---|
| A. Second mutable graph | One JVector graph over the buffer, inserted into as vectors arrive, searched alongside the main graph | Still unbounded until a full rebuild, plus neighbor lists | Bounded | Small |
| B. Mutable main graph | Never `cleanup()` the published graph, append ordinals with a reverse map, PQ-encode new vectors incrementally | Whole main graph always on the heap, worse than today for reopened, demoted and `storeVectorsInGraph` indexes | Best | Large: ordinals, PQ, persistence, the #12380 and #7260 swaps |
| **C. Segments (chosen)** | When the buffer reaches `segmentSize`, build a small immutable graph from it, write it to disk, drain those entries | Bounded | Bounded | Medium |

C was chosen because it is the only one that bounds both costs, it reuses the graph builder, the on-disk writer and the live-set
filter, and it is the LSM shape the index is named after. A and B each improve one cost at the expense of the other, because they
keep drained vectors on the heap.

## Design

### Segment

A segment is an immutable on-disk JVector graph over a set of vector ids drained from the buffer, with:

- its own `ordinalToVectorId` (sorted `int[]`, binary search for the reverse, same convention as the main graph), kept in a small
  side file `<index base>.<segment number>.vecsegord` so it can be rewritten without rewriting the graph;
- vectors stored inline in the graph file (the `storeVectorsInGraph` writer), so a segment search reads nothing from the bucket
  pages;
- a header with format version, index identity, dimension, similarity, vector count, min and max vector id, and a checksum of
  the id array.

Files are named `<index base>.<segment number>.vecseg`, numbered from a counter in the manifest. They are plain files written to
`.tmp` and renamed, like `.vecordmap` and `.vecpq`, never registered page components.

### Segment list

The live segments (number, count, min/max id, checksum) and the segment counter are kept in their own node-local JSON file,
`<index base>.vecsegs`, written to `.tmp` and renamed. *Builder-check call:* not in the `.vecgraphfp` manifest, for two reasons.
That manifest vouches for a persisted main graph and is written only when one is, while segments can exist before the first main
graph (an index under heavy initial ingest reaches `segmentSize` before its lazy first build). And adding to it would mean either a
`FORMAT_VERSION` bump, which `read()` turns into a full rebuild on downgrade (`LSMVectorIndexGraphManifest.java:369-376`,
`:435-440`), or more additive keys. A build that predates this feature ignores `.vecsegs` and rebuilds its buffer from the gap,
which is correct. The `.vecgraphfp` manifest is unchanged.

### Cutting a segment

Triggered from the write path (where `deltaVectors` grows) when the buffer reaches `segmentSize`, at most one cut in flight per
index:

1. Under `lock.readLock()`, snapshot the first `segmentSize` buffer entries (ids and RIDs; payloads where cached).
2. Off-lock, on a dedicated pool, build the graph (`GraphIndexBuilder`, `cleanup()`), reading payloads not cached from the pages,
   and write the segment file. Removed vectors among the snapshot are included and filtered at search time like the main graph's.
3. Under `lock.writeLock()`: add the segment to the published segment list, remove exactly the snapshotted entries from the buffer
   (by vector id; entries appended meanwhile stay), persist `.vecsegs`.

A crash between 2 and 3 leaves an orphan `.vecseg` that open deletes. A crash after 3 is covered because `.vecsegs` is written
last. Segments may be cut before any main graph exists.

### Pool

Segment builds run on a new dedicated, bounded pool for the whole JVM (small, default 1-2 threads), registered per the
`engine-concurrency` checklist (sizing, saturation policy, Micrometer metrics). They do not take `REBUILD_SEMAPHORE` or
`graphBuildLock`. If the pool is saturated, the cut is skipped and retried on the next write; the buffer temporarily exceeds
`segmentSize`, and the existing `maxDeltaScanRatio` trigger is the backstop.

### Merging segments

When the segment count exceeds `maxSegments`, the smallest segments are merged into one, built from their vectors on the same pool
(cost proportional to the merged segments, not the corpus). The full rebuild is not triggered by segment count.

### Interplay with the full rebuild

*Builder-check call:* "covered by the main graph" means "present in the main graph's `ordinalToVectorId`", not "below
`deltaSnapshotId`". The snapshot cutoff is wrong twice over: a build can miss live ids below the snapshot (the Raft commit-window
case kept by the publish trim, `LSMVectorIndex.java:4888-4891`), and `deltaSnapshotId` is not persisted, so the rule could not be
applied after a reopen. The ordinal map is persisted (`.vecordmap`), so this rule holds across restarts. Ids the build left
unreachable are re-queued into the buffer as today (`:4819-4835`) and count as covered for segments.

At publish, under the write lock as today, each segment is classified against the new map:

- every id covered: the segment is dropped, its files deleted after the publish;
- some ids covered: the segment stays, and its search skips covered ids (one binary search per candidate in the main map);
- the buffer drain keeps its current rule.

Results are deduplicated by RID, as `mergeWithDeltaScan` already does (`RidHashSet seenRIDs`). Superseded vector ids of a
re-embedded record are removed by the live-set filter on vector id, not by deduplication: that filter is the correctness
guarantee, deduplication only keeps one row per record.

### Search

Every path that calls `mergeWithDeltaScan` today (plain, filtered allow-list, grouped top-up, overlay, approximate, hybrid) also
searches each published segment with the same `k`, the same allow-list filter (by RID) and the same live-set filter (by vector id),
and merges by score. The segment list is published as an immutable array read once per query, under the same `lock.readLock()` the
query already holds. Segment searchers are pooled like `GraphSearcherPool`, keyed by segment.

### Open

At open: load `.vecsegs`, check each listed segment (file present, header matches, checksum matches), drop the invalid ones,
delete unlisted `.vecseg` files. The gap rebuild then puts into the buffer only the live vectors covered by neither the main graph
nor a valid segment (a valid segment's ids already covered by the main graph are skipped as at publish).

### HA

- `.vecseg`, `.vecsegord` and `.vecsegs` are added to `NodeLocalFiles.isVectorGraphFileName`, so replica comparison ignores them.
- Snapshots and backups never carry it (plain file, not a registered component).
- A follower installed from a snapshot opens with no segments, so its gap goes to the buffer and it cuts its own segments.
- Each node cuts at its own moments, so top-k can differ slightly between nodes, as it already can for the main graph.

### Compaction

A vector index compaction renumbers every live vector id into a dense range (`LSMVectorIndex.java:1020`, issue #5870) and remaps
the buffer in place. Segments are remapped with the same old-to-new mapping (decided with the maintainer, over dropping all segments
back into the buffer or refusing compaction while segments exist):

- under the same lock the compaction holds for the buffer remap, each segment's `ordinalToVectorId` is mapped in place: the graph
  file is untouched, only the id each ordinal names changes. Ids no longer live map to a tombstone the search skips;
- each `.vecsegord` and `.vecsegs` is rewritten to `.tmp` and renamed, `.vecsegs` last;
- a crash in between leaves a segment whose id checksum no longer matches `.vecsegs`: open drops it and its vectors return to the
  buffer through the gap, as for any invalid segment;
- segment file names must not depend on anything the compaction renames: they follow the index's file identity the same way the
  existing `.vecordmap` and `.vecpq` files do through the compaction rename.

The renumber is monotonic, confirmed against the code: ids are reissued "densely from 0, in ascending old-id order"
(`LSMVectorIndex.java:867`), and `renumberResidentIds` maps an old id to its position in the ascending old live set (`:1171-1212`).
So a segment's id array stays sorted and its reverse binary search keeps working; the remap asserts it.

### Rebuild triggers

*Builder-check call:* `maxDeltaScanRatio` keeps measuring the buffer only, which is right: segment searches are graph walks, not
linear scans, and are bounded by `maxSegments`. The full rebuild stays triggered by the existing mutation counts
(`mutationsBeforeRebuild`, `rebuildGraphRatio`), which already count every write whether it ends in the buffer or a segment, so
segments do not hide writes from the rebuild. A merge that picks the smallest segments costs at most the writes since the last
rebuild, which is what a rebuild falling behind already implies.

### Configuration

- `arcadedb.vectorIndex.segmentSize` (DATABASE scope): buffer entries that trigger a cut. Default 20,000. 0 disables segments
  (today's behavior).
- `arcadedb.vectorIndex.maxSegments` (DATABASE scope): segment count that triggers a merge. Default 8.

### Observability

Per index: segment count, vectors in segments, buffer size, segment cuts, merges, cut duration, skipped cuts. On the existing
`LSMVectorIndexMetrics` and the index's JSON stats.

## Acceptance

- **Bounded buffer:** a steady ingest of 10x `segmentSize` with full rebuilds disabled keeps the buffer at or below `segmentSize`
  plus one cut in flight, and heap held by the index's buffer bounded.
- **Recall:** at 100k vectors and 8 segments, recall@10 against brute force is within 0.02 of a single fully rebuilt graph on the
  same data, for each similarity function.
- **No duplicates, no misses:** a full rebuild racing segment cuts (test hook between rebuild snapshot and publish) returns every
  live record exactly once, including a live id the build missed below its snapshot and an id it left unreachable.
- **Deletes and re-embeds:** a deleted or re-embedded vector inside a segment is never returned.
- **Reopen:** reopen loads segments without putting their vectors back in the buffer. Crash cases: an orphan `.vecseg` is
  deleted; a missing or corrupt listed segment puts its vectors back via the gap.
- **Compaction:** a compaction with segments present returns the same top-k before and after; a crash injected between the
  `.vecsegord` and `.vecsegs` rewrites drops only the affected segment and loses no vector.
- **HA:** a follower installed from a snapshot while the leader has segments returns complete results and has no `.vecseg` from
  the leader.
- **Existing suites stay green:** delta budget (`VectorDeltaScanTest`), recall (`VectorSearchCorrectnessTest`,
  `ProductQuantizationTest`, `BinaryQuantizedSearchTest`), rebuild and concurrency
  (`LSMVectorIndexConcurrentRebuildVisibilityTest`, `Issue13262*`), persistence (`VectorGraphStalenessTest`,
  `PersistedGraphSurvivesReopenAfterChurnTest`), PQ (`PqCodesStaleForRebuiltGraphTest`), HA
  (`VectorIndexFollowerReplicationHATest`).
- **Soak:** the bench soak's heap floor slope (#13737) drops under its 0.05/h threshold on both variants.

## Left to the builder

- Exact segment file layout and how the existing on-disk writer is reused for it.
- Which existing classes hold the segment list and the cut logic (a new `LSMVectorIndexSegments` class is expected rather than
  growing `LSMVectorIndex`).
- Which smallest segments a merge picks, as long as it bounds the count.
- Searcher pooling details for segments.
- Test class names and how the HA test reuses `BaseRaftHATest`.
