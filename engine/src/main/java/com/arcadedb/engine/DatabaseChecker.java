/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.engine;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.BaseDocument;
import com.arcadedb.database.Binary;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Document;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.OutsideCallerTransaction;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.engine.timeseries.TimeSeriesIntegrity;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.GraphDatabaseChecker;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.columnar.ColumnarSchemaEvent;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.InPlaceIndexRebuild;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.LocalEdgeType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.UnavailableIndex;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.CollectionUtils;
import com.arcadedb.utility.LongHashSet;
import com.arcadedb.utility.ProgressCallback;

import java.io.IOException;
import java.util.*;
import java.util.logging.Level;
import java.util.stream.Collectors;

public class DatabaseChecker {
  // Matches RebuildIndexStatement.MAX_ATTEMPTS: the lock-contention retry bound for the index-rebuild file lock.
  private static final int          LOCK_MAX_ATTEMPTS = 5;
  // Matches RebuildIndexStatement.POST_DROP_ATTEMPT_MULTIPLIER (#6040): once an attempt's dropIndex() has actually
  // committed, exhausting the retry budget leaves the index missing rather than merely unrebuilt, so that state
  // gets a larger budget than a plain lock-acquisition timeout, where nothing was touched and giving up simply
  // leaves the index exactly as it was.
  private static final int          LOCK_POST_DROP_ATTEMPT_MULTIPLIER = 4;
  /**
   * How many unreferenced files the single log line about them names (issue #6143). A node that leaked files can
   * hold any number of them and an unbounded log line helps nobody; the full list is always in the
   * {@code unreferencedFiles} result key.
   */
  private static final int          LOGGED_UNREFERENCED_FILES = 20;
  private final DatabaseInternal    database;
  // the type indexes checkIndexes() found lacking the bucket index of some bucket of their type
  private final List<TypeIndex>     incompleteTypeIndexes = new ArrayList<>();
  // Issue #16253: the indexes of which no bucket index is left, the first page of every file being lost: only definitions
  private final List<UnavailableIndex> unavailableIndexes = new ArrayList<>();
  private       int                 verboseLevel = 1;
  private       boolean             fix          = false;
  private       boolean             compress     = false;
  /** #6360: see {@link #setDeep(boolean)}. */
  private       boolean             deep         = false;
  /** #6090: see {@link #setDeleteOrphanEdgeRecords(boolean)} for why this is not part of {@link #fix}. */
  private       boolean             deleteOrphanEdgeRecords = false;
  /** #6189: see {@link #setReclaimUnreferencedFiles(boolean)} for why this is not part of {@link #fix} either. */
  private       boolean             reclaimUnreferencedFiles = false;
  /** #7952: see {@link #setDeleteInvalidRecords(boolean)} for why this is not part of {@link #fix} either. */
  private       boolean             deleteInvalidRecords = false;
  /**
   * The bound in force for this checker. A package-private seam, on the same pattern as
   * {@code CheckDatabaseStatement.createChecker}: the multi-pass loop it drives cannot otherwise be proved without
   * a test that writes a million invalid records, and a loop nothing exercises is a loop nobody knows terminates.
   * Never set outside a test.
   */
  private int invalidRecordsPerRepairPass = INVALID_RECORDS_PER_REPAIR_PASS;
  private       Set<Object>         buckets      = Collections.emptySet();
  private       Set<String>         types        = Collections.emptySet();
  /**
   * #5680: {@code CHECK DATABASE RECORD} scope - visit only these records instead of scanning whole types. The
   * cheap repair for "one vertex's edge chain is broken", which the strict {@code GraphEngine.deleteVertex}
   * points operators at: its cost is the listed records plus, in fix mode, the edge scan a rebuild needs - ONE
   * per distinct vertex TYPE named, since {@code reconnectEdges} runs inside each per-type {@code checkVertices}
   * call. Naming ten vertices of one type costs one sweep; naming one vertex of each of three types costs three.
   */
  private       Set<RID>            records      = Collections.emptySet();
  /**
   * How many records one repair PASS over a bucket takes out before the next pass goes back for more (issue #7952,
   * PR review).
   * <p>
   * This is a memory bound, not a transaction bound - {@link RepairTransaction} owns the second and measures it in
   * dirtied pages, which is what a WAL (and under HA a Raft) entry is actually made of. What this bounds is the list
   * of pending removals a pass may hold: at 8 bytes per entry, 1M is 8MB, and a bucket with more violations than
   * that simply gets another pass rather than a bigger array.
   * <p>
   * Deliberately NOT small. Every pass past the first costs one extra walk of the bucket, so the value trades heap
   * against re-scans: at a million, a bucket has to hold more than a million violating records before ANY database
   * pays a second walk, and one whose every record a DDL invalidated pays one extra walk per million. A batch of a
   * few thousand would bound the memory no better in practice and charge hundreds of walks for it.
   */
  private static final int INVALID_RECORDS_PER_REPAIR_PASS = 1_000_000;
  /**
   * #7952: the one summary line the existence-constraint pass adds when records are left in that state, naming both
   * repairs. Shared by the type-wide and {@code RECORD}-scoped arms so the advice cannot drift between them, and
   * said once per run rather than once per record: it applies to all of them, and which of the two repairs is right
   * depends on whether the records hold data - a question the operator can answer and this pass cannot.
   */
  private static final String CONSTRAINT_VIOLATIONS_REMAIN_WARNING =
      "one or more records do not satisfy the existence constraints of their own type, so every further write to "
          + "them fails: complete each one with a SINGLE UPDATE supplying every missing property (the write path "
          + "validates the whole document, so two statements fail on the first), or remove them with CHECK DATABASE "
          + "FIX DELETE INVALID RECORDS";
  /** Shared with {@code CheckDatabaseStatement}, which diagnoses the same conflict before resolving the RIDs. */
  public static final String RECORD_SCOPE_CONFLICT_ERROR =
      "CHECK DATABASE RECORD cannot be combined with TYPE or BUCKET: RECORD already names the exact records to "
          + "check. Drop the TYPE/BUCKET clause, or run the two checks separately";
  /** #5680: entries {@link #setRecords} discarded because they did not resolve; reported, never silent. */
  private       int                 droppedRecords = 0;
  /**
   * The ONLY retention bound this class has: it caps both the {@code warnings} messages ({@link #addWarning}) and
   * the {@code corruptedRecords} set ({@link #addCorrupted}).
   * <p>
   * #5764, so a future reader does not "fix" the apparent inconsistency: {@code GraphDatabaseChecker} takes a
   * SEPARATE {@code maxCorrupted} parameter for the same set, which looks like two policies on one run. It is one -
   * {@link #checkEdges}, {@link #checkVertices} and {@link #checkScopedRecords} all pass this field's REMAINING
   * budget into that parameter, so both names resolve to this setting. Aligning the two would mean adding a knob,
   * not removing a divergence.
   * <p>
   * The cap is not purely cosmetic, which is why it is worth stating: the RETAINED {@code corruptedRecords} are
   * what {@link #check()} turns into {@code affectedBuckets}, so a record dropped past the cap does not get the
   * indexes on its bucket rebuilt under {@code FIX}. Only reachable on a run finding more than 100k corrupt
   * records, where a bounded repair is the point.
   */
  private       int                 maxWarnings  = 100_000;
  private final Map<String, Object> result       = new HashMap<>();

  // Distinct missing/unloadable targets (a record an edge points to) aggregated across the edge and vertex scans,
  // with a per-target reference count and a sample error. A single missing supernode can be referenced by millions
  // of edges; this collapses that fan-out so the operator sees "vertex #28:1 ..., referenced by N edge(s)" instead
  // of scrolling N raw warning lines. Kept out of the serialized result as RID-keyed maps; the readable summary is
  // emitted as topMissingReferences/distinctMissingReferences at the end of check().
  private final Map<RID, Long>      missingReferences      = new HashMap<>();
  private final Map<RID, String>    missingReferenceErrors = new HashMap<>();

  // Progress reporting (issue #5372): the step plan is computed upfront in check() so every emission carries a
  // stable stepIndex/totalSteps pair; per-record emissions are throttled to integer-percentage changes.
  private ProgressCallback progressCallback;
  private int              currentStep;
  private int              totalSteps;
  private String           currentStepName = "";
  private long             stepDone;
  private long             stepTotal;
  private int              lastReportedPct;

  /** Null when the database has no links (#15819). */
  private GraphDatabaseChecker linkedEdges;

  /**
   * Builds a checker on the database's current wrapper, NOT on the instance passed in: the checker commits its fixes,
   * and under HA a commit on the inner instance applies its pages on this node only (issue #8292). The wrapper is
   * resolved once, here, so a check that outlives a wrapper replacement keeps committing through the one it started on.
   */
  public DatabaseChecker(final Database database) {
    // CHECK DATABASE already passes the wrapper; this covers the embedded API and a wrapper a plugin restart replaced.
    this.database = ((DatabaseInternal) database).getEmbedded().getWrappedDatabaseInstance();
  }

  /**
   * Runs the check. The check opens and commits transactions of its own (its repairs, COMPRESS), so with the caller's transaction
   * open it runs outside it, leaving it untouched (issue #11781): it used to be rolled back, losing the writes made before the
   * statement.
   */
  public Map<String, Object> check() {
    return OutsideCallerTransaction.execute(database, "CheckDatabase", fix || compress, this::checkOutsideAnyTransaction);
  }

  private Map<String, Object> checkOutsideAnyTransaction() {
    result.clear();
    missingReferences.clear();
    missingReferenceErrors.clear();

    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Integrity check of database '%s' started", null, database.getName());

    result.put("autoFix", 0L);
    // Issue #6136 (3): the breakdown behind autoFix, seeded so the three keys are always present rather than
    // appearing only on the runs that happened to perform that kind of repair.
    //
    // autoFix stays the ACTION count it has always been - removedRecords + prunedDanglingEntries - because
    // existing readers and existing tests depend on it, and because "how many defects were there" is not a
    // question the arms can answer jointly: one edge that is both listed in an adjacency chain and corrupt as a
    // record is one defect, two repairs, two writes to two distinct pages. reconnectedEdges is NOT in the sum, for
    // the same backward-compatibility reason - a rebuilt chain has never contributed to autoFix and making it do
    // so would change every existing number. Read the three together to learn what a run did.
    //
    // "removedRecords" rather than the "deletedRecords" the issue proposed, deliberately: the result already
    // carries "totalDeletedRecords", which counts records found in the DELETED state by the bucket scan and has
    // nothing to do with repair, and a key differing from it by one word would read as its non-total sibling. This
    // one is the count of "deletedRecordsAfterFix", the list of what this run actually took out.
    result.put("removedRecords", 0L);
    result.put("prunedDanglingEntries", 0L);
    result.put("reconnectedEdges", 0L);
    // Issue #10377: a rebuilt edge list cannot get its LIGHTWEIGHT edges back from edge records - they have none - so
    // they are carried over from the dropped list. salvagedLightEdges is how many were; unsalvageableEdgeLists is how
    // many dropped lists could not be read in full, i.e. how many may have lost lightweight edges for good.
    result.put("salvagedLightEdges", 0L);
    // Issue #10406: a lightweight edge of a BIDIRECTIONAL type in the unreadable part of a dropped list is also stored in
    // the far endpoint's list, and is rebuilt from there. recoveredLightEdges is how many were; what unsalvageableEdgeLists
    // still counts may have lost only lightweight edges of unidirectional types, which have no such copy.
    result.put("recoveredLightEdges", 0L);
    result.put("unsalvageableEdgeLists", 0L);
    result.put("invalidLinks", 0L);
    // Issue #6090: the ORPHAN EDGE RECORD findings, seeded so a clean run publishes zeros rather than omitting the
    // keys - "does this database hold any?" must be answerable from the result of every run, not only from one that
    // happened to find some. unreachableEdgeRecords is the orphan count (an edge record no adjacency list
    // references, so no traversal reaches it though countType counts it); the two edgesMissing* keys are the
    // per-side breakdown, IN only for a bidirectional edge type. missingReferenceBack is left exactly as it was.
    //
    // THE THREE ARE NOT DISJOINT, which matters to anything rendering them as a summary (Studio, an HTTP client):
    // an orphaned BIDIRECTIONAL edge is one record that increments all three, and an orphaned unidirectional one
    // increments unreachableEdgeRecords and edgesMissingOutReference. They answer "how many edges have this
    // defect", each independently, not "which bucket does each defective edge fall into", so summing them
    // double-counts. unreachableEdgeRecords is the one to show as the orphan total; the other two are the
    // per-direction detail behind it plus the half-linked edges that are still reachable from one side.

    result.put("unreachableEdgeRecords", 0L);
    // Issue #10741: how many of them a plain FIX linked back into their vertices' lists (their entries are counted in
    // reconnectedEdges too, one or two per record by direction)
    result.put("relinkedOrphanEdgeRecords", 0L);
    // and how many a run left for the next one, to bound the memory of its relink plan
    result.put("orphanEdgeRecordsLeftToRelink", 0L);
    result.put("edgesMissingOutReference", 0L);
    result.put("edgesMissingInReference", 0L);
    result.put("unreachableEdgeRecordsFound", new LinkedHashSet<RID>());
    // Issue #15819: the edges between this database and its linked ones. An edge stored here is compared with the vertex it ends in, and an
    // entry of an incoming list with the edge the other database stores. linkedEdgesNotChecked counts the ones whose other database cannot
    // be asked: they are neither broken nor certified
    result.put("linkedEdgesChecked", 0L);
    result.put("linkedEdgesNotChecked", 0L);
    result.put("brokenLinkedEdges", 0L);
    result.put("repairedLinkedEdges", 0L);
    // Issue #6062: what the back-reference probes cost, seeded so a run always answers "why was this slow" rather
    // than answering it only when a graph pass happened to run. adjacencyProbes is how many times the check asked an
    // endpoint whether its adjacency list references an edge - structurally two per edge, per pass;
    // adjacencyProbeListWalks is how many walks of a list answering them took, which used to be one per probe and
    // now grows with the number of DISTINCT lists; adjacencyEntriesScanned is the entries those walks visited, the
    // number that was quadratic in a super-node's degree. adjacencyProbeListWalks at or above adjacencyProbes on a
    // graph with hubs means the cache is not engaging - the budget may be below the hub's degree, see
    // arcadedb.checkDatabaseAdjacencyCacheEntries.
    result.put("adjacencyProbes", 0L);
    result.put("adjacencyProbeListWalks", 0L);
    result.put("adjacencyEntriesScanned", 0L);
    result.put("warnings", new LinkedHashSet<>());
    // Issue #6143: files this node holds that no schema component claims. Report-only, always present so a clean
    // run says "none" rather than saying nothing, and empty under a RECORD scope, which cannot answer the question.
    result.put("unreferencedFiles", new LinkedHashSet<String>());
    // Issue #6189: which of the above this run actually deleted, seeded empty for the same reason - a caller must
    // be able to read "none" rather than "nothing was asked". Stays empty unless BOTH fix and
    // reclaimUnreferencedFiles are set; see checkUnreferencedFiles().
    result.put("reclaimedUnreferencedFiles", new LinkedHashSet<String>());
    result.put("deletedRecordsAfterFix", new LinkedHashSet<>());
    result.put("corruptedRecords", new LinkedHashSet<>());
    // Issue #9266: stripe directories (a super-node's edge list head) this release cannot read - an unknown placement
    // hash version or a truncated header/body - one RID each, the reason in the warning that names it. Seeded like
    // every other family. NOT folded into corruptedRecords, which fix mode deletes raw and turns into affectedBuckets:
    // the repair is the rebuild of the owning vertex's edge list from the surviving edge records, the same one any
    // unreadable list gets, after which the full-scope orphan reclaim removes the superseded directory.
    result.put("unreadableStripeDirectories", new LinkedHashSet<RID>());
    result.put("corruptedIndexes", new LinkedHashSet<>());
    // Issue #11734: index entries compared with the records they point at, per LSM-Tree bucket index. danglingIndexEntries names a
    // record that does not exist, staleIndexEntries one that does not hold the entry's key, missingIndexEntries counts the keys a
    // record holds that have no entry. An index with any of them is in corruptedIndexes, and FIX rebuilds it
    result.put("danglingIndexEntries", 0L);
    result.put("staleIndexEntries", 0L);
    result.put("missingIndexEntries", 0L);
    // type indexes that lack the bucket index of some bucket of their type (left by an interrupted rebuild of an earlier version)
    result.put("incompleteIndexes", new LinkedHashSet<String>());
    // Issue #6340: the TimeSeries pass, seeded like every other family so a clean run publishes zeros rather than
    // omitting the keys - "did this run look at the TimeSeries files at all?" has to be answerable from the result
    // of every run, and a database with no TimeSeries type answers it with zeros rather than with silence.
    result.put("corruptedTimeSeries", new LinkedHashSet<String>());
    // #6360: one line per DERIVED counter or header FIX rewrote, and a count of them. Deliberately not folded into
    // autoFix - see checkTimeSeries.
    result.put("timeSeriesRepairs", new LinkedHashSet<String>());
    result.put("repairedTimeSeries", 0L);
    result.put("totalTimeSeriesTypes", 0L);
    result.put("totalTimeSeriesShards", 0L);
    result.put("totalTimeSeriesSamples", 0L);
    result.put("totalTimeSeriesSealedBlocks", 0L);
    // Issue #7952: records that load perfectly but do not satisfy their own type's existence constraints
    // (MANDATORY/NOTNULL) - what an openCypher statement that died between a provisional CREATE/MERGE and its
    // end-of-statement check leaves behind, what a pre-validation RESTORE left (#6127), and what a schema change
    // makes of every record a populated type already held (ALTER PROPERTY ... MANDATORY TRUE, or renaming a
    // MANDATORY property). Seeded like every
    // other family so "does this database hold any?" is answerable from the result of EVERY run, including from one
    // against a database that declares no such constraint and therefore never runs the pass at all.
    //
    // DELIBERATELY NOT FOLDED INTO corruptedRecords, which is the near neighbour and the wrong home: that set is
    // what check() turns into affectedBuckets, so a finding placed there would drop and rebuild every index on the
    // record's bucket - and this record is not corrupt. It reads, it deserialises, and its index entries describe
    // it correctly. The only thing wrong with it is that the schema asks for a property it does not carry.
    result.put("constraintViolatingRecords", new LinkedHashSet<RID>());
    result.put("totalConstraintViolations", 0L);
    // Which of the above this run actually removed. Stays empty unless BOTH fix and deleteInvalidRecords are set;
    // see setDeleteInvalidRecords for why the removal is a clause of its own. Bounded like the list above, so it
    // gets the exact total the cap would otherwise hide - a caller must never infer "all of them" from its size.
    result.put("deletedConstraintViolatingRecords", new LinkedHashSet<RID>());
    result.put("totalDeletedConstraintViolatingRecords", 0L);
    result.put("totalWarnings", 0L);
    result.put("totalCorruptedRecords", 0L);
    // Records whose storage is sound but whose content does not decode
    result.put("undecodableRecords", new LinkedHashSet<RID>());
    result.put("totalUndecodableRecords", 0L);
    result.put("distinctMissingReferences", 0L);
    result.put("topMissingReferences", new ArrayList<String>());
    // Issue #6128 (5): says WHICH copy of a replicated database this answer describes. The statement is classified
    // non-idempotent, so a follower forwards it to the leader and the check only ever reads the leader's pages;
    // repairs then reach the other nodes as WAL deltas over the page ranges they touched. Neither direction covers a
    // follower whose own copy diverged. Reported as a field rather than left to the documentation because the
    // dangerous reading of a clean result - "the cluster is fine" - is one an operator makes from the output.
    result.put("checkedNodeScope", database.isReplicated() ? "this node only (replicated database)" : "whole database");

    if (database.isReplicated())
      addWarning("this database is replicated and this check inspected only the node that ran it: a clean result "
          + "does not certify the other nodes, and a repair reaches them as replicated changes rather than by each "
          + "node repairing itself. Progress is published per node too, so poll it on the node running the check");

    // COMPUTE THE STEP PLAN UPFRONT so every progress emission carries a stable stepIndex/totalSteps pair.
    final List<DocumentType> edgeTypes = new ArrayList<>();
    final List<DocumentType> vertexTypes = new ArrayList<>();
    final List<DocumentType> documentTypes = new ArrayList<>();
    // Issue #6340: a TimeSeries type is a LocalDocumentType and used to land in documentTypes, where the per-type
    // pass found it had no record buckets and did nothing - which is the whole reason CHECK DATABASE had no
    // TimeSeries coverage. Its data is not in record buckets: it is in the .tstb/.tstd components the schema
    // registers as files and in the .ts.sealed files outside the paginated layer, so it gets its own pass.
    final List<LocalTimeSeriesType> timeSeriesTypes = new ArrayList<>();
    for (final DocumentType type : database.getSchema().getTypes()) {
      if (types != null && !types.isEmpty() && (type == null || !types.contains(type.getName())))
        continue;
      if (type instanceof LocalEdgeType)
        edgeTypes.add(type);
      else if (type instanceof LocalVertexType)
        vertexTypes.add(type);
      else if (type instanceof LocalTimeSeriesType tsType)
        timeSeriesTypes.add(tsType);
      else
        documentTypes.add(type);
    }

    // #9975: a LIGHTWEIGHT edge type with a MANDATORY or default-valued property it can never apply, which only a database
    // written before #9846 can hold. A finding of the schema, answered without reading a record, so no step of its own
    for (final DocumentType edgeType : edgeTypes) {
      final String warning = LocalEdgeType.unenforcedConstraintWarning(edgeType);
      if (warning != null)
        addWarning(warning);
    }

    // #7952: the types this run has an existence-constraint question to ask about. Resolved from the SCHEMA alone,
    // before a single record is read, which is what keeps the pass free for the databases that declare no such
    // constraint - the large majority - rather than costing them a scan that can only report nothing. A TimeSeries
    // type is excluded because it has no record buckets to scan; its samples are not documents and carry no
    // properties a constraint could apply to.
    final List<ConstrainedType> constrainedTypes = new ArrayList<>();
    for (final DocumentType type : database.getSchema().getTypes()) {
      if (type == null || type instanceof LocalTimeSeriesType)
        continue;
      if (types != null && !types.isEmpty() && !types.contains(type.getName()))
        continue;
      final Property[] constrained = DocumentValidator.existenceConstrainedProperties(type);
      if (constrained.length > 0)
        constrainedTypes.add(new ConstrainedType(type, constrained));
    }

    // The orphaned-segment reclaim (issue #5375) requires walking EVERY vertex to build the reachable set, so
    // it only runs on a full-scope fix: under a type/bucket/record filter the unwalked vertices' segments would
    // be misclassified as orphans.
    final boolean recordScope = !records.isEmpty();
    if (recordScope && ((types != null && !types.isEmpty()) || (buckets != null && !buckets.isEmpty())))
      // #5680: RECORD is the narrowest scope there is, so combining it with TYPE/BUCKET can only mean the caller
      // expected something this does not do. Silently letting RECORD win would run a check the caller did not ask
      // for; an intersection would be a third semantics nobody asked for either. Refuse and say so.
      throw new IllegalArgumentException(RECORD_SCOPE_CONFLICT_ERROR);

    // #7981: one answer for the whole run - it decides the step plan, whether the repair pass runs, and whether the record
    // content pass asks the existence question instead, and the three must agree
    final boolean repairsInvalidRecords = fix && deleteInvalidRecords;

    final boolean reclaimOrphanedSegments = fix && !recordScope //
        && (types == null || types.isEmpty()) && (buckets == null || buckets.isEmpty());

    final Set<Index> corruptMetadataIndexes;

    linkedEdges = DatabaseLinks.hasLinks(database) ? new GraphDatabaseChecker(database).collectLinkedEdges(fix, this::addWarning) : null;

    if (recordScope) {
      // #5680: RECORD scope - visit the listed records only. The database-wide passes (buckets, external
      // properties, indexes) are deliberately skipped: they cannot be narrowed to a record, and paying for them
      // would defeat the point of naming one. Everything a listed record is checked and repaired for is
      // identical to the type-wide run, including the edge-list rebuild.
      // NOTE the one cost a record scope does NOT bound: if a listed record turns out to be CORRUPTED, the shared
      // tail below drops and rebuilds every index on its bucket, which is a full bucket scan. That matches the
      // type-wide semantics (a corrupted record's index entries must go) and only fires on genuine corruption -
      // an edge-list rebuild alone deletes no record and triggers none of it - but it means "scoped" bounds the
      // CHECK, not necessarily the FIX.
      final Map<DocumentType, List<RID>> scoped = groupRecordsByType();

      currentStep = 0;
      // #7952: ONE extra step for the existence-constraint pass over the records named, and only when some type in
      // scope declares such a constraint - same rule as the type-wide plan below, so a database that declares none
      // keeps the step plan it had.
      totalSteps = scoped.size() + (constrainedTypes.isEmpty() ? 0 : 1) + (fix ? 1 : 0) + (compress ? 1 : 0);

      if (droppedRecords > 0)
        // No count, for the same reason the refusal above quotes none.
        addWarning("one or more of the records given did not resolve to a RID and were not checked");

      if (compress)
        // COMPRESS cannot be narrowed to a RECORD: it works on buckets, not records. Legal and meaningful ("check
        // this record, then compress the database"), so it is not refused - but naming a record sets an
        // expectation of a bounded run, and this is the one clause that breaks it. Say so rather than surprise.
        addWarning(
            "COMPRESS is not limited by the RECORD scope: the whole database will be compressed after the check");

      checkScopedRecords(scoped);
      finishLinkedEdges();

      checkScopedConstraints(scoped, constrainedTypes);

      corruptMetadataIndexes = Collections.emptySet();

    } else {
      currentStep = 0;
      totalSteps = edgeTypes.size() + vertexTypes.size() + documentTypes.size() // per-type checks
          + 3 // buckets + external properties + indexes
          // #6340: ONE step for all TimeSeries types, and only when the database has any. A step per type would
          // change the plan of every database that has none, which is what every existing progress expectation
          // was written against; a step that is not there costs nobody anything.
          + (timeSeriesTypes.isEmpty() ? 0 : 1)
          // #7952: ONE step for the existence-constraint REPAIR pass over every type that declares one, and only when the
          // database declares any - same reasoning as the TimeSeries step just above. A report-only run asks the question
          // during the record-content step instead, so it has no step of its own (#7981)
          + (constrainedTypes.isEmpty() || !repairsInvalidRecords ? 0 : 1)
          + (reclaimOrphanedSegments ? 1 : 0)
          + (fix ? 1 : 0) // rebuild affected indexes
          + (compress ? 1 : 0)
          + 1; // record content decoding

      checkEdges(edgeTypes);

      checkVertices(vertexTypes);
      finishLinkedEdges();

      if (reclaimOrphanedSegments) {
        // AFTER checkVertices: the chain rebuilds have already re-attached every recoverable segment, so what
        // remains unreachable in the edge-list buckets is genuine garbage.
        ++currentStep;
        final Map<String, Object> stats = new GraphDatabaseChecker(database)
            .setProgress(progressCallback, "Reclaiming orphaned edge segments", currentStep, totalSteps)
            .reclaimOrphanedEdgeSegments(verboseLevel, maxWarnings);
        updateStats(stats);
        ((LinkedHashSet<String>) result.get("warnings")).addAll((Collection<String>) stats.get("warnings"));
      }

      checkDocuments(documentTypes);

      checkTimeSeries(timeSeriesTypes);

      // AFTER the three record passes above: a record they removed as corrupt is gone, so it is not reported a
      // second time here under a second vocabulary. BEFORE checkBuckets, which recomputes the record counters this
      // pass's own removals change. Only a run that REMOVES the violating records walks the constrained types again:
      // a report-only run asks the question in checkRecordContent below, during the read it makes anyway (#7981)
      if (repairsInvalidRecords)
        checkConstraints(constrainedTypes);

      checkBuckets(result);

      // AFTER the bucket pass: what a FIX repaired or removed is decoded in the shape it left. On every run, not only
      // DEEP: content that no longer decodes is the corruption nothing structural can see, and the cost is one read
      // of every record's properties - small next to the graph pass every run already makes.
      checkRecordContent(repairsInvalidRecords ? List.of() : constrainedTypes, edgeTypes, vertexTypes, documentTypes);

      checkExternalProperties();

      corruptMetadataIndexes = checkIndexes();

      checkUnreferencedFiles();
    }

    final Set<Integer> affectedBuckets = new HashSet<>();
    for (final RID rid : (Collection<RID>) result.get("corruptedRecords"))
      if (rid != null)
        affectedBuckets.add(rid.getBucketId());

    final Set<Index> affectedIndexes = new HashSet<>();
    for (final Index index : database.getSchema().getIndexes())
      if (affectedBuckets.contains(index.getAssociatedBucketId()))
        affectedIndexes.add(index);

    // Indexes whose own metadata is corrupt (e.g. a damaged hash index metadata page) must be rebuilt even when
    // no record corruption pointed at their bucket.
    affectedIndexes.addAll(corruptMetadataIndexes);

    // A MANUAL index is reported but never rebuilt. It is bound to no type and no bucket, so there is no record to
    // regenerate its entries from - they are the only copy - and the drop-and-recreate below would destroy them. It
    // cannot even be attempted: with no associated bucket the very first line of the loop resolved bucket id -1 and
    // raised "Bucket with id '-1' was not found", aborting the whole FIX before ANY index was repaired (issue #5780).
    // The finding still reaches the operator through corruptedIndexes/warnings, which is all this pass can honestly
    // do about it.
    //
    // Filtered here rather than inside the `if (fix)` loop below so that rebuiltIndexes, which is reported in BOTH
    // modes, does not name an index no run would ever rebuild. The message is therefore phrased for both: it states
    // what this check does not cover, not what a repair attempt failed to do.
    affectedIndexes.removeIf(index -> {
      // R19: an index the transaction does not maintain (COLUMNAR) holds no entry to rebuild; dropping and re-creating it would give it
      // a new file id, which its projection would read as a new column. The projection is rebuilt by the check_fix event of the bucket
      if (index.getType() != null && !index.getType().isMaintainedInTransaction())
        return true;
      if (index.isAutomatic())
        return false;
      addWarning("index '" + index.getName() + "': it is a manual index. Its entries are not derived from any record, "
          + "so this check does not rebuild it - drop it and repopulate it to clear this finding");
      return true;
    });

    final Set<String> rebuildIndexes = affectedIndexes.stream().map(x -> x.getName()).collect(Collectors.toSet());
    result.put("rebuiltIndexes", rebuildIndexes);

    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Rebuilding indexes %s...", null, rebuildIndexes);

    if (fix)
      stepBegin("Rebuilding indexes", affectedIndexes.size());

    // The type indexes some bucket indexes of which were rebuilt in place below: each one is completed once at the end (the type-wide
    // work of its kind and, for a UNIQUE one, the check for a key two buckets share), as REBUILD INDEX * does
    final Set<TypeIndex> typeIndexesToComplete = new LinkedHashSet<>();

    if (fix)
      for (final Index idx : affectedIndexes) {
        // IN PLACE whenever the index kind allows it (InPlaceIndexRebuild): the bucket index keeps its name and its object, is never
        // missing, and the rebuild blocks only the writes to its own bucket instead of every query of the database. What follows is
        // the drop-and-create left for the other kinds
        if (rebuildInPlace(idx, rebuildIndexes, typeIndexesToComplete)) {
          stepTick();
          continue;
        }

        // bucketName/indexType/unique/propNames/typeName/pageSize/nullStrategy are all read once here, before the
        // retry loop below, rather than recomputed per attempt the way RebuildIndexStatement.buildIndex() does.
        // That is safe: every one of them is a plain, idempotent read off idx/schema state fixed before the first
        // drop, with no mutable accumulator behind it - unlike rebuildMetadata just below, which for FULL_TEXT
        // wraps a live BM25 counter and for that reason IS recomputed per attempt.
        final String bucketName = database.getSchema().getBucketById(idx.getAssociatedBucketId()).getName();
        final Schema.INDEX_TYPE indexType = idx.getType();
        final boolean unique = idx.isUnique();
        final List<String> propNames = idx.getPropertyNames();
        final String typeName = idx.getTypeName();
        // getPageSizeForNewFile(), not getPageSize(): the index is dropped just below and rebuilt through the creation
        // path. Carrying over a page size that path refuses would make FIX destroy the very index the check flagged -
        // and an unaddressable HASH page size is exactly one of the things checkIntegrity() now reports (#5713).
        final int pageSize = ((IndexInternal) idx).getPageSizeForNewFile();
        final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy = idx.getNullStrategy();
        // what an undeclared property is keyed as, which nothing but the index tells (issue #16374)
        final Type[] keyTypes = ((IndexInternal) idx).getKeyTypes();

        // Same defect class fixed in RebuildIndexStatement.buildIndex() for issue #5791/#4732: capture the owning
        // TypeIndex's name BEFORE the drop below, otherwise a single-bucket type (the common default) loses its
        // explicitly-named TypeIndex wrapper. Safe to read once, outside the retry loop below: it is a plain name
        // read off idx, unaffected by how many attempts the rebuild takes.
        final TypeIndex ownerTypeIndex = ((IndexInternal) idx).getTypeIndex();
        // Re-created through the type that DECLARES the index, as REBUILD INDEX does (issue #10734): through the sub type that
        // owns the bucket it minted a wrapper of its own under the declaring index's name
        final String declaringTypeName = ownerTypeIndex != null ? ownerTypeIndex.getTypeName() : typeName;

        // Same file-locking coverage AND retry-on-contention as RebuildIndexStatement.buildIndex(): holding the
        // lock across both the drop and the create prevents a concurrent writer from observing the index
        // gone-then-back, and retrying survives tryLockFiles's LockTimeoutException (a NeedRetryException) on a
        // busy database.
        //
        // reconstructForRebuild(...) is called PER ATTEMPT, inside the loop, matching RebuildIndexStatement -
        // NOT hoisted above it like ownerTypeIndex. For FULL_TEXT it returns a fresh FullTextIndexMetadata with
        // its BM25 corpus counters zeroed; buildBucketIndex().create() mutates that exact instance in place as
        // it indexes each record. A single shared instance reused across attempts would still carry attempt N's
        // partial counts into attempt N+1's create() call, inflating totalDocs/sumDocLength (and so skewing BM25
        // relevance scoring) on any FULL_TEXT index whose rebuild needed more than one attempt.
        //
        // #6040: dropIndex() itself is safe to repeat (LocalSchema.dropIndexInternal no-ops once the name is
        // already gone), but a NeedRetryException raised deep inside create()'s bucket scan - AFTER this same
        // attempt's drop already committed - left every subsequent attempt retrying to recover from a
        // self-inflicted "index currently gone" state, not merely waiting out lock contention, while being
        // charged against the very same LOCK_MAX_ATTEMPTS budget as a lock timeout that touched nothing at all.
        // indexDropped (sticky once true) tracks that distinction; once set, the exhaustion check below applies
        // the larger LOCK_POST_DROP_ATTEMPT_MULTIPLIER budget instead of giving up at LOCK_MAX_ATTEMPTS.
        boolean rebuilt = false;
        boolean indexDropped = false;
        RuntimeException lastFailure = null;
        boolean lastFailureRetryable = true;
        int attemptsUsed = 0;
        for (int attempt = 1; ; attempt++) {
          attemptsUsed = attempt;
          // Effectively-final per iteration: set to true by the callback the instant its dropIndex() commits.
          final boolean[] droppedThisAttempt = new boolean[1];
          try {
            final IndexMetadata rebuildMetadata = IndexMetadata.reconstructForRebuild((IndexInternal) idx, typeName,
                propNames.toArray(new String[0]));
            database.executeLockingFiles(((IndexInternal) idx).getFileIds(), () -> {
              database.getSchema().dropIndex(idx.getName());
              droppedThisAttempt[0] = true;

              // Was missing entirely before #6040 (default maxAttempts=1, effectively no inner retry at all), unlike
              // RebuildIndexStatement's identically-shaped call. This lets create()'s own bucket-scan contention
              // resolve WITHOUT re-entering this outer loop, while the outer file lock from executeLockingFiles is
              // still held - so a single outer attempt can now take noticeably longer than before (up to
              // LOCK_MAX_ATTEMPTS internal retries with their own backoff) before it either succeeds or falls
              // through to the outer catch below.
              database.getSchema().buildBucketIndex(declaringTypeName, bucketName, propNames.toArray(new String[propNames.size()]))
                  .withType(indexType).withPuttingBack(true).withUnique(unique).withPageSize(pageSize).withNullStrategy(nullStrategy)
                  .withKeyTypes(keyTypes)
                  .withMetadata(rebuildMetadata)
                  .withIndexName(ownerTypeIndex != null ? ownerTypeIndex.getName() : null)
                  .withMaxAttempts(LOCK_MAX_ATTEMPTS)
                  .create();
              return null;
            });
            rebuilt = true;
            break;
          } catch (final NeedRetryException e) {
            lastFailure = e;
            lastFailureRetryable = true;
            if (droppedThisAttempt[0])
              indexDropped = true;

            final int budget = indexDropped ? LOCK_MAX_ATTEMPTS * LOCK_POST_DROP_ATTEMPT_MULTIPLIER : LOCK_MAX_ATTEMPTS;
            if (attempt >= budget)
              break;
            try {
              Thread.sleep(200 + 200L * attempt);
            } catch (final InterruptedException ie) {
              // An interrupt is a request to stop, not contention to ride out: honor it immediately rather than
              // trying the remaining indexes.
              Thread.currentThread().interrupt();
              throw e;
            }
          } catch (final RuntimeException e) {
            // NOT retryable, so it gets no attempts: a DuplicatedKeyException from a unique index whose bucket
            // already holds a violating record, a ReplicatedEntryTooLargeException on an HA leader whose rebuilt
            // index exceeds arcadedb.ha.appendBufferSize, an IndexException from a record the build cannot read.
            // Retrying reproduces it exactly.
            //
            // Caught at all - rather than left to unwind - for the reason the NeedRetryException arm above already
            // states and which applies with MORE force here: this loop runs after checkDocuments/checkVertices/
            // checkEdges have already found and repaired things, and none of that may be thrown away because ONE
            // index could not be rebuilt. Before this arm existed, any such failure escaped check() with that
            // attempt's dropIndex() already committed, so the single most destructive outcome (index gone, nothing
            // reported, remaining indexes never even attempted) was also the one with no handling at all.
            //
            // RuntimeException, not a narrower list: the set of ways a rebuild can fail is open (every index type
            // has its own, and the HA wrapper adds more), and the alternative to catching an unanticipated one is
            // destroying the run. Nothing is swallowed - the exception's own message is quoted in the warning
            // below and the index is struck from rebuiltIndexes.
            lastFailure = e;
            lastFailureRetryable = false;
            if (droppedThisAttempt[0])
              indexDropped = true;
            break;
          }
        }

        // Isolated per index rather than letting the failure unwind out of check(): this loop repairs potentially
        // many indexes plus whatever checkDocuments/checkVertices/checkEdges already found and fixed, and none of
        // that should be discarded because ONE index could not be rebuilt - whether it ran out of retry attempts
        // or failed outright. Report it (this class's "reported, never silent" convention - see the manual-index
        // warning above) and correct the rebuiltIndexes claim instead of pretending the rebuild happened.
        //
        // The warning's phrasing follows indexDropped (#6040) and retryability - see rebuildFailureStatus - and
        // quotes lastFailure.getMessage() so the operator can see the underlying cause in every case.
        if (!rebuilt) {
          rebuildIndexes.remove(idx.getName());
          warnRebuildFailure(idx, ownerTypeIndex, lastFailureRetryable, attemptsUsed,
              rebuildFailureStatus(indexDropped, lastFailureRetryable), lastFailure);
        }

        stepTick();
      }

    if (fix) {
      for (final TypeIndex typeIndex : typeIndexesToComplete)
        try {
          InPlaceIndexRebuild.completeBucketRebuilds(database, typeIndex, LOCK_MAX_ATTEMPTS);
        } catch (final RuntimeException e) {
          addWarning("index '" + typeIndex.getName() + "' was rebuilt but could not be completed (error: " + e.getMessage()
              + "). A UNIQUE index refused here holds a key two records share: remove the duplicate and run CHECK DATABASE FIX again");
        }
      repairIncompleteTypeIndexes(rebuildIndexes);
      repairUnavailableIndexes(rebuildIndexes);
      stepComplete();
    }

    if (compress)
      compress();

    result.put("distinctMissingReferences", (long) missingReferences.size());
    result.put("topMissingReferences", formatTopMissingReferences());

    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Result:\n%s", null, new JSONObject(result).toString(2));

    return result;
  }

  /**
   * What state a failed index rebuild left behind, which is the only part of the warning an operator has to act
   * on: an index that is MISSING needs recreating, one that is unchanged needs nothing.
   * <p>
   * Both dimensions matter and neither implies the other. {@code indexDropped} says whether this attempt's
   * {@code dropIndex()} had already committed when it failed - #6040's distinction, and the difference between
   * "gone" and "merely unrebuilt". Retryability says whether it was worth attempting again, which is what decides
   * between the two ways of not being dropped: exhausting the lock-acquisition budget, or failing outright before
   * the drop.
   */
  /**
   * Rebuilds {@code idx}, a bucket index, in place when its kind and the database allow it ({@link InPlaceIndexRebuild#refusal}).
   *
   * @return false when it has to be dropped and re-created instead, true when the in-place rebuild ran, whatever its outcome (a
   * failure is reported, and leaves the index with its previous content)
   */
  private boolean rebuildInPlace(final Index idx, final Set<String> rebuildIndexes, final Set<TypeIndex> typeIndexesToComplete) {
    final String refusal = InPlaceIndexRebuild.refusal(database, idx);
    if (refusal != null) {
      LogManager.instance().log(this, Level.FINE, "Index '%s' is rebuilt by dropping and creating it again: %s", null, idx.getName(),
          refusal);
      return false;
    }

    final TypeIndex owner = ((IndexInternal) idx).getTypeIndex();
    try {
      InPlaceIndexRebuild.rebuild(database, idx, null, LOCK_MAX_ATTEMPTS);
      if (owner != null)
        typeIndexesToComplete.add(owner);
    } catch (final RuntimeException e) {
      // nothing of the index is dropped by the rebuild in place: whatever failed, it still holds its previous content
      final boolean retryable = e instanceof NeedRetryException || e.getCause() instanceof NeedRetryException;
      rebuildIndexes.remove(idx.getName());
      warnRebuildFailure(idx, owner, retryable, LOCK_MAX_ATTEMPTS, inPlaceRebuildFailureStatus(retryable), e);
    }
    return true;
  }

  /**
   * Repairs the type indexes {@link #checkIndexes} found lacking the bucket index of some bucket of their type: the missing bucket
   * indexes are created and filled in place, the others are left as they are. A kind that is not rebuilt in place is reported with
   * the statement that repairs it.
   */
  private void repairIncompleteTypeIndexes(final Set<String> rebuildIndexes) {
    for (final TypeIndex typeIndex : incompleteTypeIndexes) {
      if (typeIndex.isDropped() || typeIndex.getBucketsWithoutIndex().isEmpty())
        continue;
      final String refusal = InPlaceIndexRebuild.refusal(database, typeIndex);
      if (refusal != null) {
        addWarning("index '" + typeIndex.getName() + "' lacks the bucket index of some buckets of its type and this check cannot "
            + "repair it in place (" + refusal + "): run `REBUILD INDEX `" + typeIndex.getName() + "`` to repair it");
        continue;
      }
      try {
        InPlaceIndexRebuild.repairMissingBucketIndexes(database, typeIndex, LOCK_MAX_ATTEMPTS);
        rebuildIndexes.add(typeIndex.getName());
      } catch (final RuntimeException e) {
        addWarning("index '" + typeIndex.getName() + "' lacks the bucket index of some buckets of its type and could not be repaired "
            + "(error: " + e.getMessage() + "). It stays reported as not valid: run CHECK DATABASE FIX again, or `REBUILD INDEX `"
            + typeIndex.getName() + "``");
      }
    }
  }

  /**
   * Creates again, from the definitions the schema keeps, the indexes {@link #checkIndexes} found without any bucket index because the
   * first page of every file of theirs is lost (issue #16253). One that cannot be created keeps its definition.
   */
  private void repairUnavailableIndexes(final Set<String> rebuildIndexes) {
    final LocalSchema schema = database.getSchema().getEmbedded();
    for (final UnavailableIndex unavailable : unavailableIndexes) {
      try {
        rebuildIndexes.add(
            schema.rebuildUnavailableIndex(unavailable, builder -> builder.withMaxAttempts(LOCK_MAX_ATTEMPTS)).getName());
      } catch (final RuntimeException e) {
        addWarning("index '" + unavailable.name() + "' lost the first page of its file and could not be rebuilt (error: " + e.getMessage()
            + "). Its definition is kept" + (unavailable.unique() ?
            " and its UNIQUE constraint is NOT enforced: when a key two records share is the cause, remove the duplicate" :
            "") + ". Run CHECK DATABASE FIX again, or `REBUILD INDEX `" + unavailable.name() + "``");
      }
    }
  }

  /**
   * The warning of an index FIX could not rebuild. Named by the OWNING TypeIndex where there is one, because that is the name the
   * operator created and the only one they can act on: idx.getName() is the internal per-bucket sub-index ("Doc_0_<nanos>"), which
   * nobody typed and which makes the follow-up query below return nothing. The sub-index name is still quoted when the two differ,
   * since a multi-bucket type has several and this says which failed.
   */
  private void warnRebuildFailure(final Index idx, final TypeIndex ownerTypeIndex, final boolean retryable, final int attemptsUsed,
      final String status, final RuntimeException failure) {
    final String reportedName = ownerTypeIndex != null ? ownerTypeIndex.getName() : idx.getName();
    final String bucketSubIndex = reportedName.equals(idx.getName()) ? "" : " (bucket sub-index '" + idx.getName() + "')";
    addWarning("index '" + reportedName + "'" + bucketSubIndex + " " + (retryable ?
        "did not finish rebuilding after " + attemptsUsed + " attempts" :
        "could not be rebuilt") + " (" + status + ", error: " + failure.getMessage()
        + "). Verify with `SELECT FROM schema:indexes WHERE name = '" + reportedName
        + "'` and run CHECK DATABASE FIX again if it is missing");
  }

  /** {@link #rebuildFailureStatus} of a rebuild in place, which never drops the index. */
  private static String inPlaceRebuildFailureStatus(final boolean retryable) {
    return retryable ?
        "the index lock could not be acquired; the index itself is unchanged" :
        "the rebuild in place failed; the index keeps its previous content";
  }

  private static String rebuildFailureStatus(final boolean indexDropped, final boolean retryable) {
    if (indexDropped)
      return "the index was dropped but the rebuild could not complete; it is now missing";
    return retryable ?
        "the index lock could not be acquired; the index itself is unchanged" :
        "the rebuild failed before the index was dropped; the index itself is unchanged";
  }

  /**
   * Unions one edge scan's ORPHAN EDGE RECORD RIDs into the cross-type list (issue #6090). Merged by hand rather
   * than through {@link #updateStats}, which only folds {@code Long} values - the same reason
   * {@code corruptedRecords} is merged here. The count beside it stays exact even when this set hit its cap.
   */
  private void mergeUnreachableEdgeRecords(final Map<String, Object> stats) {
    final Collection<RID> unreachable = (Collection<RID>) stats.get("unreachableEdgeRecordsFound");
    if (unreachable != null)
      ((LinkedHashSet<RID>) result.get("unreachableEdgeRecordsFound")).addAll(unreachable);
  }

  /**
   * Issue #9266: the vertex and the edge passes can both meet the same unreadable directory (the edge pass through a
   * back-reference probe, the vertex pass through the owner itself), so the merge is a set union and the result
   * reports each directory once.
   */
  private void mergeUnreadableStripeDirectories(final Map<String, Object> stats) {
    final Collection<RID> directories = (Collection<RID>) stats.get("unreadableStripeDirectories");
    if (directories != null)
      ((LinkedHashSet<RID>) result.get("unreadableStripeDirectories")).addAll(directories);
  }

  /**
   * Merges the records a sub-check actually deleted into {@code deletedRecordsAfterFix}.
   * <p>
   * Absent before, which made the field answer a different question depending on which pass did the removing: the
   * bucket-wide {@code LocalBucket.check} listed what it deleted, while the vertex and edge arms deleted silently
   * and reported only an {@code autoFix} count. The distinction was invisible while a broken-chain record was
   * always removed by the bucket pass; once the arms could remove it first, the same repair stopped listing the
   * same record. Reported by whichever pass performs it, or the field cannot be read at all.
   */
  private void mergeDeletedRecords(final Map<String, Object> stats) {
    final Collection<RID> deleted = (Collection<RID>) stats.get("deletedRecordsAfterFix");
    if (deleted != null)
      ((LinkedHashSet<RID>) result.get("deletedRecordsAfterFix")).addAll(deleted);
  }

  /** Merges one scan's per-target dangling-reference counts into the cross-scan accumulator. */
  private void mergeMissingReferences(final Map<RID, Long> refs, final Map<RID, String> errors) {
    if (refs == null)
      return;
    for (final Map.Entry<RID, Long> e : refs.entrySet()) {
      missingReferences.merge(e.getKey(), e.getValue(), Long::sum);
      if (errors != null)
        missingReferenceErrors.putIfAbsent(e.getKey(), errors.get(e.getKey()));
    }
  }

  /** Top dangling targets by reference count, formatted for humans and capped so the summary stays readable. */
  private List<String> formatTopMissingReferences() {
    final int limit = 100;
    return missingReferences.entrySet().stream()
        .sorted((a, b) -> Long.compare(b.getValue(), a.getValue()))
        .limit(limit)
        .map(e -> e.getKey() + " could not be loaded (error: " + missingReferenceErrors.getOrDefault(e.getKey(), "?")
            + "), referenced by " + e.getValue() + " edge(s)")
        .collect(Collectors.toList());
  }

  /**
   * The type-wide document check. #5764 settled the three ways it used to disagree with its RECORD-scoped twin
   * {@link #checkScopedDocuments} over the SAME finding, all of them in the reporting rather than in the check:
   * <ul>
   *   <li>it added to the {@code warnings}/{@code corruptedRecords} sets without touching
   *   {@code totalWarnings}/{@code totalCorruptedRecords}, so a corrupt document reported different numbers
   *   depending on which path found it - and, since the totals are what a capped run reports, reported zero once
   *   the sets filled up;</li>
   *   <li>it called a document a "vertex", and claimed to be "removing it" while removing nothing;</li>
   *   <li>it kept no cap at all, so a type whose whole bucket is unreadable retained one message per record.</li>
   * </ul>
   * Both paths now go through {@link #addWarning}/{@link #addCorrupted}. The accumulators are also per-type now:
   * they used to be declared outside the loop and re-added to the result after every type, which the sets absorbed
   * but paid for in re-insertions proportional to the square of the type count.
   * <p>
   * The second of those was settled the OTHER way round afterwards, so do not restore the old wording from the
   * bullet above: under {@code FIX} this arm now really does remove the record, via
   * {@link #deleteCorruptedRecords}, matching the vertex and edge arms. Flagging without removing was not merely a
   * reporting quirk - {@code corruptedRecords} drives the index rebuild at the end of {@link #check()}, and that
   * rebuild rescans the bucket, so the record left behind destroyed the very index the flag asked to repair.
   */
  /**
   * Decodes every property of every record, on every full-scope run. A record can be sound in every way the other
   * passes look at - its slot, its chunk chain, its edges - and still hold content that does not decode, which is what a
   * record keeps when part of its chain was overwritten by another record's bytes (a chunk shared by two records, see
   * {@code LocalBucket.check}). Such records are counted as errors and listed, never deleted: part of their content
   * still reads, and nothing here can tell which part is wrong, so the answer is to restore them from their source.
   * <p>
   * The same read answers the existence-constraint question of a report-only run (issue #7981): {@code constrainedTypes}
   * names the types with a {@code MANDATORY}/{@code NOTNULL} property, and each of their records that decodes is checked
   * against them here, rather than by a second walk of every one of those records in {@link #checkConstraints}. That pass
   * remains for the run that REMOVES what it finds, whose bounded delete passes need a scan they own, and this one is then
   * handed no type, so a record is never reported twice. A record that does not decode is reported as undecodable and not
   * asked the question too: one finding per record, in the vocabulary that tells the operator what to do about it.
   */
  @SafeVarargs
  private void checkRecordContent(final List<ConstrainedType> constrainedTypes, final List<DocumentType>... typeGroups) {
    // Keyed by NAME, for the reason checkScopedConstraints gives: two schema lookups need not hand back the same instance
    final Map<String, Property[]> constraintsByType = new HashMap<>();
    for (final ConstrainedType constrained : constrainedTypes)
      constraintsByType.put(constrained.type().getName(), constrained.properties());

    long total = 0;
    for (final List<DocumentType> types : typeGroups)
      for (final DocumentType type : types)
        total += database.countType(type.getName(), false);

    stepBegin("Decoding record content", total);

    database.begin();
    try {
      for (final List<DocumentType> types : typeGroups)
        for (final DocumentType type : types) {
          final Property[] constrained = constraintsByType.get(type.getName());
          for (final Bucket bucket : type.getBuckets(false))
            bucket.scan((rid, view) -> {
              Document decoded = null;
              try {
                final Document document = database.getRecordFactory().newImmutableRecord(database, type, rid, view, null)
                    .asDocument(true);
                if (document instanceof BaseDocument base) {
                  final Binary content = base.getBuffer();
                  content.position(base.getPropertiesStartingPosition());
                  database.getSerializer().deserializePropertiesStrict(database, content, rid);
                }
                decoded = document;
              } catch (final Exception e) {
                // A record an earlier pass already reported as corrupted is not reported again under a second name
                if (!((Collection<RID>) result.get("corruptedRecords")).contains(rid)
                    && CollectionUtils.addBounded((LinkedHashSet<RID>) result.get("undecodableRecords"), maxWarnings, rid)
                    .isFirstSighting()) {
                  result.put("totalUndecodableRecords", (Long) result.get("totalUndecodableRecords") + 1);
                  final Long errors = (Long) result.get("totalErrors");
                  result.put("totalErrors", (errors != null ? errors : 0L) + 1);
                  addWarning("record " + rid + " cannot be decoded (" + e.getMessage() + "): restore it from its source");
                }
              }
              if (constrained != null && decoded != null)
                checkExistenceConstraints(rid, decoded, constrained);
              stepTick();
              return true;
            }, null);
        }
    } finally {
      database.commit();
    }

    if (!constraintsByType.isEmpty() && (Long) result.get("totalConstraintViolations") > 0)
      // The summary checkConstraints prints, for the same reason: nothing was removed, so every finding still stands
      addWarning(CONSTRAINT_VIOLATIONS_REMAIN_WARNING);

    stepComplete();
  }

  /**
   * Reports {@code record} when it does not satisfy one of the existence constraints {@code constrained} its type declares:
   * ONE finding per record, like the write path, since a record missing two mandatory properties is one incomplete record.
   */
  private void checkExistenceConstraints(final RID rid, final Document record, final Property[] constrained) {
    try {
      for (final Property property : constrained) {
        final String violation = DocumentValidator.describeUnmetExistenceConstraint(record, property);
        if (violation != null) {
          addConstraintViolation(rid, violation);
          return;
        }
      }
    } catch (final Exception e) {
      // The content decoded a moment ago, so this is not expected; if it happens the record is left to the next run rather
      // than reported in a vocabulary that would misdescribe it
      LogManager.instance().log(this, Level.FINE, "Skipped %s in the existence-constraint check: it cannot be read", e, rid);
    }
  }

  private void checkDocuments(final List<DocumentType> documentTypes) {
    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Checking documents...");

    for (final DocumentType type : documentTypes) {
      stepBegin("Checking documents '" + type.getName() + "'", database.countType(type.getName(), false));

      // Collected during the scan and deleted after it: LocalBucket.scan is walking the very pages the delete
      // would rewrite, so removing a record from inside the callback would mutate the structure being iterated.
      final List<RID> toDelete = new ArrayList<>();

      database.begin();
      try {

        // CHECK RECORD IS OF THE RIGHT TYPE
        for (final Bucket b : type.getBuckets(false)) {
          b.scan((rid, view) -> {
            try {
              final Record record = database.getRecordFactory().newImmutableRecord(database, type, rid, view, null);
              record.asDocument(true);
            } catch (Exception e) {
              addWarning("document " + rid + " cannot be loaded");
              addCorrupted(rid);
              if (fix)
                toDelete.add(rid);
            }
            stepTick();
            return true;
          }, null);
        }

        deleteCorruptedRecords(toDelete);

      } finally {
        database.commit();
      }

      stepComplete();
    }
  }

  /**
   * Validates the storage of every TimeSeries type in scope (issue #6340).
   * <p>
   * <b>Why this pass exists.</b> Before it, {@code DatabaseChecker} contained no reference to TimeSeries at all -
   * not to {@code .tstb}, not to {@code .tstd}, not to {@code .ts.sealed}. The checker walks record buckets and
   * indexes; a TimeSeries type has neither, since {@code LocalTimeSeriesType} registers its shards with the schema
   * as FILES rather than as a type's record buckets and its compacted data does not go through the paginated layer
   * at all. So a type falling into the document arm had nothing to scan, and every one of the three on-disk
   * formats TimeSeries owns - the mutable bucket, the sealed store, the tag dictionary, the last two with their
   * own magics, headers and CRCs - was outside the reach of the only tool whose job is to find damage in them.
   * That was not an abstract gap: #6314 fixed a bug that wrote real rows to disk at the wrong stride, and nothing
   * in the engine could detect a file left in that state, because the header a mismatched session also wrote
   * counts rows the pages no longer hold.
   * <p>
   * <b>{@code FIX} repairs derived bookkeeping and never a sample</b> (issue #6360 item 1, which asked exactly
   * this). Three things here are DERIVED - the mutable bucket's page-0 counters, the sealed store's header block
   * count and global timestamp bounds, and the tail of an interrupted sealed append - and every one of them is
   * recomputable from, or invisible to, the data it describes. Rewriting them discards nothing, and leaving them
   * wrong is not cosmetic: {@code TimeSeriesSealedStore.loadDirectory} reads the global bounds straight out of the
   * header instead of recomputing them, so a query pruned against a wrong bound silently misses data the file
   * holds, and {@code appendBlock} writes at the END of the sealed file, so a tail nothing can read makes every
   * block appended after it unreadable too. Even there the repair is narrow: only a tail that STARTS with a block
   * magic is dropped, because that one is incomplete by its own evidence, while one that does not could be a
   * complete block whose magic took a bit flip.
   * <p>
   * Everything else is reported and left alone, and that is the answer rather than a deferral. A record bucket can
   * be repaired because its records are self-describing and its indexes are derivable from them; a sealed block is
   * append-only columnar data and the ONLY copy of the samples in it, so "repair" there means choosing which
   * samples to throw away. Under HA a sealed store is derived and a node can rebuild one by recompacting from its
   * replicated mutable pages - which makes discarding one recoverable, not automatic. That is an operator's
   * decision with the operator's knowledge of the cluster behind it, and a checker that made it for them would be
   * deleting data to make its own report come out clean.
   * <p>
   * <b>Scoped by TYPE and by nothing else.</b> The type filter has already been applied by the caller's
   * classification, so naming a type checks that type's files and nothing else, exactly as it does for a document
   * type. A BUCKET scope does not narrow this pass and cannot: a TimeSeries shard is not a bucket, so there is
   * nothing for a bucket name to select - the same reason {@link #checkIndexes} is not narrowed by BUCKET either.
   * A RECORD scope never reaches here, since that branch skips every database-wide pass.
   * <p>
   * ONE step for all types rather than one per type, so a database with no TimeSeries type keeps the step plan it
   * had. The per-type progress is the tick.
   */
  private void checkTimeSeries(final List<LocalTimeSeriesType> timeSeriesTypes) {
    if (timeSeriesTypes.isEmpty())
      return;

    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Checking TimeSeries types...");

    stepBegin("Checking TimeSeries", timeSeriesTypes.size());

    final TimeSeriesIntegrity.Options options = TimeSeriesIntegrity.Options.of(deep, fix);
    final Set<String> corrupted = new LinkedHashSet<>();
    long totalShards = 0;
    long totalSamples = 0;
    long totalSealedBlocks = 0;
    long totalRepairs = 0;

    for (final LocalTimeSeriesType type : timeSeriesTypes) {
      stepTick();

      final TimeSeriesEngine engine = type.getEngine();
      if (engine == null) {
        // The type is in the schema but its engine never initialised, so its files were never opened. Reported
        // rather than skipped: a type nothing can read is exactly the kind of thing this check is asked about.
        // The reason (when known, issue #6356) names the file that failed to load, so an operator does not have
        // to go hunting through the server log for it.
        final String reason = type.getEngineUnavailableReason();
        addWarning("timeseries '" + type.getName() + "': the storage engine is not initialised, so none of its "
            + "files could be read" + (reason != null ? ": " + reason : ""));
        corrupted.add(type.getName());
        continue;
      }

      try {
        // ONE walk over the type's shards, not three: the report carries the totals this pass publishes alongside
        // the findings, and the totals are read inside the SAME lock window each shard's mutable-half check
        // already runs in - so the numbers describe one instant, not a second and third walk over the same
        // shards. The sealed-half findings do not share that window (issue #6406 item 1: they are fanned out
        // across the type's own pool, after every shard's mutable half has already run) - see
        // TimeSeriesEngine.checkIntegrity's own javadoc for what that trades away and why it is still safe.
        final TimeSeriesEngine.IntegrityReport report = engine.checkIntegrity(options);

        totalShards += report.shards();
        totalSamples += report.samples();
        totalSealedBlocks += report.sealedBlocks();

        if (!report.problems().isEmpty()) {
          corrupted.add(type.getName());
          for (final String problem : report.problems())
            addWarning("timeseries '" + type.getName() + "': " + problem);
        }

        // Kept out of autoFix, which is the RECORD action count (#6136) and has never included anything that is
        // not a removed record or a pruned index entry. A header rewritten from the pages it describes is neither.
        totalRepairs += report.repairs().size();
        for (final String repair : report.repairs())
          ((LinkedHashSet<String>) result.get("timeSeriesRepairs")).add("timeseries '" + type.getName() + "': " + repair);
      } catch (final Exception e) {
        // Same shape as the index arm: a check that cannot complete is itself a finding, never a reason to
        // abandon the rest of the run.
        addWarning("timeseries '" + type.getName() + "': integrity check failed: " + e.getMessage());
        corrupted.add(type.getName());
      }
    }

    ((LinkedHashSet<String>) result.get("corruptedTimeSeries")).addAll(corrupted);
    result.put("totalTimeSeriesTypes", (long) timeSeriesTypes.size());
    result.put("totalTimeSeriesShards", totalShards);
    result.put("totalTimeSeriesSamples", totalSamples);
    result.put("totalTimeSeriesSealedBlocks", totalSealedBlocks);
    result.put("repairedTimeSeries", totalRepairs);

    stepComplete();
  }

  /**
   * Removes the records this pass flagged corrupted, counting them into {@code autoFix} and {@code removedRecords}.
   * <p>
   * Counts a repair only once the delete and its counter delta have both succeeded, and counts nothing for a record
   * that was already gone. {@code GraphDatabaseChecker}'s vertex and edge arms used to differ here - they counted
   * BEFORE attempting the delete, so a record they then failed to remove was still reported as fixed - and #6128
   * aligned them on this one: {@code autoFix} is what an operator reads to decide whether the run did anything, and
   * a number that includes failed deletes cannot answer that.
   * <p>
   * This is not merely tidiness, and it is not optional. A corrupted record's RID goes into
   * {@code corruptedRecords}, which is what {@link #check()} turns into {@code affectedBuckets}, and every index on
   * an affected bucket is then dropped and rebuilt. The rebuild's own bucket scan re-reads every record in it, so a
   * corrupt record LEFT IN PLACE is met a second time by {@code LSMTreeIndex.build}, whose error callback
   * propagates rather than logging (deliberately - a swallowed failure would leave the index silently incomplete).
   * That exception escaped {@link #check()} with the drop already committed, which destroyed the index and
   * abandoned the rest of the run. The document arms used to flag without deleting and were the only way to reach
   * that state; {@link #rebuildFailureStatus} now contains the damage if a rebuild fails for some other reason,
   * but not creating the state in the first place is the actual fix.
   * <p>
   * Deletes through the bucket rather than {@code database.deleteRecord}: the record cannot be materialised - that
   * is what "corrupted" means here - so there is nothing to hand the record-level API, and its index entries are
   * about to be regenerated from scratch by the rebuild anyway. Same call the graph arms use.
   */
  private void deleteCorruptedRecords(final List<RID> toDelete) {
    for (final RID rid : toDelete) {
      try {
        final Bucket bucket = database.getSchema().getBucketById(rid.getBucketId());
        // See GraphDatabaseChecker.deleteCorruptedRecord: escalates to a force delete for the one failure force
        // exists to clear, a structurally broken chunk chain, which a plain delete reports as a retry signal.
        if (bucket instanceof LocalBucket localBucket)
          localBucket.deleteCorruptedRecord(rid);
        else
          bucket.deleteRecord(rid);
        // Mirror the accounting in LocalDatabase.cascadeDeleteExternalValues (and in checkExternalProperties just
        // below) so count() stays consistent: LocalBucket.deleteRecord does NOT touch cachedRecordCount, and
        // count(*) reads that counter rather than scanning. Without this the type keeps reporting the deleted
        // record until something else recomputes the counter - which a full-scope run happens to do in
        // checkBuckets, but the RECORD scope deliberately skips, so the same repair would report two different
        // counts depending on the scope it was asked for.
        database.getTransaction().updateBucketRecordDelta(rid.getBucketId(), -1);
        result.put("autoFix", (Long) result.get("autoFix") + 1);
        // The per-kind arm of the same repair (issue #6136, item 3): this arm only ever deletes, so its whole
        // contribution to autoFix is a deleted record.
        result.put("removedRecords", (Long) result.get("removedRecords") + 1);
        // Same reason as mergeDeletedRecords: a removal nobody lists cannot be audited. Bounded - see
        // addDeletedAfterFix, which owns the cap for both writers in this class.
        addDeletedAfterFix(rid);
      } catch (final RecordNotFoundException e) {
        // ALREADY GONE
      } catch (final Exception e) {
        addWarning("document " + rid + " cannot be removed (error: " + e.getMessage() + ")");
      }
    }
  }

  /**
   * Compresses the pages of every bucket in the {@link #setTypes}/{@link #setBuckets} scope, committing a batch of pages at a time,
   * outside the caller's transaction (issue #11781): it used to roll that transaction back.
   */
  public void compress() {
    OutsideCallerTransaction.execute(database, "CompressDatabase", true, () -> {
      compressOutsideAnyTransaction();
      return null;
    });
  }

  /**
   * The buckets {@code COMPRESS} rewrites (it used to rewrite all of them, whatever the scope). {@code TYPE} covers every bucket
   * holding the storage of a named type: its own, the external-property ones and, for a vertex type, the edge-list and super-node
   * stripe ones. {@code BUCKET} covers the named buckets only. Both together intersect, as in the bucket check.
   */
  private List<LocalBucket> bucketsToCompress() {
    final Schema schema = database.getSchema();
    final List<LocalBucket> result = new ArrayList<>();
    for (final Bucket bucket : schema.getBuckets()) {
      if (buckets != null && !buckets.isEmpty() && !buckets.contains(bucket.getName()))
        continue;

      if (types != null && !types.isEmpty()) {
        final DocumentType type = schema.getInvolvedTypeByBucketId(bucket.getFileId());
        if (type == null || !types.contains(type.getName()))
          continue;
      }

      result.add((LocalBucket) bucket);
    }
    return result;
  }

  private void compressOutsideAnyTransaction() {
    final List<LocalBucket> bucketsToCompress = bucketsToCompress();

    long totalPagesToCompress = 0;
    for (final LocalBucket bucket : bucketsToCompress)
      totalPagesToCompress += bucket.getTotalPages();
    stepBegin("Compressing buckets", totalPagesToCompress);

    // Issue #6128 (4): the hardcoded 10 made COMPRESS unusable on a replicated database. Every commit is a Raft
    // consensus round trip, so ten pages per transaction means one round trip per ten pages - millions of them on a
    // database of any size, which is not a slow operation but one that does not finish. Reusing the repair budget
    // rather than adding a second knob: it answers the same question ("how many pages may one CHECK DATABASE
    // transaction accumulate"), and at its 256 default this is a 25x reduction in round trips while staying well
    // under the appendBufferSize the entry has to fit in. Guarded so a 0 (batching disabled) does not turn into a
    // single transaction over every page in the database, which is the one outcome nobody wants here.
    final int budget = database.getConfiguration()
        .getValueAsInteger(GlobalConfiguration.CHECK_DATABASE_REPAIR_BATCH_PAGES);
    final int pageTxBatch = budget > 0 ? budget : 10;
    int pageBatch = 0;

    for (final LocalBucket bucket : bucketsToCompress) {
      database.begin();

      final int pages = bucket.getTotalPages();
      for (int i = 0; i < pages; i++) {
        try {
          final MutablePage page = database.getTransaction()
              .getPageToModify(new PageId(database, bucket.getFileId(), i), bucket.getPageSize(), false);

          bucket.compressPage(page, true);

          ++pageBatch;

          if (pageBatch >= pageTxBatch) {
            database.commit();
            database.begin();
            pageBatch = 0;
          }

        } catch (IOException e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on loading page %d of bucket %s", e, i, bucket.getName());
        }
        stepTick();
      }

      database.commit();
    }

    stepComplete();
  }

  /**
   * #5680: the RECORD-scoped records grouped by the type that owns their bucket, in insertion order (so the step
   * sequence a caller sees is the order the RIDs were given). A RID whose bucket belongs to no type is grouped
   * under a null key and reported as such by {@link #checkScopedRecords(Map)}.
   */
  private Map<DocumentType, List<RID>> groupRecordsByType() {
    final Map<DocumentType, List<RID>> byType = new LinkedHashMap<>();
    for (final RID rid : records)
      byType.computeIfAbsent(database.getSchema().getTypeByBucketId(rid.getBucketId()), k -> new ArrayList<>()).add(rid);
    return byType;
  }

  /**
   * #5680: runs the per-type check over the RECORD scope only. Each group is dispatched to the same worker the
   * type-wide run uses, so a listed vertex gets the identical connectivity check and, in fix mode, the identical
   * rebuild of its edge list from the surviving edge records.
   */
  private void checkScopedRecords(final Map<DocumentType, List<RID>> scoped) {
    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Checking %d record(s)...", null, records.size());

    for (final Map.Entry<DocumentType, List<RID>> entry : scoped.entrySet()) {
      final DocumentType type = entry.getKey();
      final List<RID> rids = entry.getValue();

      // NOTE on currentStep: each arm below owns its own bump, deliberately. The graph arms pass a FIXED value
      // into the nested GraphDatabaseChecker, so they bump it here; the no-type and document arms go through
      // stepBegin, which bumps it itself. Bumping once up front for every arm double-counted those groups and
      // reported "step 3 of 2" as soon as the RID list contained a plain document (totalSteps budgets one step
      // per group).

      if (type == null) {
        // stepBegin (which owns the currentStep bump) rather than a bare ++currentStep: this arm otherwise
        // advanced the step counter without ever naming the step, so a progress poller saw it go by blank.
        stepBegin("Checking records of no known type", rids.size());
        // The bucket belongs to no type (an internal file, or a RID the caller invented). Capped like every other
        // warning source: a caller passing thousands of bogus RIDs must not blow past maxWarnings.
        for (final RID rid : rids) {
          addWarning("record " + rid + " does not belong to any type");
          stepTick();
        }
        stepComplete();
        continue;
      }

      if (!(type instanceof LocalEdgeType) && !(type instanceof LocalVertexType)) {
        checkScopedDocuments(type, rids);
        continue;
      }

      ++currentStep;

      final int currentWarnings = ((LinkedHashSet<String>) result.get("warnings")).size();
      final int currentCorrupted = ((LinkedHashSet<RID>) result.get("corruptedRecords")).size();
      final GraphDatabaseChecker graphChecker = new GraphDatabaseChecker(database).setLinkedEdgesCollector(linkedEdges)
          .setProgress(progressCallback, "Checking records of '" + type.getName() + "'", currentStep, totalSteps);

      final Map<String, Object> stats;
      if (type instanceof LocalEdgeType)
        stats = graphChecker.checkEdges(type.getName(), rids, fix, deleteOrphanEdgeRecords, verboseLevel,
            Math.max(0, maxWarnings - currentWarnings), Math.max(0, maxWarnings - currentCorrupted));
      else
        stats = graphChecker.checkVertices(type.getName(), rids, fix, verboseLevel,
            Math.max(0, maxWarnings - currentWarnings), Math.max(0, maxWarnings - currentCorrupted));

      updateStats(stats);
      ((LinkedHashSet<String>) result.get("warnings")).addAll((Collection<String>) stats.get("warnings"));
      ((LinkedHashSet<RID>) result.get("corruptedRecords")).addAll((Collection<RID>) stats.get("corruptedRecords"));
      mergeUnreachableEdgeRecords(stats);
      mergeUnreadableStripeDirectories(stats);
      mergeDeletedRecords(stats);
      mergeMissingReferences((Map<RID, Long>) stats.get("missingReferences"),
          (Map<RID, String>) stats.get("missingReferenceErrors"));
    }
  }

  /**
   * Records a warning raised by this class itself (as opposed to one merged in from a nested checker), under the same
   * {@link CollectionUtils#addBounded} rule as {@link #addCorrupted}, and - like {@code GraphDatabaseChecker}'s twin -
   * LOGGED when the cap meant it could not be retained, so a capped run does not lose the message silently. Both
   * honour {@code verboseLevel == 0} as "the caller asked for no logging"; before #5773 only this one did, so the
   * same dropped message was audible from one arm and silent from the other. The retained set and
   * {@code totalWarnings} still report how many were dropped either way.
   * <p>
   * #5764: shared with the type-wide {@link #checkDocuments}, which used to bypass the totals and the cap.
   * <p>
   * #5773: de-duplicated, where it used to count occurrences. The retained {@code warnings} is a {@code Set}, so two
   * findings that render to the same message have always collapsed to one line; the total counted both, which made it
   * exceed the retained size on a run nowhere near its cap. Both sides now answer "distinct messages".
   * <p>
   * The one residual: a message produced identically by two DIFFERENT sub-checks (each {@code GraphDatabaseChecker}
   * keeps its own set, and {@link #updateStats} sums their totals while the sets are union-ed here) is still
   * retained once and counted twice. Reachable only for the few messages that carry no RID - "reconnected N
   * outgoing edges" for two types that reconnected the same N - and closing it would mean threading a dropped-count
   * out of every sub-check instead of a total, which buys nothing an operator reads.
   */
  private void addWarning(final String warning) {
    final LinkedHashSet<String> warnings = (LinkedHashSet<String>) result.get("warnings");
    final CollectionUtils.BoundedAdd outcome = CollectionUtils.addBounded(warnings, maxWarnings, warning);
    if (!outcome.isFirstSighting())
      return;
    if (outcome == CollectionUtils.BoundedAdd.DROPPED && verboseLevel > 0)
      LogManager.instance().log(this, Level.WARNING, "- " + warning);
    result.put("totalWarnings", (Long) result.get("totalWarnings") + 1);
  }

  /**
   * Flags a record as corrupted under {@link CollectionUtils#addBounded}, which documents the retain-and-de-duplicate
   * rule itself: exact while under the cap, degrading past it only for RIDs the cap refused to retain. Neither caller
   * of THIS one reaches the degraded case today - the type-wide bucket scan visits each RID once, and the RECORD scope
   * is a {@link Set}, so a duplicate cannot survive as far as {@link #groupRecordsByType()}.
   * <p>
   * #5773: there used to be four hand-written copies of that rule across this class and
   * {@link GraphDatabaseChecker}, and two of them disagreed past the cap - the graph one incremented unconditionally
   * there, so a RID still present in its retained set was counted again. That case IS reachable (its
   * {@code checkEdges} flags one RID twice for an edge whose endpoints are both gone). Extracting the rule is what
   * keeps them from drifting apart again; do not re-inline it.
   * <p>
   * The cap is {@code maxWarnings} because that is the only bound this class has; the {@code maxCorrupted} the
   * graph arms take is a separate knob {@link GraphDatabaseChecker} owns, and it is passed the remaining budget
   * from this same field by {@link #checkScopedRecords}. Two names, one setting.
   */
  private void addCorrupted(final RID rid) {
    if (CollectionUtils.addBounded((LinkedHashSet<RID>) result.get("corruptedRecords"), maxWarnings, rid)
        .isFirstSighting())
      result.put("totalCorruptedRecords", (Long) result.get("totalCorruptedRecords") + 1);
  }

  /**
   * The document arm of the RECORD scope: the same "does it load as a document" check {@link #checkDocuments} does,
   * over the RIDs named instead of over every bucket of the type. Since #5764 the two report a finding identically
   * - same message, same totals, same cap - so a corrupt document reads the same whichever path found it.
   */
  private void checkScopedDocuments(final DocumentType type, final List<RID> rids) {
    stepBegin("Checking records of '" + type.getName() + "'", rids.size());

    final List<RID> toDelete = new ArrayList<>();

    database.begin();
    try {
      for (final RID rid : rids) {
        try {
          database.lookupByRID(rid, true).asDocument(true);
        } catch (final RecordNotFoundException e) {
          // Not corruption: flagging it would put this bucket into affectedBuckets and have FIX drop and rebuild
          // every index on it - see the same guard in GraphDatabaseChecker's scoped arms.
          addWarning("document " + rid + " does not exist");
        } catch (final Exception e) {
          addWarning("document " + rid + " cannot be loaded");
          addCorrupted(rid);
          if (fix)
            toDelete.add(rid);
        }
        stepTick();
      }

      // Same removal as the type-wide arm, for the same reason: this scope also feeds affectedBuckets, so a
      // corrupt record left here would be met again by the rebuild that its own flagging triggers.
      deleteCorruptedRecords(toDelete);

    } finally {
      database.commit();
    }

    stepComplete();
  }

  private void finishLinkedEdges() {
    if (linkedEdges == null)
      return;
    result.putAll(linkedEdges.finishLinkedEdges());
    linkedEdges = null;
  }

  private void checkEdges(final List<DocumentType> edgeTypes) {
    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Checking edges...");

    for (final DocumentType type : edgeTypes) {
      ++currentStep;

      final int currentWarnings = ((LinkedHashSet<String>) result.get("warnings")).size();
      final int currentCorrupted = ((LinkedHashSet<RID>) result.get("corruptedRecords")).size();
      final Map<String, Object> stats = new GraphDatabaseChecker(database).setLinkedEdgesCollector(linkedEdges)
          .setProgress(progressCallback, "Checking edges '" + type.getName() + "'", currentStep, totalSteps)
          .checkEdges(type.getName(), null, fix, deleteOrphanEdgeRecords, verboseLevel,
              Math.max(0, maxWarnings - currentWarnings), Math.max(0, maxWarnings - currentCorrupted));

      updateStats(stats);

      ((LinkedHashSet<String>) result.get("warnings")).addAll((Collection<String>) stats.get("warnings"));
      ((LinkedHashSet<RID>) result.get("corruptedRecords")).addAll((Collection<RID>) stats.get("corruptedRecords"));
      mergeUnreachableEdgeRecords(stats);
      mergeUnreadableStripeDirectories(stats);
      mergeDeletedRecords(stats);
      mergeMissingReferences((Map<RID, Long>) stats.get("missingReferences"),
          (Map<RID, String>) stats.get("missingReferenceErrors"));
    }
  }

  private void checkVertices(final List<DocumentType> vertexTypes) {
    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Checking vertices...");

    for (final DocumentType type : vertexTypes) {
      ++currentStep;

      final int currentWarnings = ((LinkedHashSet<String>) result.get("warnings")).size();
      final int currentCorrupted = ((LinkedHashSet<RID>) result.get("corruptedRecords")).size();
      final Map<String, Object> stats = new GraphDatabaseChecker(database).setLinkedEdgesCollector(linkedEdges)
          .setProgress(progressCallback, "Checking vertices '" + type.getName() + "'", currentStep, totalSteps)
          .checkVertices(type.getName(), fix, verboseLevel,
              Math.max(0, maxWarnings - currentWarnings), Math.max(0, maxWarnings - currentCorrupted));

      updateStats(stats);

      ((LinkedHashSet<String>) result.get("warnings")).addAll((Collection<String>) stats.get("warnings"));
      ((LinkedHashSet<RID>) result.get("corruptedRecords")).addAll((Collection<RID>) stats.get("corruptedRecords"));
      mergeUnreadableStripeDirectories(stats);
      mergeDeletedRecords(stats);
      mergeMissingReferences((Map<RID, Long>) stats.get("missingReferences"),
          (Map<RID, String>) stats.get("missingReferenceErrors"));
    }
  }

  public DatabaseChecker setVerboseLevel(final int verboseLevel) {
    this.verboseLevel = verboseLevel;
    return this;
  }

  /**
   * Restricts the check to these records (#5680). A null or empty set means "no record scope" - the check runs
   * over the whole database, or over whatever {@link #setTypes}/{@link #setBuckets} narrowed it to.
   * <p>
   * A set that is NOT empty but contains only nulls is REFUSED rather than treated as "no scope". Silently
   * dropping them would widen a call that explicitly named records into a full-database scan, which on a large
   * database is enormously more expensive than what was asked for and is the one outcome such a caller cannot
   * have wanted. The guard lives here rather than only in the SQL layer because this is the public entry point,
   * and it is the last place that can still tell "named records, none usable" from "named no records" - once the
   * nulls are dropped the two are indistinguishable.
   */
  public DatabaseChecker setRecords(final Set<RID> records) {
    if (records == null || records.isEmpty()) {
      this.records = Collections.emptySet();
      // Reset too: this is public API and can be called more than once, so a count left over from an earlier
      // call must not survive into a run that has no record scope at all.
      this.droppedRecords = 0;
      return this;
    }
    // LinkedHashSet: the grouping below (and so the reported step order) follows the order the RIDs were given.
    // Nulls are dropped rather than trusted away: Rid.toRecordId() answers null for a non-literal RID form, which
    // groupRecordsByType would meet as an NPE on getBucketId().
    final LinkedHashSet<RID> copy = new LinkedHashSet<>(records.size());
    for (final RID rid : records)
      if (rid != null)
        copy.add(rid);

    // A PARTIAL drop narrows the scope rather than widening it, so it is not refused - but it is not swallowed
    // either: a caller who mistyped one of several RIDs would otherwise get a clean report for a check that
    // quietly skipped it. Surfaced as a warning by check().
    this.droppedRecords = records.size() - copy.size();

    if (copy.isEmpty())
      // Deliberately no count: a Set collapses every null-resolving RID into one element, so any number quoted
      // here would be wrong for a multi-RID statement.
      throw new IllegalArgumentException("CHECK DATABASE RECORD: none of the records given resolves to a RID");

    this.records = copy;
    return this;
  }

  public DatabaseChecker setBuckets(final Set<Object> buckets) {
    this.buckets = buckets;
    return this;
  }

  public DatabaseChecker setTypes(final Set<String> types) {
    this.types = types;
    return this;
  }

  public DatabaseChecker setFix(final boolean fix) {
    this.fix = fix;
    return this;
  }

  public DatabaseChecker setCompress(final boolean compress) {
    this.compress = compress;
    return this;
  }

  /**
   * Opt-in for the checks that have to DECODE the data rather than reconcile what describes it - {@code CHECK
   * DATABASE ... DEEP} (issue #6360).
   * <p>
   * Today only the TimeSeries pass has a tier above its default, and what that tier adds is not more of the same:
   * the default already reads every byte of every sealed store to verify its per-block CRC32s, which proves the
   * bytes are the bytes that were written and proves nothing about whether they mean what the block claims. DEEP
   * decompresses each block and reconciles it against the three claims read paths answer queries from without ever
   * looking at the values - sorted timestamps, per-column min/max/sum, and the distinct tag values block pruning
   * skips on. Each of those, when wrong, produces a wrong ANSWER rather than an error.
   * <p>
   * It is a clause of its own rather than the default because it is the one part of the check whose cost is
   * decompression of the whole dataset rather than a sequential read of it, and because everything it can find is
   * a bug in a writer rather than damage a disk did - the class of thing an operator goes looking for, not the
   * class they run a scheduled check for.
   */
  public DatabaseChecker setDeep(final boolean deep) {
    this.deep = deep;
    return this;
  }

  /**
   * Opt-in for reclaiming ORPHAN EDGE RECORDS (issue #6090): edge records no vertex's adjacency list references.
   * Only meaningful together with {@link #setFix(boolean)}, which performs the removal.
   * <p>
   * SEPARATE FROM {@code FIX} ON PURPOSE, and the reason is a data-loss path rather than a taste for options. The
   * detection cannot distinguish "this record is garbage a failed load left behind" from "this vertex lost its
   * head-chunk pointer, so its perfectly good edges look unreferenced" - a null head chunk reads exactly like a
   * vertex with no edges. In the second case the edge records are the ONLY surviving description of that
   * adjacency and the thing {@code RESTORE VERTEX} rebuilds it from, so a repair that deletes them by default
   * would turn a recoverable database into an unrecoverable one. Reporting is therefore always on; removing is
   * always asked for.
   * <p>
   * Without this opt-in a plain {@code FIX} RELINKS them instead (issue #10741): an orphan's {@code @out} and
   * {@code @in} name live vertices, so the record goes back into the OUT list of the first and, for a bidirectional
   * type, the IN list of the second. That is right in both cases the detection cannot tell apart - the committed edges of
   * a {@code GraphBatch} killed before {@code close()} linked them, and the edges of a vertex that lost its head-chunk
   * pointer - and loses nothing even for garbage, which {@code countType()} and a scan of the type already return.
   */
  public DatabaseChecker setDeleteOrphanEdgeRecords(final boolean deleteOrphanEdgeRecords) {
    this.deleteOrphanEdgeRecords = deleteOrphanEdgeRecords;
    return this;
  }

  /**
   * Opt-in for reclaiming unreferenced files (issue #6189): the operator-triggered alternative to the automatic,
   * inferred reclaim that issue #6189 explicitly did NOT take (see that issue for the full argument against it).
   * Only meaningful together with {@link #setFix(boolean)}, which performs the removal.
   * <p>
   * Deletes exactly the files {@link UnreferencedFiles#scan} already proves under
   * {@link UnreferencedFiles.Kind#NO_SCHEMA_COMPONENT} - nothing in the schema names them, so a raw file delete
   * can never leave a dangling schema reference. The other two shapes {@code UnreferencedFiles} can prove,
   * {@link UnreferencedFiles.Kind#UNOWNED_BUCKET} and {@link UnreferencedFiles.Kind#UNOWNED_INDEX}, are registered
   * schema components; reclaiming those safely means unregistering the component, not only deleting its file, and
   * stays a manual {@code DROP BUCKET} / index-tooling operation the finding's reason already names.
   * <p>
   * SEPARATE FROM {@code FIX} ON PURPOSE, for the same reason {@link #setDeleteOrphanEdgeRecords} is: reporting a
   * finding is always safe, deleting is a step an operator has to ask for explicitly, on the node they chose to run
   * this on. This runs against whatever {@link DatabaseInternal} this checker was constructed with - it does not
   * itself target a specific node of a cluster.
   */
  public DatabaseChecker setReclaimUnreferencedFiles(final boolean reclaimUnreferencedFiles) {
    this.reclaimUnreferencedFiles = reclaimUnreferencedFiles;
    return this;
  }

  /**
   * Opt-in for removing the records that do not satisfy their own type's existence constraints (issue #7952) -
   * the ones {@link #checkConstraints} reports under {@code constraintViolatingRecords}. Only meaningful together
   * with {@link #setFix(boolean)}, which performs the removal.
   * <p>
   * SEPARATE FROM {@code FIX} ON PURPOSE, and here the argument is sharper than for the two clauses above, because
   * one of the ways to reach this state is entirely legitimate. A record can violate an existence constraint for
   * three quite different reasons:
   * <ul>
   *   <li>an openCypher statement that created it provisionally and died before its end-of-statement check
   *   ({@code DeferredExistenceChecks}, issue #7952) - genuinely half-written, nobody wants it;</li>
   *   <li>a {@code RESTORE} that predates validation (issue #6127);</li>
   *   <li>a SCHEMA CHANGE that no existing record was measured against: {@code ALTER PROPERTY ... MANDATORY TRUE}
   *   on a type that already holds records, which does not validate them, or renaming a {@code MANDATORY} property,
   *   which relabels the schema and leaves every record that predates it carrying the old name (#7589). Every
   *   existing record instantly becomes a finding, while holding data that is exactly as real as it was the day
   *   before the DDL ran.</li>
   * </ul>
   * The scan cannot tell them apart, because the state they leave is identical: that is the whole reason the scan
   * can find the first one at all. A {@code FIX} that deleted by default would answer the third case by destroying
   * the type's entire contents. Reporting is therefore always on; removing is always asked for.
   * <p>
   * The other repair needs no clause and is usually the right one: a single {@code UPDATE} supplying every missing
   * property completes the record in place. It has to be a single one - the write path validates the whole
   * document, so supplying two missing mandatory properties in two statements fails on the first.
   */
  public DatabaseChecker setDeleteInvalidRecords(final boolean deleteInvalidRecords) {
    this.deleteInvalidRecords = deleteInvalidRecords;
    return this;
  }

  DatabaseChecker setInvalidRecordsPerRepairPass(final int invalidRecordsPerRepairPass) {
    this.invalidRecordsPerRepairPass = invalidRecordsPerRepairPass;
    return this;
  }

  public DatabaseChecker setMaxWarnings(final int maxWarnings) {
    this.maxWarnings = maxWarnings;
    return this;
  }

  /**
   * Installs a receiver for step-by-step progress of the whole check (issue #5372). The step plan is computed
   * upfront in {@link #check()}; emissions are throttled to integer-percentage changes so the callback is
   * never on the hot path.
   */
  public DatabaseChecker setProgressCallback(final ProgressCallback progressCallback) {
    this.progressCallback = progressCallback;
    return this;
  }

  /** Starts a new step of the plan and emits it immediately so pollers see the transition right away. */
  private void stepBegin(final String name, final long total) {
    ++currentStep;
    currentStepName = name;
    stepDone = 0;
    stepTotal = total;
    lastReportedPct = -1;
    if (progressCallback != null)
      progressCallback.onProgress(currentStepName, currentStep, totalSteps, 0, total);
  }

  /** One unit of work done in the current step; emits only when the integer percentage changes. */
  private void stepTick() {
    if (progressCallback == null)
      return;
    ++stepDone;
    if (stepTotal > 0 && stepDone > stepTotal)
      stepDone = stepTotal; // COUNT DRIFT (concurrent writes, placeholders): clamp, never report over 100%
    final int pct = stepTotal > 0 ? (int) (stepDone * 100 / stepTotal) : (int) (stepDone >>> 13);
    if (pct != lastReportedPct) {
      lastReportedPct = pct;
      progressCallback.onProgress(currentStepName, currentStep, totalSteps, stepDone, stepTotal);
    }
  }

  /** Emits the current step as finished (done == total). */
  private void stepComplete() {
    if (progressCallback == null)
      return;
    if (stepTotal > 0)
      stepDone = stepTotal;
    progressCallback.onProgress(currentStepName, currentStep, totalSteps, stepDone, stepTotal > 0 ? stepTotal : stepDone);
  }

  /**
   * Reports the paginated files this node holds that no schema component claims (issue #6143), and - only when both
   * {@link #fix} and {@link #reclaimUnreferencedFiles} were asked for - deletes the ones it can prove safe to delete
   * (issue #6189).
   * <p>
   * The finding is always logged (verbosity permitting) and recorded in the {@code unreferencedFiles} result key
   * BEFORE any deletion runs, so an operator who reads the log or the result sees what was found before what was
   * removed - "the finding printed first" is a code-order guarantee here, not merely a documentation claim.
   * <p>
   * REPORTED AS ITS OWN RESULT KEY, NOT AS A WARNING, and the distinction is not cosmetic. A warning here means the
   * data is suspect; an unreferenced file is not a defect in the data at all - nothing is corrupt, nothing is lost,
   * and the state is one a supported operation produces (a bucket created with CREATE BUCKET and not yet given to a
   * type is exactly this shape, and so is the file left by an index construction that refused its own arguments).
   * Folding it into {@code warnings} would also redefine what a clean database is for every caller that treats an
   * empty warning list as the definition, {@code TestHelper.checkDatabaseIntegrity} among them.
   * <p>
   * The principal producer is a replicated schema session that shipped instalments and then lost leadership: it can
   * no longer submit the compensating removal, so the files its instalments created stay on the other nodes with
   * nothing referencing them. Only the node that ran the session logs anything about it, and this check runs on the
   * LEADER for a replicated database, so a clean result here does not certify the followers - the same caveat
   * {@code checkedNodeScope} already carries for the rest of the run. Each node also publishes its own count as the
   * {@code arcadedb.ha.schema.unreferenced_files} gauge, which is how an operator finds the node that holds them.
   * <p>
   * NOT LIMITED BY THE TYPE/BUCKET SCOPE, unlike everything else in this branch, and it cannot be: "no schema
   * component claims this file" is a property of the whole schema, not of a type, so narrowing it would mean
   * answering a different question - and the answer would be wrong, since a type that does not claim the file says
   * nothing about whether another one does. A scoped run therefore reports findings from outside its scope, which
   * the warning says. Same shape as the COMPRESS caveat above, and the reason both are stated rather than left to
   * surprise someone.
   * <p>
   * The SCAN always runs, and only the log line honours {@code verboseLevel}: the result key has to be truthful on
   * every run, because a caller reading {@code unreferencedFiles} as empty must be able to conclude there are none
   * rather than that the run was quiet. It is in-memory with no I/O, so running it unconditionally costs nothing
   * worth gating.
   * <p>
   * No progress step: it reads in-memory registries with no I/O, so it is over before a poller could observe it,
   * and giving it one would change the step plan every existing progress test asserts.
   */
  private void checkUnreferencedFiles() {
    final List<UnreferencedFiles.UnreferencedFile> unreferenced = UnreferencedFiles.scan(database);
    if (unreferenced.isEmpty())
      return;

    final LinkedHashSet<String> reported = (LinkedHashSet<String>) result.get("unreferencedFiles");
    for (final UnreferencedFiles.UnreferencedFile file : unreferenced)
      reported.add(file.toString());

    final boolean reclaiming = fix && reclaimUnreferencedFiles;

    if (verboseLevel >= 1) {
      // The log line names at most this many. The full list is always in the result key, which is a collection a
      // caller can read; embedding all of it here would put an unbounded line in the log.
      final StringBuilder names = new StringBuilder();
      for (int i = 0; i < unreferenced.size() && i < LOGGED_UNREFERENCED_FILES; i++) {
        if (i > 0)
          names.append(", ");
        names.append(unreferenced.get(i).fileName());
      }
      if (unreferenced.size() > LOGGED_UNREFERENCED_FILES)
        names.append(" and ").append(unreferenced.size() - LOGGED_UNREFERENCED_FILES)
            .append(" more (see the 'unreferencedFiles' result)");

      LogManager.instance().log(this, Level.INFO,
          "%d file(s) on this node are referenced by no schema component (this pass covers the whole database, "
              + "whatever TYPE or BUCKET scope was asked for: a file nothing claims is a property of the schema, "
              + "not of a type): %s. They are inert - no query, index or replication path reads a file the schema "
              + "does not reference - so this costs disk only. %s", null, unreferenced.size(), names,
          reclaiming ?
              "CHECK DATABASE FIX RECLAIM UNREFERENCED FILES was asked for, so the ones this node can prove safe to "
                  + "delete are being reclaimed now" :
              "This check does not remove them; re-run as CHECK DATABASE FIX RECLAIM UNREFERENCED FILES to reclaim "
                  + "the ones it can prove safe to delete, or remove them by hand with the server stopped, after a "
                  + "backup");
    }

    // Logged/recorded above FIRST, deletion (if any) only after: an operator reading the log or the result sees
    // what was found before what was removed.
    if (reclaiming)
      reclaimUnreferencedFiles(unreferenced);
  }

  /**
   * Deletes the {@link UnreferencedFiles.Kind#NO_SCHEMA_COMPONENT} findings from {@code unreferenced} - the only
   * shape a raw file delete can never leave a dangling schema reference behind, because nothing in the schema
   * names it (issue #6189). {@code UNOWNED_BUCKET} and {@code UNOWNED_INDEX} findings are left untouched; see
   * {@link #setReclaimUnreferencedFiles(boolean)} for why.
   * <p>
   * One file's failure does not abort the rest: {@link FileManager#dropFile} can fail independently per file, and a
   * caller reclaiming ten files wants the nine that worked, not none of them because the tenth's I/O failed.
   * <p>
   * {@code unreferenced} is a snapshot {@link UnreferencedFiles#scan} took with no lock, on a database that stays
   * open and writable for the whole of this method: the exact shape this reclaims, "no schema component was ever
   * built for it", is also what a legitimate, still-in-progress instalment sequence looks like before it publishes
   * (see the class doc). So EVERY file is re-verified right here, immediately before its own {@code dropFile} call,
   * rather than trusted from the snapshot - a schema reload landing between the scan and this file's turn in the
   * loop (which the I/O of dropping earlier files in the list only gives more time to) would otherwise mean
   * deleting a file that is, by now, backing a live component. The re-check is one map lookup, so paying it per
   * file costs nothing worth avoiding. It cannot close the window all the way to zero - a reload landing in the
   * gap between this check and the {@code dropFile} two lines below is still possible - only a lock shared with
   * the schema-attach path could do that, which is a separate, larger change this method does not make.
   * <p>
   * Package-private rather than private: the seam a test needs to drive this exact race deterministically, by
   * handing it a finding whose fileId has since gained a real component, instead of only documenting the residual
   * window in a comment (see {@code UnreferencedFilesTest.ReclaimUnreferencedFiles}).
   * <p>
   * The "is it still gone from the schema" check and the "actually drop it" step are two separate calls rather
   * than one, and cannot be otherwise: unregistering a schema component and removing a file are different
   * subsystems with no shared lock to make them atomic together, which is exactly why the window between them is
   * the one residual this method documents rather than closes. The "is it already gone from the FILE MANAGER"
   * check does NOT have that excuse - both the check and the drop are one subsystem - so it is not a separate call
   * at all: {@link FileManager#dropFile} reports whether it found anything to remove, atomically with removing it
   * (issue #6189 review, second round), which is what {@code reclaimed} below trusts instead of a same-effect but
   * racy {@code existsFile} call made before it.
   */
  void reclaimUnreferencedFiles(final List<UnreferencedFiles.UnreferencedFile> unreferenced) {
    final LinkedHashSet<String> reclaimed = (LinkedHashSet<String>) result.get("reclaimedUnreferencedFiles");
    for (final UnreferencedFiles.UnreferencedFile file : unreferenced) {
      if (file.kind() != UnreferencedFiles.Kind.NO_SCHEMA_COMPONENT)
        continue;

      final ComponentFile unreferencedFile = database.getFileManager().getFileIfExists(file.fileId());
      if (unreferencedFile != null && database.getSchema().getEmbedded().isFileOfLostIndex(unreferencedFile.getComponentName()))
        // Issue #16253: the schema names it, the file of an index whose first page is lost. With the file gone the next open would
        // forget the index. The repair of the index, or its drop, removes it
        continue;

      if (database.getSchema().getEmbedded().getFileByIdIfExists(file.fileId()) != null) {
        // A schema component now claims this file id - it stopped being reclaimable sometime after the scan. Skip
        // it rather than delete out from under whatever just attached it; the next CHECK DATABASE run reports its
        // current state.
        addWarning("skipped reclaiming " + file + ": a schema component was attached to it after it was found, so "
            + "it is no longer safe to delete");
        continue;
      }

      try {
        if (!database.getFileManager().dropFile(file.fileId()))
          // Already gone by the time this file's turn came up - e.g. a second RECLAIM run in flight at once, or the
          // file was dropped some other way. dropFile() reports this atomically with checking, so - unlike the
          // schema race above - there is no window left to warn about: whatever removed it already achieved the
          // end state this call wanted, so this is a silent skip, not a warning.
          continue;

        reclaimed.add(file.toString());
        if (verboseLevel >= 1)
          LogManager.instance().log(this, Level.INFO, "reclaimed unreferenced file %s", null, file);
      } catch (final IOException e) {
        addWarning("failed to reclaim unreferenced file " + file + ": " + e.getMessage());
      }
    }
  }

  /**
   * A type in scope that declares at least one existence constraint, paired with the properties carrying it, so the
   * per-record loop walks two or three properties rather than the whole property list of the type (issue #7952).
   * <p>
   * The array component leaves this record with identity-based {@code equals}/{@code hashCode}, which is fine and
   * deliberate: these are only ever iterated, never compared or put in a set.
   */
  private record ConstrainedType(DocumentType type, Property[] properties) {
  }

  /**
   * Reports every record that loads perfectly well but does not satisfy its own type's existence constraints
   * ({@code MANDATORY}, {@code NOTNULL}), and removes it: the pass of a {@code FIX DELETE INVALID RECORDS} run
   * (issue #7952). A run that only reports asks the same question in {@link #checkRecordContent} (issue #7981).
   * <p>
   * <b>Why this pass exists.</b> Until #7945 the state it looks for was structurally impossible: every write path
   * validated before committing, so a record violating its own type's constraints could not reach a bucket. Three
   * things have made it reachable, and the third was never prevented at all:
   * <ul>
   *   <li>an openCypher {@code CREATE}/{@code MERGE} pattern now commits a record that the {@code SET} completing it
   *   has not reached yet, with {@code DeferredExistenceChecks} holding the constraint until the statement ends -
   *   which is what makes the standard {@code MERGE (n:L {id: $id}) SET n.prop = $v} upsert work as it does in
   *   Neo4j. That bookkeeping is an in-memory, thread-bound scope, so a process that dies or a connection that is
   *   killed in that window leaves the incomplete record behind (issue #7952);</li>
   *   <li>{@code RESTORE} could produce one before it started validating (issue #6127);</li>
   *   <li>a schema change no existing record was measured against - {@code ALTER PROPERTY ... MANDATORY TRUE} on a
   *   type that already holds records, or the rename of a {@code MANDATORY} property (#7589) - neither of which
   *   validates what is already there, and neither of which ever did.</li>
   * </ul>
   * A record in that state is not merely untidy: {@code updateRecord} validates the WHOLE document, so every later
   * write to it fails until the missing property is supplied, which makes it read as broken to the application long
   * before anyone thinks to look at the schema. And until this pass nothing in the database could find one -
   * {@code CHECK DATABASE} was purely structural, and not one of its other passes asks a schema question.
   * <p>
   * <b>It needs no bookkeeping of its own, which is the point.</b> The record is, by definition, one that does not
   * satisfy its type's existence constraints, so the database is its own durable trace; an operator can ask the
   * question at any time and the answer does not depend on anything having been recorded while the damage was being
   * done. That is also why one pass covers all three causes above instead of one mechanism covering the first.
   * <p>
   * <b>Free for a database that declares no such constraint.</b> The type list is resolved from the SCHEMA in
   * {@link #check()}, before a record is read: a type with no {@code MANDATORY}/{@code NOTNULL} property is not in
   * it, contributes no step to the plan, and costs nothing. A database with none runs no pass at all.
   * <p>
   * <b>Only the repair walks the constrained types again</b> (issue #7981). A report-only run - the routine one - asks
   * the question during {@link #checkRecordContent}, which decodes every record of every type on every full-scope run
   * anyway, so it costs one property lookup per constrained property of a record already in memory rather than a second
   * read-and-deserialise of every record of those types. The REPAIR cannot ride that read: the bounded delete passes
   * below need a scan they own, and they run before {@link #checkBuckets}, which recomputes the counters they change.
   * <p>
   * <b>A finding is NOT corruption</b> and is deliberately kept out of {@code corruptedRecords}: that set feeds
   * {@code affectedBuckets}, so filing it there would drop and rebuild every index on the record's bucket for a
   * record that reads, deserialises and indexes correctly.
   * <p>
   * <b>Scoped by TYPE and by nothing else</b>, exactly like the per-type record passes: {@code BUCKET} narrows the
   * bucket-level pass, not this one, and a {@code RECORD} scope goes to {@link #checkScopedConstraints} instead.
   */
  private void checkConstraints(final List<ConstrainedType> constrainedTypes) {
    if (constrainedTypes.isEmpty())
      return;

    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Checking existence constraints...");

    // An ESTIMATE, and only ever the progress bar's: countType reads the maintained bucket counters rather than
    // scanning, so it is cheap and can lag reality after some repair sequences. Nothing here is decided by it.
    long total = 0;
    for (final ConstrainedType constrained : constrainedTypes)
      total += database.countType(constrained.type().getName(), false);

    stepBegin("Checking existence constraints", total);

    long resolved = 0;

    for (final ConstrainedType constrained : constrainedTypes) {
      final DocumentType type = constrained.type();

      for (final Bucket bucket : type.getBuckets(false))
        resolved += checkConstraintsOfBucket(type, constrained.properties(), bucket);
    }

    if ((Long) result.get("totalConstraintViolations") > resolved)
      // ONE summary line rather than a repair instruction repeated on every per-record warning: both repairs apply
      // to all of them, and which one is right depends on whether the records hold data - a question the operator
      // can answer and this pass cannot. Keyed on what is STILL in that state rather than on whether the removal
      // was asked for, so a run whose deletes partly failed says so instead of implying it cleared everything.
      addWarning(CONSTRAINT_VIOLATIONS_REMAIN_WARNING);

    stepComplete();
  }

  /**
   * The existence-constraint pass over ONE bucket, in as many passes over it as the repair needs (issue #7952).
   * <p>
   * <b>Why a loop.</b> A pass cannot delete from inside the scan - {@code LocalBucket.scan} walks the very pages a
   * delete rewrites - so it collects first and removes after, and what it collects is bounded by
   * {@link #INVALID_RECORDS_PER_REPAIR_PASS} so the collecting cannot exhaust the heap. A bucket with more
   * violations than one pass may hold therefore gets another pass, which is what keeps the bound from costing
   * completeness: an operator who asked for these records to go does not get some of them removed and no word about
   * the rest.
   * <p>
   * ONLY THE FIRST PASS REPORTS, and that is not cosmetic: {@link #addConstraintViolation} counts a first sighting,
   * and past the reporting cap the set it de-duplicates against can no longer recognise a RID it was not allowed to
   * retain - so a re-scan would count those records a second time and publish a total larger than the number of
   * records that exist. The first pass sees every record and owns the findings and the progress ticks; the ones
   * after it only collect.
   * <p>
   * <b>Each pass RESUMES where the last one stopped collecting</b>, which is what makes the loop both terminate and
   * finish the job. {@code LocalBucket.scan} visits positions in strictly ascending order (page by page, slot by
   * slot), so the highest position a pass queued is a watermark: the next pass skips everything at or below it -
   * before deserialising, so a skip is a comparison and not a read - and collects what follows.
   * <p>
   * The obvious alternative, going round again whenever the last pass DELETED something, is what this replaced and
   * it was wrong in both directions (PR review). A batch that deleted nothing stopped the loop even though records
   * it never reached were still removable - a {@code beforeDelete} listener vetoing the first batch abandoned every
   * record behind it - and a batch whose records were all left in place would otherwise have been re-collected for
   * ever. A watermark has neither problem: it advances on every full pass whatever the deletes did, so the loop is
   * bounded by the number of violating records and a record nothing can remove is passed over rather than retried.
   *
   * @return how many records are no longer violating - see {@link #deleteConstraintViolatingRecords}
   */
  private long checkConstraintsOfBucket(final DocumentType type, final Property[] constrained, final Bucket bucket) {
    long resolved = 0;
    boolean reportFindings = true;
    // Positions at or below this have had their turn: queued by an earlier pass, and then deleted, left in place
    // because they no longer violated, or refused. None of them is this loop's business again.
    long collectedUpTo = -1;

    while (true) {
      final BucketPositions toDelete = new BucketPositions(invalidRecordsPerRepairPass);
      final boolean report = reportFindings;
      final long resumeAfter = collectedUpTo;
      // The highest position this pass queued, so the next one knows where to carry on from.
      final long[] highestQueued = { resumeAfter };

      // No catch/rollback, matching checkDocuments: the scan writes nothing, so committing and rolling back are the
      // same thing here, and the finally is there to end the transaction on both paths rather than to undo work.
      database.begin();
      try {
        bucket.scan((rid, view) -> {
          // Already had its turn in an earlier pass. Skipped before the record is deserialised, so a later pass
          // costs a walk of the bucket's slots rather than a second read of its records. The reporting pass never
          // skips: it owns the findings and the progress ticks, and it is always the first, so it has nothing to
          // resume after anyway.
          if (!report && rid.getPosition() <= resumeAfter)
            return true;

          try {
            final Document record = database.getRecordFactory().newImmutableRecord(database, type, rid, view, null)
                .asDocument(true);

            for (final Property property : constrained) {
              final String violation = DocumentValidator.describeUnmetExistenceConstraint(record, property);
              if (violation != null) {
                if (report)
                  addConstraintViolation(rid, violation);
                // A position this pass has no room for is one it therefore never deletes, so the record is still
                // in the bucket for the next pass to find - which is what the loop below goes round for. The
                // watermark only moves for a position actually QUEUED, so nothing is skipped over unqueued.
                if (fix && deleteInvalidRecords && rid.getPosition() > resumeAfter && toDelete.add(rid.getPosition()))
                  highestQueued[0] = rid.getPosition();
                // ONE finding per record, like the write path: a record missing two mandatory properties is one
                // incomplete record, not two, and the repair for it is the same either way.
                break;
              }
            }
          } catch (final Exception e) {
            // Unreadable. That is corruption, and checkDocuments/checkVertices/checkEdges have already reported it
            // in their own vocabulary and, under FIX, already removed it. Reporting it again here - in a second
            // vocabulary, about a record that may no longer exist - would only make the report harder to read. FINE
            // rather than silence so someone debugging a record this pass appears to have skipped can see why.
            LogManager.instance().log(this, Level.FINE,
                "Skipped %s in the existence-constraint pass: it cannot be read (reported by the record passes)", e, rid);
          }
          if (report)
            stepTick();
          return true;
        }, null);
      } finally {
        database.commit();
      }

      reportFindings = false;

      resolved += deleteConstraintViolatingRecords(bucket.getFileId(), toDelete);

      // Not full means this pass reached the end of the bucket, so there is nothing left to come back for. The
      // second half is belt and braces against a non-positive budget, which only a test can set: without it a
      // batch that can never hold anything would be "full" at zero and the watermark would never move.
      if (!toDelete.isFull() || highestQueued[0] <= resumeAfter)
        return resolved;

      collectedUpTo = highestQueued[0];
    }
  }

  /**
   * The {@code RECORD}-scoped arm of {@link #checkConstraints}: asks the same question of the records named instead
   * of scanning whole types, so {@code CHECK DATABASE RECORD #12:3} answers "is this record complete?" as well as
   * "is its edge list intact?" (issue #7952).
   * <p>
   * Re-reads each record rather than riding {@link #checkScopedRecords}'s own loads: that arm dispatches vertices
   * and edges into {@code GraphDatabaseChecker}, which materialises them behind its own reporting, and threading a
   * second, unrelated finding through it would spread one question across two classes to save a handful of lookups
   * on a scope whose whole purpose is to be hand-typed.
   */
  private void checkScopedConstraints(final Map<DocumentType, List<RID>> scoped,
      final List<ConstrainedType> constrainedTypes) {
    if (constrainedTypes.isEmpty())
      return;

    // Keyed by NAME, not by the type instance: the group keys come from getTypeByBucketId and the constrained
    // list from getTypes(), and a schema type's identity is its name - relying on two lookups returning the same
    // object would make this arm quietly report nothing if either ever handed back a different one.
    final Map<String, Property[]> byType = new HashMap<>();
    for (final ConstrainedType constrained : constrainedTypes)
      byType.put(constrained.type().getName(), constrained.properties());

    stepBegin("Checking existence constraints", records.size());

    // Keyed by bucket, like the type-wide arm's per-bucket list, because that is what the delete works on - a
    // RECORD scope can name records of several types living in several buckets.
    final Map<Integer, BucketPositions> toDelete = new LinkedHashMap<>();

    database.begin();
    try {
      for (final Map.Entry<DocumentType, List<RID>> entry : scoped.entrySet()) {
        final Property[] constrained = entry.getKey() == null ? null : byType.get(entry.getKey().getName());
        if (constrained == null) {
          // The type declares no existence constraint (or the RID belongs to no type at all, which
          // checkScopedRecords has already reported): nothing to ask, but the step total counted these records.
          for (int i = 0; i < entry.getValue().size(); i++)
            stepTick();
          continue;
        }

        for (final RID rid : entry.getValue()) {
          try {
            final Document record = database.lookupByRID(rid, true).asDocument(true);
            for (final Property property : constrained) {
              final String violation = DocumentValidator.describeUnmetExistenceConstraint(record, property);
              if (violation != null) {
                addConstraintViolation(rid, violation);
                if (fix && deleteInvalidRecords)
                  // Bounded by the SCOPE rather than by INVALID_RECORDS_PER_REPAIR_PASS, and deliberately: this arm
                  // removes only records the statement named, so the operator has already written the bound down -
                  // a RECORD scope exists to be hand-typed after a failed repair. There is no second pass here for
                  // the same reason; the limit is what was asked for, per bucket at worst, so it cannot be hit.
                  toDelete.computeIfAbsent(rid.getBucketId(), k -> new BucketPositions(records.size()))
                      .add(rid.getPosition());
                break;
              }
            }
          } catch (final Exception e) {
            // Missing or unreadable: checkScopedRecords has already said so in the vocabulary that fits. Logged at
            // FINE for the same reason as the type-wide arm - a skip nobody can explain is worse than a quiet one.
            LogManager.instance().log(this, Level.FINE,
                "Skipped %s in the existence-constraint pass: it cannot be read (reported by the record passes)", e, rid);
          }
          stepTick();
        }
      }
    } finally {
      database.commit();
    }

    long resolved = 0;
    for (final Map.Entry<Integer, BucketPositions> entry : toDelete.entrySet())
      resolved += deleteConstraintViolatingRecords(entry.getKey(), entry.getValue());

    if ((Long) result.get("totalConstraintViolations") > resolved)
      // Same summary as the type-wide arm, for the same reason, and keyed the same way.
      addWarning(CONSTRAINT_VIOLATIONS_REMAIN_WARNING);

    stepComplete();
  }

  /**
   * Flags one record as violating an existence constraint of its own type, under the same
   * {@link CollectionUtils#addBounded} rule as {@link #addCorrupted} - so the retained set is bounded while the
   * total stays exact.
   * <p>
   * The explanatory warning is emitted only for a record the cap actually RETAINED, which is the one place this
   * differs from {@link #addCorrupted}, and deliberately: {@link #addWarning} LOGS at WARNING what its own cap
   * refused, so that a capped finding is not lost silently - which is right for a finding that arrives in the
   * hundreds and wrong for one that can arrive in the millions. {@code ALTER PROPERTY ... MANDATORY TRUE} on a
   * populated type makes EVERY record of it a finding at once, and a log line per record would bury the operator's
   * own diagnosis under its own output. Nothing is lost by it: past the cap the warning could not be retained
   * either, {@code totalConstraintViolations} still counts the record, and the summary line
   * {@link #checkConstraints} adds says what to do about all of them at once.
   */
  private void addConstraintViolation(final RID rid, final String violation) {
    final CollectionUtils.BoundedAdd outcome = CollectionUtils
        .addBounded((LinkedHashSet<RID>) result.get("constraintViolatingRecords"), maxWarnings, rid);
    if (outcome.isFirstSighting())
      result.put("totalConstraintViolations", (Long) result.get("totalConstraintViolations") + 1);
    if (outcome == CollectionUtils.BoundedAdd.RETAINED)
      addWarning("record " + rid + " does not satisfy an existence constraint of its own type: " + violation);
  }

  /**
   * The positions, within ONE bucket, of the records a {@code FIX DELETE INVALID RECORDS} is going to take out in
   * the pass in flight (issue #7952).
   * <p>
   * A growable {@code long[]} rather than a {@code List<RID>}: within a bucket a RID is its position and nothing
   * else, so this is 8 bytes per pending removal instead of a whole object with its header, on the one input that
   * really can be every record of a type at once (see {@link #setDeleteInvalidRecords} - one {@code ALTER PROPERTY}
   * does it).
   * <p>
   * Bounded at {@link #INVALID_RECORDS_PER_REPAIR_PASS}, and the bound costs no completeness because the caller
   * simply scans again: unlike every REPORTING collection in this class, whose cap trades detail for memory, a cap
   * here would trade RECORDS LEFT BEHIND for memory, which is not a trade a repair the operator explicitly asked
   * for may make.
   */
  private static final class BucketPositions {
    private final int    limit;
    private       long[] positions;
    private       int    size;

    BucketPositions(final int limit) {
      this.limit = limit;
      this.positions = new long[Math.min(64, limit)];
    }

    /** @return false when the pass is full and this position must be left to the next one */
    boolean add(final long position) {
      if (size == limit)
        return false;
      if (size == positions.length)
        positions = Arrays.copyOf(positions, Math.min(Math.max(size * 2, 1), limit));
      positions[size++] = position;
      return true;
    }

    boolean isEmpty() {
      return size == 0;
    }

    boolean isFull() {
      return size == limit;
    }
  }

  /**
   * Removes the records {@code FIX DELETE INVALID RECORDS} was asked to take out of one bucket (issue #7952).
   * <p>
   * <b>Every record is re-validated inside this transaction, immediately before it is deleted</b>, and that is not
   * belt and braces - it is what keeps this clause from destroying data. The scan that found these records has
   * already committed, and the repair this very check RECOMMENDS for them in
   * {@link #CONSTRAINT_VIOLATIONS_REMAIN_WARNING} is an ordinary {@code UPDATE} supplying the missing property. So
   * the concurrent write that invalidates the finding is not an exotic race: it is the other half of the feature,
   * and an operator running the repair from two terminals would otherwise have the completed record - with real
   * data in it - deleted by the run that found it incomplete a moment earlier. A record that has been completed in
   * the meantime is reported and LEFT ALONE. This is where the constraint-violation arm differs from
   * {@link #deleteCorruptedRecords}, which needs no such check: nothing can concurrently repair a record that
   * cannot even be read.
   * <p>
   * The constraints are re-read from each record's own LIVE type rather than from the array the scan was planned
   * with, so a constraint dropped by a concurrent DDL also spares the record. Cached per type, so it costs one
   * lookup per type rather than one per record.
   * <p>
   * <b>Batched through {@link RepairTransaction}</b>, the component every other repair pass of the engine already
   * uses, rather than one transaction for the whole bucket. Under HA one transaction is one Raft log entry, and an
   * entry over {@code min(ha.appendBufferSize, ha.grpcMessageSizeMax)} is refused with a
   * {@code ReplicatedEntryTooLargeException} that nothing retries - so a single transaction over a bucket whose every
   * record a DDL just invalidated is not merely large, it is a repair that cannot commit at all (the failure
   * {@code arcadedb.checkDatabaseRepairBatchPages} exists for, issue #6128).
   * <p>
   * Deletes through {@code database.deleteRecord} rather than through the bucket, unlike
   * {@link #deleteCorruptedRecords}: the record here is perfectly readable, so the record-level API can do its whole
   * job - clean the index entries that really do describe it, cascade its EXTERNAL property values, and, for a
   * vertex, delete the edges that would otherwise be left dangling. Deleting through the bucket would leave all
   * three behind, and the index rebuild that repairs that for a corrupt record does not run for this finding,
   * because a constraint violation is not corruption and puts nothing into {@code affectedBuckets}.
   *
   * @return how many of them are no longer in that state - deleted, already gone, or completed by someone else -
   * which is what the caller compares against the number it found, rather than how many THIS run deleted
   */
  private long deleteConstraintViolatingRecords(final int bucketId, final BucketPositions toDelete) {
    if (toDelete.isEmpty())
      return 0;

    // Per type rather than per record: existenceConstrainedProperties walks the type's polymorphic properties and
    // allocates, and a bucket holds records of one type anyway - a RECORD scope is what can make this hold more.
    final Map<String, Property[]> liveConstraints = new HashMap<>();
    long resolved = 0;

    final RepairTransaction repair = new RepairTransaction(database, RepairTransaction.configuredBatchPages(database));
    repair.begin();
    boolean completed = false;
    try {
      for (int i = 0; i < toDelete.size; i++) {
        if (deleteConstraintViolatingRecord(new RID(bucketId, toDelete.positions[i]), liveConstraints))
          ++resolved;
        // Only ever BETWEEN records, never inside one: see RepairTransaction.commitBatchIfFull.
        repair.commitBatchIfFull();
      }
      completed = true;
    } finally {
      repair.finish(completed);
    }

    return resolved;
  }

  /**
   * Re-validates one record and removes it if it is still in the state the scan found it in. See
   * {@link #deleteConstraintViolatingRecords} for why the re-validation is load-bearing.
   *
   * @return whether the record is no longer violating an existence constraint of its type, which a record someone
   * else completed, and a record that was already gone, both satisfy
   */
  private boolean deleteConstraintViolatingRecord(final RID rid, final Map<String, Property[]> liveConstraints) {
    // The RECORD is kept, not just the Document view: database.deleteRecord dispatches on the record's runtime type
    // to reach GraphEngine for a vertex or an edge, and handing it a plain Document view would silently take the
    // third branch and leave a deleted vertex's edges dangling.
    final Record record;
    final Document document;
    try {
      record = database.lookupByRID(rid, true);
      document = record.asDocument(true);
    } catch (final RecordNotFoundException e) {
      // Already gone - removed by an earlier pass of this same run, or by a concurrent writer. No longer in that
      // state, which is the question this answers.
      return true;
    } catch (final Exception e) {
      addWarning("record " + rid + " does not satisfy an existence constraint of its own type and could not be "
          + "re-read to remove it (error: " + e.getMessage() + ")");
      return false;
    }

    final Property[] constrained = liveConstraints.computeIfAbsent(document.getType().getName(),
        k -> DocumentValidator.existenceConstrainedProperties(document.getType()));

    boolean stillViolating = false;
    for (final Property property : constrained)
      if (DocumentValidator.unmetExistenceConstraint(document, property) != null) {
        stillViolating = true;
        break;
      }

    if (!stillViolating) {
      // Completed - or its constraint dropped - between the scan and now, which is exactly what the repair this
      // check recommends does. Reported rather than silently skipped: an operator who asked for N records to go and
      // sees N-1 removed has to be able to find out why without guessing.
      addWarning("record " + rid + " satisfied its type's existence constraints again by the time the repair "
          + "reached it - completed by another write during this check - and has been left in place");
      return true;
    }

    try {
      database.deleteRecord(record);

      // A beforeDelete listener can VETO a delete, and LocalDatabase.deleteRecord reports that by returning without
      // deleting rather than by throwing - so the only honest way to know is to look. Counting a vetoed delete as a
      // removal would have the report claim records are gone that a trigger deliberately kept.
      if (recordExists(rid)) {
        addWarning("record " + rid + " does not satisfy an existence constraint of its own type and its removal was "
            + "refused by a beforeDelete listener on its type");
        return false;
      }

      CollectionUtils.addBounded((LinkedHashSet<RID>) result.get("deletedConstraintViolatingRecords"), maxWarnings, rid);
      result.put("totalDeletedConstraintViolatingRecords",
          (Long) result.get("totalDeletedConstraintViolatingRecords") + 1);
      result.put("autoFix", (Long) result.get("autoFix") + 1);
      result.put("removedRecords", (Long) result.get("removedRecords") + 1);
      addDeletedAfterFix(rid);
      return true;
    } catch (final RecordNotFoundException e) {
      // Taken out from under us between the re-read above and the delete.
      return true;
    } catch (final Exception e) {
      addWarning("record " + rid + " does not satisfy an existence constraint of its own type and could not be "
          + "removed (error: " + e.getMessage() + ")");
      return false;
    }
  }

  /**
   * Whether the record is still there, asked inside the current transaction so a delete made in it is visible.
   * <p>
   * {@code loadContent} is TRUE and has to be: with it false, {@code LocalDatabase.lookupByRID} hands back a lazy
   * record without reading the bucket at all whenever the RID's bucket belongs to a type - so the probe would answer
   * "still there" for every record, including the ones it had just deleted. Reading the content is what actually
   * asks the bucket, which is the only thing that knows.
   */
  private boolean recordExists(final RID rid) {
    try {
      return database.lookupByRID(rid, true) != null;
    } catch (final RecordNotFoundException e) {
      return false;
    }
  }

  /**
   * Records one removal in {@code deletedRecordsAfterFix}, the audit of everything a run took out whatever found it,
   * under the same {@link CollectionUtils#addBounded} cap as every other RID set this class publishes.
   * <p>
   * The cap is new (PR review on #7952) and applies to BOTH writers in this class, deliberately: the set was
   * unbounded while {@code corruptedRecords}, which decides what goes into it from the other arm, was capped at
   * 100k - so the two already disagreed about how much a run may retain, and the constraint-violation arm is the
   * first that can realistically reach millions of removals in one run (one {@code ALTER PROPERTY} does it). The
   * exact counts are unaffected and are where a caller should read the totals from: {@code removedRecords},
   * {@code autoFix} and {@code totalDeletedConstraintViolatingRecords}.
   * <p>
   * What this does NOT reach is the graph arms' own removals, which arrive already collected through
   * {@code mergeDeletedRecords}; capping those means capping them inside {@code GraphDatabaseChecker}, which has its
   * own budget parameters and is not this change's business.
   */
  private void addDeletedAfterFix(final RID rid) {
    CollectionUtils.addBounded((LinkedHashSet<RID>) result.get("deletedRecordsAfterFix"), maxWarnings, rid);
  }

  /** Detects (and on FIX deletes) external-property records that are no longer referenced by any primary record. */
  private void checkExternalProperties() {
    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Checking external-property buckets...");

    stepBegin("Checking external properties", -1);

    final List<String> warnings = new ArrayList<>();
    final Set<RID> orphanedExternalRecords = new LinkedHashSet<>();
    long fixedCount = 0L;

    // For every external bucket, build the set of positions actually referenced from primary records of its
    // owning type. Orphan = an external record whose position is NOT in that set.
    //
    // We use LongHashSet (open-addressing primitive long set) instead of HashSet<Long> to skip Long-boxing on
    // every add/contains and shrink the per-entry footprint from ~48 B (Long box + HashMap.Node + array slot)
    // to ~8 B + load-factor slack. On a database with 10M referenced positions this is the difference between
    // ~50 MB and ~10 MB of CHECK DATABASE working set. A future streaming variant could sort both bucket scans
    // by position and walk them in lockstep, dropping the heap footprint to O(1) at the cost of a sort.
    final Map<Integer, LongHashSet>   referencedByExtBucketId = new HashMap<>();
    final Map<Integer, LocalBucket>   extBucketsToCheck       = new HashMap<>();

    for (final DocumentType type : database.getSchema().getTypes()) {
      if (!(type instanceof LocalDocumentType ldt) || !ldt.hasExternalProperties())
        continue;
      if (types != null && !types.isEmpty() && !types.contains(type.getName()))
        continue;

      for (final Bucket primaryBucket : type.getBuckets(false)) {
        final Integer extBucketId = ldt.getExternalBucketIdFor(primaryBucket.getFileId());
        if (extBucketId == null)
          continue;
        final LocalBucket extBucket = (LocalBucket) database.getSchema().getBucketById(extBucketId);
        extBucketsToCheck.put(extBucketId, extBucket);
        final LongHashSet referenced = referencedByExtBucketId.computeIfAbsent(extBucketId, k -> new LongHashSet());

        primaryBucket.scan((rid, view) -> {
          try {
            final Document record = (Document) database.getRecordFactory().newImmutableRecord(database, type, rid, view, null);
            for (final RID extRid : database.getSerializer().findExistingExternalRids(database, record).values())
              referenced.add(extRid.getPosition());
          } catch (final Exception e) {
            warnings.add("primary record " + rid + " could not be parsed for external pointer scan: " + e.getMessage());
          }
          return true;
        }, null);
      }
    }

    for (final Map.Entry<Integer, LocalBucket> entry : extBucketsToCheck.entrySet()) {
      final LocalBucket extBucket = entry.getValue();
      final LongHashSet referenced = referencedByExtBucketId.get(entry.getKey());

      final List<RID> orphans = new ArrayList<>();
      extBucket.scan((rid, view) -> {
        if (!referenced.contains(rid.getPosition()))
          orphans.add(rid);
        return true;
      }, null);

      orphanedExternalRecords.addAll(orphans);

      if (fix && !orphans.isEmpty()) {
        final boolean startedNewTx = !database.isTransactionActive();
        if (startedNewTx)
          database.begin();
        // All-or-nothing per bucket: any failure rolls back the whole batch (or, if a caller-supplied tx is
        // already open, throws so the caller can decide). We never commit a partially-cleaned bucket.
        boolean anyFailure = false;
        long localFixed = 0L;
        for (final RID orphan : orphans) {
          try {
            extBucket.deleteRecord(orphan);
            // Mirror the accounting in LocalDatabase.cascadeDeleteExternalValues so count() stays consistent.
            database.getTransaction().updateBucketRecordDelta(extBucket.getFileId(), -1);
            localFixed++;
          } catch (final Exception e) {
            warnings.add("could not delete orphan external record " + orphan + ": " + e.getMessage());
            anyFailure = true;
            break;
          }
        }
        if (startedNewTx) {
          if (anyFailure)
            database.rollback();
          else {
            database.commit();
            fixedCount += localFixed;
          }
        } else if (anyFailure) {
          throw new DatabaseOperationException(
              "Failed to delete orphan external records in bucket '" + extBucket.getName()
                  + "'; aborting CHECK DATABASE FIX so the caller's transaction is not silently committed in a partial state");
        } else {
          fixedCount += localFixed;
        }
      }
    }

    result.put("orphanedExternalRecords", (long) orphanedExternalRecords.size());
    result.put("orphanedExternalRecordsFixed", fixedCount);
    // BinarySerializer.findExistingExternalRids() catches parse failures and returns an empty map, which
    // means the caller skips orphan-cleanup for that record. Surfacing the JVM-cumulative count here lets the
    // operator notice corruption-driven leak rates climbing without having to grep WARN logs. The counter is
    // process-static, so re-runs of CHECK report the running total since startup.
    result.put("externalRidScanFailuresCumulative",
        BinarySerializer.getExternalRidScanFailures());
    ((LinkedHashSet<String>) result.get("warnings")).addAll(warnings);
    if (fix)
      ((LinkedHashSet<RID>) result.get("deletedRecordsAfterFix")).addAll(orphanedExternalRecords);

    stepComplete();
  }

  /**
   * Checks the structural integrity of each index's own metadata (independent of record content) and returns the
   * set of indexes found corrupt. Catches damage like a hash index metadata page with an invalid key type (issue
   * #352) proactively, instead of letting it surface as a cryptic failure during a query. On FIX, the returned
   * indexes are rebuilt by the caller together with the record-corruption-affected ones.
   */
  private Set<Index> checkIndexes() {
    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Checking index metadata...");

    // Issue #11734: the LSM-Tree bucket indexes whose entries are compared with the records, grouped by bucket so one scan of the
    // bucket serves all of them. Counted into the step up front: the comparison reads every record of those buckets and walks
    // every entry, the bulk of the step
    final Index[] allIndexes = database.getSchema().getIndexes();
    final Map<Integer, List<LSMTreeIndex>> contentChecked = new LinkedHashMap<>();
    long contentWork = 0;
    for (final Index index : allIndexes)
      if (isContentCheckable(index))
        contentChecked.computeIfAbsent(index.getAssociatedBucketId(), k -> new ArrayList<>()).add((LSMTreeIndex) index);
    for (final Map.Entry<Integer, List<LSMTreeIndex>> entry : contentChecked.entrySet()) {
      final long records = database.getSchema().getBucketById(entry.getKey()).count();
      contentWork += records * (1 + entry.getValue().size());
    }

    stepBegin("Checking indexes", allIndexes.length + contentWork);

    final List<String> warnings = new ArrayList<>();
    final Set<String>  corruptedIndexNames = new LinkedHashSet<>();
    final Set<Index>   corruptedIndexes    = new HashSet<>();

    for (final Index index : allIndexes) {
      stepTick();
      if (types != null && !types.isEmpty()) {
        final String typeName = index.getTypeName();
        if (typeName == null || !types.contains(typeName))
          continue;
      }

      final List<String> problems;
      try {
        problems = ((IndexInternal) index).checkIntegrity();
      } catch (final Exception e) {
        warnings.add("index '" + index.getName() + "': integrity check failed: " + e.getMessage());
        corruptedIndexNames.add(index.getName());
        corruptedIndexes.add(index);
        continue;
      }

      if (!problems.isEmpty()) {
        corruptedIndexNames.add(index.getName());
        corruptedIndexes.add(index);
        for (final String problem : problems)
          warnings.add("index '" + index.getName() + "': " + problem);
      }
    }

    checkIndexContent(contentChecked, corruptedIndexes, corruptedIndexNames);

    // A type index that lacks the bucket index of a bucket of its type misses every record of that bucket and, for a UNIQUE one, does
    // not refuse a duplicate there (the state a rebuild interrupted by an earlier version left behind). FIX repairs it at the end
    incompleteTypeIndexes.clear();
    for (final DocumentType type : database.getSchema().getTypes()) {
      if (types != null && !types.isEmpty() && !types.contains(type.getName()))
        continue;
      for (final TypeIndex typeIndex : type.getAllIndexes(false)) {
        if (typeIndex.isDropped() || !type.getName().equals(typeIndex.getTypeName()))
          continue;
        final List<Bucket> missing = typeIndex.getBucketsWithoutIndex();
        if (missing.isEmpty())
          continue;
        incompleteTypeIndexes.add(typeIndex);
        ((LinkedHashSet<String>) result.get("incompleteIndexes")).add(typeIndex.getName());
        final List<String> bucketNames = new ArrayList<>(missing.size());
        for (final Bucket bucket : missing)
          bucketNames.add(bucket.getName());
        warnings.add("index '" + typeIndex.getName() + "': no bucket index for buckets " + bucketNames
            + ", the index is not valid and is not used by queries" + (fix ? "" : ". Run CHECK DATABASE FIX to repair it"));
      }
    }

    // Issue #16253: an index whose first page is lost on every bucket is in no type and in no list of indexes
    unavailableIndexes.clear();
    final LocalSchema localSchema = database.getSchema().getEmbedded();
    for (final UnavailableIndex unavailable : localSchema.getUnavailableIndexes()) {
      if (types != null && !types.isEmpty() && !types.contains(unavailable.typeName()))
        continue;
      if (localSchema.servedPartOf(unavailable) != null)
        // reported above with the buckets it lacks
        continue;
      unavailableIndexes.add(unavailable);
      ((LinkedHashSet<String>) result.get("incompleteIndexes")).add(unavailable.name());
      warnings.add("index '" + unavailable.name() + "' of type '" + unavailable.typeName() + "': the first page of its files "
          + unavailable.definitionsByFile().keySet() + " is lost, the index is not served" + (unavailable.unique() ?
          " and its UNIQUE constraint is not enforced" :
          "") + (fix ? "" : ". Run CHECK DATABASE FIX to repair it"));
    }
    if (types == null || types.isEmpty())
      for (final String manual : localSchema.getLostManualIndexNames())
        warnings.add("manual index '" + manual + "': the first page of its file is lost and so are its entries, which no record can "
            + "give back. Remove it with DROP INDEX `" + manual + "`, then create and populate it again");

    ((LinkedHashSet<String>) result.get("corruptedIndexes")).addAll(corruptedIndexNames);
    ((LinkedHashSet<String>) result.get("warnings")).addAll(warnings);

    stepComplete();

    return corruptedIndexes;
  }

  /**
   * Whether {@code CHECK DATABASE} compares the entries of {@code index} with the records of its bucket (issue #11734): an
   * automatic LSM-Tree bucket index of a type in scope, the kind whose entries an insert derives from the record. A FULL_TEXT,
   * vector, geospatial or columnar index derives other things than the property values (tokens, a graph, cells, a projection),
   * a MANUAL index has no record to derive from, and a HASH index has no entry walk yet.
   */
  private boolean isContentCheckable(final Index index) {
    if (!(index instanceof LSMTreeIndex) || index.getType() != Schema.INDEX_TYPE.LSM_TREE || !index.isAutomatic()
        || index.getAssociatedBucketId() < 0 || index.getTypeName() == null || !((LSMTreeIndex) index).isValid())
      return false;
    return types == null || types.isEmpty() || types.contains(index.getTypeName());
  }

  /**
   * Compares the entries of every index of {@code contentChecked} with the records of its bucket, see {@link IndexContentChecker}.
   * An index whose structure is already reported corrupt is not compared: its rebuild is due anyway, and a walk of broken pages
   * would only add noise.
   */
  private void checkIndexContent(final Map<Integer, List<LSMTreeIndex>> contentChecked, final Set<Index> corruptedIndexes,
      final Set<String> corruptedIndexNames) {
    if (contentChecked.isEmpty())
      return;

    final IndexContentChecker checker = new IndexContentChecker((DatabaseInternal) database, maxWarnings);
    database.begin();
    try {
      for (final Map.Entry<Integer, List<LSMTreeIndex>> entry : contentChecked.entrySet()) {
        final List<LSMTreeIndex> indexes = new ArrayList<>(entry.getValue());
        indexes.removeIf(corruptedIndexes::contains);
        if (indexes.isEmpty())
          continue;

        final Bucket bucket = database.getSchema().getBucketById(entry.getKey());
        final Map<LSMTreeIndex, IndexContentChecker.Report> reports;
        try {
          reports = checker.check(bucket, indexes, this::stepTick);
        } catch (final RuntimeException e) {
          // a bucket or an index that cannot be read here is reported by the passes that read it for what it is
          addWarning("bucket '" + bucket.getName() + "': index entries could not be compared with the records: " + e.getMessage());
          continue;
        }

        for (final Map.Entry<LSMTreeIndex, IndexContentChecker.Report> found : reports.entrySet()) {
          final LSMTreeIndex index = found.getKey();
          final IndexContentChecker.Report report = found.getValue();
          if (report.inconclusive > 0)
            addWarning("index '" + index.getName() + "': " + report.inconclusive + " entries or keys that look out of step with the "
                + "records of bucket '" + bucket.getName() + "' could not be confirmed, because the bucket was too busy to lock: run "
                + "CHECK DATABASE again when it is quieter");
          if (!report.isInconsistent())
            continue;
          corruptedIndexes.add(index);
          corruptedIndexNames.add(index.getName());
          result.put("danglingIndexEntries", (Long) result.get("danglingIndexEntries") + report.dangling);
          result.put("staleIndexEntries", (Long) result.get("staleIndexEntries") + report.stale);
          result.put("missingIndexEntries", (Long) result.get("missingIndexEntries") + report.missing);
          final Long errors = (Long) result.get("totalErrors");
          result.put("totalErrors", (errors != null ? errors : 0L) + report.dangling + report.stale + report.missing);

          addWarning("index '" + index.getName() + "': its entries do not match the records of bucket '" + bucket.getName() + "' ("
              + report.dangling + " for records that do not exist, " + report.stale + " with a key the record does not hold, "
              + report.missing + " keys of records with no entry)" + (fix ? "" : ". Run CHECK DATABASE FIX to rebuild it"));
          for (final String example : report.examples)
            addWarning("index '" + index.getName() + "': " + example);
        }
      }
    } finally {
      database.rollback();
    }
  }

  private void checkBuckets(final Map<String, Object> result) {
    if (verboseLevel > 0)
      LogManager.instance().log(this, Level.INFO, "Checking buckets...");

    stepBegin("Checking buckets", database.getSchema().getBuckets().size());

    result.put("pageSize", 0L);
    result.put("totalPages", 0L);
    result.put("totalAllocatedRecords", 0L);
    result.put("totalActiveRecords", 0L);
    result.put("totalPlaceholderRecords", 0L);
    result.put("totalSurrogateRecords", 0L);
    result.put("totalDeletedRecords", 0L);
    result.put("totalMaxOffset", 0L);
    result.put("totalAllocatedDocuments", 0L);
    result.put("totalActiveDocuments", 0L);
    result.put("totalAllocatedVertices", 0L);
    result.put("totalActiveVertices", 0L);
    result.put("totalAllocatedEdges", 0L);
    result.put("totalActiveEdges", 0L);
    // #8040: buckets whose cached record counter disagrees with what the walk actually found, and how many of them
    // this run invalidated so the next count() recomputes.
    result.put("staleRecordCounters", 0L);
    result.put("staleRecordCountersFixed", 0L);

    for (final Bucket b : database.getSchema().getBuckets()) {
      stepTick();

      final LocalBucket bucket = (LocalBucket) b;
      if (buckets != null && !buckets.isEmpty())
        if (!buckets.contains(bucket.componentName))
          continue;

      if (types != null && !types.isEmpty()) {
        final DocumentType type = database.getSchema().getTypeByBucketId(bucket.fileId);
        if (type == null || !types.contains(type.getName()))
          continue;
      }

      // #6320: the transaction the repairs are made in belongs to check() itself now - it batches its commits, so it
      // cannot be handed one that might be somebody else's. It used to be begun here, and only when no transaction was
      // already open, which is the one case where batching would have had to be off: through HTTP a command always
      // arrives with one open, so the bucket repairs of a production CHECK DATABASE FIX would never have been bounded.
      final Map<String, Object> stats = bucket.check(verboseLevel, fix);

      // spec 6.4: a repair may have changed records without the commits a projection follows; the projection of a repaired bucket is
      // rebuilt
      if (fix && repaired(bucket.getFileId(), stats) && database.getColumnarIndexManager() != null)
        database.getColumnarIndexManager().onSchemaEvent(ColumnarSchemaEvent.rebuild(bucket.getFileId(), ColumnarSchemaEvent.CHECK_FIX));

      updateStats(stats);

      // Through addWarning, not addAll: the bucket walk is the one pass whose warnings used to bypass BOTH the
      // maxWarnings cap that exists to keep a badly damaged database from OOMing the run AND the totalWarnings
      // tally, so a run whose only findings were bucket-level reported zero warnings while listing several. It was
      // unreachable in practice only because nothing the walk reports fires on a healthy bucket - until #8040 added
      // one that can fire on a bucket with no other defect at all.
      for (final String warning : (Collection<String>) stats.get("warnings"))
        addWarning(warning);
      ((LinkedHashSet<RID>) result.get("deletedRecordsAfterFix")).addAll((Collection<RID>) stats.get("deletedRecordsAfterFix"));
    }

    result.put("avgPageUsed", (Long) result.get("totalPages") > 0 ?
        ((float) (Long) result.get("totalMaxOffset")) / (Long) result.get("totalPages") * 100F / (Long) result.get("pageSize") :
        0F);

    stepComplete();
  }

  /**
   * Whether the FIX changed records of the bucket: its walk deleted records, reclaimed or repaired chunks, or fixed placeholder
   * pointers, or an earlier pass of this run found a corrupted record in it.
   */
  private boolean repaired(final int bucketId, final Map<String, Object> stats) {
    final Object deleted = stats.get("deletedRecordsAfterFix");
    if (deleted instanceof Collection<?> c && !c.isEmpty())
      return true;
    for (final String counter : new String[] { "orphanedChunksReclaimed", "crossLinkedChunksRepaired", "danglingPlaceholderPointersFixed" })
      if (stats.get(counter) instanceof Long n && n > 0)
        return true;
    for (final RID rid : (Collection<RID>) result.get("corruptedRecords"))
      if (rid != null && rid.getBucketId() == bucketId)
        return true;
    return false;
  }

  /**
   * Accumulates every Long entry of the sub-check stats into the global result. This is the single place totals
   * like totalWarnings/totalCorruptedRecords are summed, so callers must NOT add them again or they double-count.
   */
  private void updateStats(final Map<String, Object> stats) {
    for (final Map.Entry<String, Object> entry : stats.entrySet()) {
      final Object value = entry.getValue();
      if (value instanceof Long long1) {
        Long current = (Long) result.get(entry.getKey());
        if (current == null)
          current = 0L;
        result.put(entry.getKey(), current + long1);
      }
    }
  }
}
