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
package com.arcadedb.census;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Where a user's fine-grained read rules can stop applying, by the way a record or a fact about records reaches a caller without the
 * read path. {@link FineGrainedEnforcementCensusTest} covers the two doors that hand out the whole content of a masked record and the
 * lift of the rules; this one covers the ways around the read path itself:
 * <ul>
 *   <li>a bucket read that builds a record from a page without a {@code lookupByRID}: {@code Bucket.getRecord}, {@code scan},
 *   {@code iterator};</li>
 *   <li>a bucket counter that answers without reading: {@code Bucket.count};</li>
 *   <li>an index lookup that answers RIDs or entry counts from the stored keys: {@code Index.get} and {@code countEntries}, called from
 *   outside the index package;</li>
 *   <li>a count by type or bucket, which must go through the one method that counts what the user may read;</li>
 *   <li>a read of the stored adjacency lists that hands out neighbours as pointers, without reading the neighbour.</li>
 * </ul>
 * Every category ranges over the authority, the compiled call sites of the methods of the classes of every module
 * ({@link CompiledClasses}), keyed by the class and method they are written in. A call site is an offender unless the reviewed set
 * lists it with the reason the rules still apply there or the answer is not one a user can read, and every entry of a reviewed set
 * must still be a call site, so it cannot go stale. A new call is therefore a decision a reviewer takes, not something a change adds
 * by accident. The reasons are the reviewer's: the census guarantees a site is looked at, not that the reason holds, which the
 * restricted-user tests ({@code FineGrained*Test} in the engine) are for.
 */
class FineGrainedReadPathCensusTest {
  private static final String BUCKET     = "com/arcadedb/engine/Bucket";
  private static final String INDEX      = "com/arcadedb/index/Index";
  private static final String DATABASE   = "com/arcadedb/database/Database";
  private static final String LOCAL      = "com/arcadedb/database/LocalDatabase";
  private static final String GRAPH      = "com/arcadedb/graph/GraphEngine";
  private static final String EDGE_LIST  = "com/arcadedb/graph/EdgeLinkedList";
  private static final String EDGE_ITER  = "com/arcadedb/graph/EdgeEntryRIDIterator";

  private static final String APPLIES   = "the bucket iterator applies the read rules to every record it builds (invokeAfterReadEvents)";
  private static final String CHECKER   = "integrity checker over the stored records (CHECK DATABASE): it reports damage, and answers no query";
  private static final String COMMIT    = "bookkeeping of what this transaction wrote, at commit: no value reaches a caller";
  private static final String DDL       = "a schema change reads the stored size or emptiness of a bucket to decide it; index maintenance is refused for a user "
      + "with read rules (SecurityHelper.requireUnfilteredIndexBuild)";
  private static final String LOADED    = "the index answers RIDs, which this caller loads through the read path (asDocument / getRecord / lookupByRID apply the rules)";
  private static final String CHECKED   = "checks the rules itself (SecurityHelper) before it consults the index";
  private static final String ESTIMATE  = "a cardinality estimate that picks a plan: the number is never returned, and the plan is cached apart for a user with read rules";
  private static final String INTERNAL  = "the index consulting itself, or a unique-key check of the engine's own write path: not an answer to a user";
  private static final String PLAN_GATE = "planned only for a user with no read rule: AggregationShortcutPlanner and CypherExecutionPlan decline the shortcut "
      + "otherwise (FineGrainedGraphAdjacencyTest counts the same patterns through the read path)";
  private static final String ENGINE    = "GraphEngine applies the rules itself here (SecurityHelper.hasFineGrainedReadRules, FineGrainedGraphAdjacencyTest)";
  private static final String REWRITE   = "the label write reads the stored lists to re-create every edge, and runs only after requireEveryEdgeReadable refused "
      + "a vertex with an edge the user cannot read, so every edge it meets is one the user may read (FineGrainedGraphAdjacencyTest.setLabelIsRefused...)";

  /** {@code Bucket.getRecord / scan / iterator / inverseIterator}, by {@code class#method}, with why the rules still apply or do not matter. */
  private static final Map<String, String> RAW_READS = new TreeMap<>(Map.ofEntries(
      Map.entry("database/BaseRecord#reload", "re-reads a record the caller already holds, which was judged when it was handed out"),
      Map.entry("database/ImmutableDocument#readContentOfLazyRecord",
          "loads a lazy record, which a user with a read rule never gets: lookupByRID loads and judges the content at once"),
      Map.entry("database/LocalDatabase#countVisible", "counts through the iterator for a user with record rules"),
      Map.entry("database/LocalDatabase#iterateBucket", APPLIES),
      Map.entry("database/LocalDatabase#iterateType", APPLIES),
      Map.entry("database/LocalDatabase#lookupByRID", "the read path itself: the rules are applied to what it loads"),
      Map.entry("database/LocalDatabase#scanBucket", "applyReadPolicy on every record the raw scan builds"),
      Map.entry("database/LocalDatabase#scanType", "applyReadPolicy on every record the raw scan builds"),
      Map.entry("database/TransactionContext#ownEdgeSegment", COMMIT),
      Map.entry("database/TransactionContext#rebaseEdgeAppendsOnReloadedPage", COMMIT),
      Map.entry("database/async/CreateIncomingEdgesAsyncTask#edgeListOf",
          "loads the vertex whose incoming list the async edge creation writes to: engine structure, never an answer"),
      Map.entry("database/async/CreateIncomingEdgesAsyncTask#isStored",
          "asks whether the edge the async creation links is still stored, to link it or not: engine structure, never an answer"),
      Map.entry("database/async/DatabaseAsyncScanBucket#execute",
          "database.async().scanType, an embedded API: the worker thread carries no bound user and no command reaches it (a documented limit)"),
      Map.entry("engine/DatabaseChecker#checkConstraintsOfBucket", CHECKER),
      Map.entry("engine/DatabaseChecker#checkDocuments", CHECKER),
      Map.entry("engine/DatabaseChecker#checkExternalProperties", CHECKER),
      Map.entry("engine/DatabaseChecker#checkRecordContent", CHECKER),
      Map.entry("engine/IndexContentChecker#scanRecords", CHECKER),
      Map.entry("graph/EdgeLinkedList#loadChunkForWrite", "loads an edge chunk to write to it: engine structure, never an answer"),
      Map.entry("graph/GraphDatabaseChecker#describeUnreadableStripeDirectory", CHECKER),
      Map.entry("graph/GraphDatabaseChecker#reclaimOrphanedEdgeSegments", CHECKER),
      Map.entry("graph/GraphEngine#checkEdgeRecordNotReplaced", "reads an edge slot to see that the write it follows did not replace it: engine structure"),
      Map.entry("graph/GraphEngine#getOrCreateEdgeList", "loads the edge list of a vertex to append to it: engine structure, never an answer"),
      Map.entry("graph/StripedEdgeList#loadDirectoryForWrite", "loads the stripe directory of a vertex to write to it: engine structure"),
      Map.entry("index/fulltext/LSMTreeFullTextIndex#scanCorpusCounters",
          "the BM25 corpus counters of the shared index: schema:index detail withholds them from a user with read rules"),
      Map.entry("query/opencypher/procedures/meta/MetaGraphCounts#scanLightweightRelationships", APPLIES),
      Map.entry("query/select/SelectExecutor#buildIterator", APPLIES),
      Map.entry("query/sql/executor/FetchFromLightweightEdgeTypeStep#init", APPLIES),
      Map.entry("query/sql/executor/PhysicalOrderRidFetcher#nextRecord", APPLIES),
      Map.entry("query/sql/executor/PhysicalOrderSliceStep#syncPull", APPLIES),
      Map.entry("query/sql/executor/RidPageRange#open", APPLIES),
      Map.entry("schema/LocalDocumentType#hasUnreadableExternalValues",
          "DDL: decides whether an external bucket can be reclaimed from whether a stored record still needs it, and answers nothing else"),
      Map.entry("schema/LocalSchema#addEdgeListBucketToDropWith", "DDL: drops the edge-list bucket of a type, reading it to move what it holds"),
      Map.entry("schema/LocalSchema#addExternalBucketToDropWith", "DDL: drops the external bucket of a type, reading it to move what it holds"),
      Map.entry("schema/MaterializedViewChangeListener$GroupedCapture#pageRead",
          "captures the pages a commit changed for a materialized view, which holds stored values for every user"),
      Map.entry("serializer/BinarySerializer#readExternalBlob", "reads a value stored outside the record, for a record already judged")));

  /** {@code Bucket.count}, the counter that answers without reading a record. */
  private static final Map<String, String> RAW_COUNTS = new TreeMap<>(Map.ofEntries(
      Map.entry("database/LocalDatabase#countVisible", "the one rule-aware count: the counter is used only when no read rule can hide a record of the bucket"),
      Map.entry("engine/DatabaseChecker#checkIndexes", CHECKER),
      Map.entry("index/columnar/ColumnarProjection#isEmpty", "whether the shared projection has anything to project: no count is answered"),
      Map.entry("index/fulltext/LSMTreeFullTextIndex#associatedBucketCount",
          "BM25 corpus size of the shared index: schema:index detail withholds the counters from a user with read rules"),
      Map.entry("index/fulltext/LSMTreeFullTextIndex#validateCounters", "the index checking its own counters"),
      Map.entry("index/sparsevector/LSMSparseVectorIndex#totalDocuments", "corpus size of the shared sparse-vector index, used to score"),
      Map.entry("query/facet/FacetExecutor$RowScan#plan", ESTIMATE),
      Map.entry("query/opencypher/procedures/algo/AbstractAlgoProcedure#bucketCount",
          "sizes the arrays of an algorithm, whose nodes are read through the read path (FineGrainedGraphAlgorithmTest)"),
      Map.entry("query/sql/parser/RebuildIndexStatement#executeDDL", DDL),
      Map.entry("schema/LocalDocumentType#hasAnyRecord", DDL),
      Map.entry("schema/LocalDocumentType#reclaimEmptyExternalBuckets", DDL),
      Map.entry("schema/LocalEdgeType#setLightweight", DDL),
      Map.entry("schema/LocalSchema#createBucketIndex", DDL),
      Map.entry("schema/TypeIndexBuilder#isSortedBuildChosenFor", DDL),
      Map.entry("schema/TypeIndexBuilder#isUniqueCheckDeferredFor", DDL)));

  /** {@code Index.get / countEntries} from outside the index package, which answer from the stored keys. */
  private static final Map<String, String> INDEX_READS = new TreeMap<>(Map.ofEntries(
      Map.entry("database/DatabaseComparator#compareIndexes", "compares the indexes of two databases: an administrator's tool"),
      Map.entry("database/DatabaseComparatorErrorsReporter#compareIndexes", "compares the indexes of two databases: an administrator's tool"),
      Map.entry("database/TransactionIndexContext#checkKeyIsFreeInCommittedIndex", INTERNAL),
      Map.entry("database/TransactionIndexContext#checkUniqueIndexKeys", INTERNAL),
      Map.entry("function/sql/geo/SQLFunctionGeoPredicate$GeoCandidateIterator#fetchNext", LOADED),
      Map.entry("function/sql/vector/RecordPredicateRidSet#listThroughIndex",
          "lists candidates of a vector pre-filter, which a record rule re-tests on the record and a mask refuses (FineGrainedSearchTest)"),
      Map.entry("gremlin/ArcadeFilterByIndexStep#openCursor", CHECKED),
      Map.entry("query/facet/FacetFilterEvaluator$Index#openIndex",
          "a facet filter over an index: a user with read rules takes the read path (FacetFallbackScanner.firesReadEvents)"),
      Map.entry("query/opencypher/executor/operators/NodeIndexSeek#countEntries", ESTIMATE),
      Map.entry("query/opencypher/executor/steps/MatchEdgeByIndexStep#openKeyCursor", CHECKED),
      Map.entry("query/select/SelectExecutor#lookup", LOADED),
      Map.entry("query/select/SelectExecutor#matchCompositeIndex", LOADED),
      Map.entry("query/sql/executor/CountFromIndexStep#next", CHECKED),
      Map.entry("query/sql/executor/CreateEdgesStep#getExistingEdge", LOADED),
      Map.entry("query/sql/executor/DeleteFromIndexStep#createCursor", CHECKED),
      Map.entry("query/sql/executor/FetchFromIndexStep#createCursor", LOADED),
      Map.entry("query/sql/executor/FetchFromIndexStep#lookupKeyAgain", LOADED),
      Map.entry("query/sql/executor/FetchFromIndexStep#openSeeks", LOADED),
      Map.entry("query/sql/executor/FetchFromIndexStep#processFullTextBlock", LOADED),
      Map.entry("query/sql/executor/FetchFromIndexStep#processIsNullCondition", LOADED),
      Map.entry("query/sql/executor/SaveElementStep#findDuplicateKeyConflict",
          "the unique-key check of an INSERT, which refuses a key made of a property the user cannot read before the index is consulted"),
      Map.entry("query/sql/executor/SelectExecutionPlanner#countMatchingEntries", ESTIMATE),
      Map.entry("query/sql/parser/WhereClause#estimateFromIndex", ESTIMATE),
      Map.entry("redis/RedisIndexKeys#lookup", "the Redis key lookup: a record the user cannot read is not a key (RedisIndexKeys, HiddenRecordKeyTest)"),
      Map.entry("schema/InPlaceRebuildStrategy$HashStrategy#firstHolder", DDL),
      Map.entry("schema/InPlaceRebuildStrategy$HashStrategy#isHeldByMoreThanOneRecord", DDL),
      Map.entry("schema/TypeIndexBuilder#isKeyHeldByMoreThanOneRecord", DDL)));

  /** The pointer-level reads of the stored adjacency lists from outside the graph package, which hand out neighbours without reading them. */
  private static final Map<String, String> ADJACENCY = new TreeMap<>(Map.ofEntries(
      Map.entry("database/LinkedCommit#brokenSideOf",
          "the repair of an edge between linked databases compares the incoming list with the edge: commit bookkeeping, never an answer"),
      Map.entry("database/LinkedCommit#incomingOf",
          "the commit over linked databases writes the incoming list of the destination: engine structure, never an answer"),
      Map.entry("query/opencypher/LinkedPatterns#neighbours", ENGINE),
      Map.entry("query/opencypher/executor/operators/DistinctEndsGraph#readEdges", ENGINE),
      Map.entry("index/columnar/HierarchyBuilder#build",
          "builds the shared hierarchy, held for every user: HierarchyManager lifts the user for it and keeps a private view per user"),
      Map.entry("query/opencypher/ast/OneHopPattern#countPresentEdges", ENGINE),
      Map.entry("query/opencypher/executor/operators/ExpandAll#fetchMore", ENGINE),
      Map.entry("query/opencypher/executor/operators/ExpandInto#connectingEdges", ENGINE),
      Map.entry("query/opencypher/executor/operators/ExpandInto#outgoingEdgesTo", ENGINE),
      Map.entry("query/opencypher/executor/operators/GAVExpandInto#candidateEdges",
          "reads a graph analytical view, which GraphTraversalProviderRegistry hands only to a user the view isReadableBy (false for a user with read rules)"),
      Map.entry("query/opencypher/executor/operators/SeekOrWalkExpand#walks", "decides between a seek and a walk from the size of a list: nothing is returned"),
      Map.entry("query/opencypher/executor/steps/DegreeProductOp$EdgeListDegreeCounter#countList", PLAN_GATE),
      Map.entry("query/opencypher/executor/steps/DegreeProductOp$EdgeListDegreeCounter#countNextHop", PLAN_GATE),
      Map.entry("query/opencypher/executor/steps/DegreeProductOp$EdgeListDegreeCounter#countPath", PLAN_GATE),
      Map.entry("query/opencypher/executor/steps/EdgeCountOp#executeOLTP", PLAN_GATE),
      Map.entry("query/opencypher/executor/LabelReplacements#edgeListForRewrite", REWRITE),
      Map.entry("query/opencypher/executor/LabelReplacements#readListedEdge", REWRITE),
      Map.entry("query/opencypher/executor/steps/MatchRelationshipStep#getEdges", ENGINE),
      Map.entry("query/opencypher/executor/steps/MergeStep#edgesBetween", ENGINE),
      Map.entry("query/opencypher/ast/PatternPredicateExpression#checkUntypedRelationshipsReadable",
          "walks the edges through the iterator, which applies the rules, only to ask the permission to read their type: no neighbour or edge "
              + "is returned"),
      Map.entry("query/opencypher/executor/steps/ShortestPathStep#collectConnectingEdges", ENGINE),
      Map.entry("query/opencypher/procedures/algo/AbstractAlgoProcedure#getAllVertices",
          "the nodes of an algorithm, read through the read path (FineGrainedGraphAlgorithmTest)"),
      Map.entry("query/opencypher/procedures/algo/AbstractAlgoProcedure#neighborRid", "the far end of an edge the read path returned"),
      Map.entry("query/opencypher/procedures/algo/AbstractAlgoProcedure$GraphData#adjacency",
          "AdjacencyListBuilder drops the edges and endpoints the user's rules hide (FineGrainedGraphAlgorithmTest)"),
      Map.entry("query/opencypher/procedures/algo/AbstractAlgoProcedure$GraphData$RecordRowReader#readRow", "the far end of an edge the read path returned"),
      Map.entry("query/opencypher/procedures/path/AbstractPathProcedure#collectRelationshipsBetween", ENGINE),
      Map.entry("query/opencypher/procedures/path/AbstractPathProcedure$ComponentWalk#followEntries", ENGINE),
      Map.entry("query/opencypher/procedures/refactor/RefactorMergeNodes#isAlreadyConnectedOnUniqueType",
          "a precondition of a merge, which refuses first when an edge the user cannot read is involved (FineGrainedGraphAdjacencyTest)"),
      Map.entry("query/opencypher/traversal/GraphTraverser#getEdges", ENGINE),
      Map.entry("query/opencypher/traversal/GraphTraverser$Neighbours#hasNext", ENGINE),
      Map.entry("query/opencypher/traversal/GraphTraverser$Neighbours#liveEdge", ENGINE),
      Map.entry("query/opencypher/traversal/GraphTraverser$Neighbours#next", ENGINE),
      Map.entry("query/opencypher/traversal/GraphTraverser$Neighbours#open", ENGINE),
      Map.entry("query/sql/executor/CreateEdgesStep#next", "finds an existing edge to refuse a duplicate: the engine filters what it answers")));

  private static Map<String, Set<String>> withoutIndexPackage(final Map<String, Set<String>> sites) {
    final Map<String, Set<String>> outside = new TreeMap<>();
    sites.forEach((key, called) -> {
      if (!key.startsWith("index/"))
        outside.put(key, called);
    });
    return outside;
  }

  @Test
  void everyRawReadOfABucketIsAReviewedOne() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    final Set<String> buckets = CompiledClasses.implementationsOf(BUCKET, classes);
    final Map<String, Set<String>> sites = CompiledClasses.callSitesOf(classes, (owner, name, desc) -> buckets.contains(owner)
        && ("getRecord".equals(name) || "scan".equals(name) || "iterator".equals(name) || "inverseIterator".equals(name)));
    assertThat(sites).as("the census must reach the call sites of Bucket.getRecord / scan / iterator it is known to cover")
        .containsKeys("database/LocalDatabase#lookupByRID", "database/LocalDatabase#scanType", "query/sql/executor/RidPageRange#open");

    assertThat(CompiledClasses.unreviewed(sites, RAW_READS)).as(
        "a method that reads a bucket without lookupByRID builds records the read rules have not judged: it must go through the iterators or "
            + "applyReadPolicy; list the call site in RAW_READS with the reason otherwise").isEmpty();
    assertThat(CompiledClasses.stale(sites, RAW_READS)).as("RAW_READS entries that no longer read a bucket: remove them").isEmpty();
  }

  @Test
  void everyRawCountOfABucketIsAReviewedOne() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    final Set<String> buckets = CompiledClasses.implementationsOf(BUCKET, classes);
    final Map<String, Set<String>> sites = CompiledClasses.callSitesOf(classes,
        (owner, name, desc) -> buckets.contains(owner) && "count".equals(name));
    assertThat(sites).as("the census must reach the call site of Bucket.count it is known to cover")
        .containsKeys("database/LocalDatabase#countVisible");

    assertThat(CompiledClasses.unreviewed(sites, RAW_COUNTS)).as(
        "a bucket's own counter counts the records a read rule hides: count through LocalDatabase.countType / countBucket, or list the "
            + "call site in RAW_COUNTS with the reason").isEmpty();
    assertThat(CompiledClasses.stale(sites, RAW_COUNTS)).as("RAW_COUNTS entries that no longer call Bucket.count: remove them").isEmpty();
  }

  @Test
  void everyDirectIndexLookupFromOutsideTheIndexPackageIsAReviewedOne() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    final Set<String> indexes = CompiledClasses.implementationsOf(INDEX, classes);
    final Map<String, Set<String>> sites = withoutIndexPackage(CompiledClasses.callSitesOf(classes,
        (owner, name, desc) -> indexes.contains(owner) && ("get".equals(name) || "countEntries".equals(name))));
    assertThat(sites).as("the census must reach the call sites of Index.get / countEntries it is known to cover")
        .containsKeys("query/sql/executor/FetchFromIndexStep#createCursor", "query/sql/executor/CountFromIndexStep#next");

    assertThat(CompiledClasses.unreviewed(sites, INDEX_READS)).as(
        "an index answers from the stored keys, hidden records included: load what it answers through the read path, or check the rules "
            + "first; list the call site in INDEX_READS with the reason otherwise").isEmpty();
    assertThat(CompiledClasses.stale(sites, INDEX_READS)).as("INDEX_READS entries that no longer call the index: remove them").isEmpty();
  }

  @Test
  void everyCountOfATypeOrBucketGoesThroughTheRuleAwareCounter() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    final Set<String> databases = CompiledClasses.implementationsOf(DATABASE, classes);
    final Map<String, Set<String>> counters = CompiledClasses.callSitesOf(classes,
        (owner, name, desc) -> LOCAL.equals(owner) && "countVisible".equals(name));
    assertThat(counters).as("LocalDatabase.countType and countBucket must count through countVisible, which reads what the user may read")
        .containsKeys("database/LocalDatabase#countType", "database/LocalDatabase#countBucket");

    // the implementations other than LocalDatabase hand the call on to it: a count of their own would be a second counter
    final Map<String, Set<String>> delegates = CompiledClasses.callSitesOf(classes, (owner, name, desc) -> databases.contains(owner)
        && ("countType".equals(name) || "countBucket".equals(name)));
    final Map<String, String> wrappers = new HashMap<>();
    delegates.forEach((key, called) -> {
      if (key.endsWith("#countType") || key.endsWith("#countBucket"))
        wrappers.put(key, "hands the call on to the database it wraps");
    });
    assertThat(wrappers.keySet()).as("the census must reach the wrappers of LocalDatabase.countType / countBucket it is known to cover")
        .contains("server/ServerDatabase#countType", "server/ha/raft/RaftReplicatedDatabase#countType");
  }

  @Test
  void everyPointerLevelReadOfTheAdjacencyListsFromOutsideTheGraphPackageIsAReviewedOne() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    final Set<String> pointerMethods = Set.of("getConnectedVertexEntries", "getConnectedVertexRIDs", "getEdgeHeadChunk", "countUndirectedEdges",
        "hasMoreEdgeEntriesThan", "getEdgesKnowingEndpoints", "getEdgesConnectedTo", "neighborRid", "buildAdjacencyList", "getAllVertices",
        "getEdgeListForRewrite", "readEdgeForRewrite");
    final Set<String> listMethods = Set.of("countInto", "containsLightEdge");
    final Map<String, Set<String>> all = CompiledClasses.callSitesOf(classes, (owner, name, desc) -> GRAPH.equals(owner)
        && pointerMethods.contains(name) || EDGE_LIST.equals(owner) && listMethods.contains(name) || EDGE_ITER.equals(owner));
    final Map<String, Set<String>> sites = new TreeMap<>();
    all.forEach((key, called) -> {
      if (!key.startsWith("graph/"))
        sites.put(key, called);
    });
    assertThat(sites).as("the census must reach the call sites of the adjacency readers it is known to cover")
        .containsKeys("query/opencypher/traversal/GraphTraverser$Neighbours#open", "query/opencypher/executor/steps/EdgeCountOp#executeOLTP",
            "query/opencypher/executor/LabelReplacements#edgeListForRewrite");

    assertThat(CompiledClasses.unreviewed(sites, ADJACENCY)).as(
        "the stored adjacency lists name hidden neighbours and edges: read them through the iterators (which apply the rules), or list the "
            + "call site in ADJACENCY with the reason").isEmpty();
    assertThat(CompiledClasses.stale(sites, ADJACENCY)).as("ADJACENCY entries that no longer read the adjacency lists: remove them").isEmpty();
  }
}
