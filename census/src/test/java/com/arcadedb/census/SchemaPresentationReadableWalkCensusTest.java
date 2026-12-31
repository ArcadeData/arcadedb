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

import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityHelper;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A route that presents the schema to a caller - a catalog, an introspection answer, a schema document, a census - must
 * enumerate the types through {@link SecurityHelper#readableTypes}, so a type the bound principal may not read is not
 * described to it. Four such routes (the PostgreSQL catalog, GraphQL introspection, the MCP/AI schema document, the gRPC
 * database census) walked {@link Schema#getTypes()} instead and described every type to every user (#11185).
 * <p>
 * The census ranges over the invariant, not over a directory or a spelling (issue #11197): it reads the COMPILED classes
 * of every module, the engine included, and records every call site of {@link Schema#getTypes()} - on the interface or
 * on any class that implements it, called or passed as a method reference - keyed by the class and the method it is
 * written in. A call site cannot be hidden by a local variable name, a static import, a method reference or a line
 * break, and nothing stays out of range because of where its file sits. The source-text census it replaces could be
 * passed both ways: it skipped the engine but for one package, and a schema hoisted into a local under any other name
 * split its pattern across two lines.
 * <p>
 * It lives in a module of its own because no other place can see every module: a module's tests run before the modules
 * that depend on it are compiled. What it reads is {@link CompiledClasses}: every class of every module, whatever its
 * package (#11273), the modules listed from the source tree, so a module with main sources the build forgot to put on
 * this module's classpath fails the census rather than escaping it.
 * <p>
 * Every call site is an offender unless {@link #ALLOWED} lists its key with the reason it does not present the schema to
 * a caller, and every entry of {@link #ALLOWED} must still be a call site, so the reviewed set cannot go stale.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SchemaPresentationReadableWalkCensusTest {
  /** The authority: every walk of every type of a schema is a call of this method. */
  private static final String AUTHORITY = "com/arcadedb/schema/Schema";
  private static final String WALK      = "getTypes";
  private static final String WALK_DESC = "()Ljava/util/Collection;";

  // REASONS SHARED BY SEVERAL ENTRIES
  private static final String READ_THROUGH_GATE = "reads the records of each type through the per-bucket gate, which refuses a denied type";
  private static final String SCHEMA_INTERNAL   = "schema bookkeeping: resolves the types holding a schema member, answers no caller";
  private static final String GRAPH_INTERNAL    = "graph engine: resolves the edge or vertex types its own walk covers, answers no caller";
  private static final String GAV_INTERNAL      = "graph analytical view: resolves the types the view covers to build and maintain it, answers no caller";
  private static final String PLANNER           = "query planning or execution: resolves the types a pattern can match and reads their records through the per-bucket gate";
  private static final String PATTERN_CHECK     =
      "the permission check of a pattern predicate: refuses a user who may not read a type the pattern walks, describes no type (issue #15730)";
  private static final String MAINTENANCE       = "a maintenance walk over every type (check, compare, repair, validation): an administrative operation, not a listing";
  private static final String CLIENT            = "a client: the listing it walks is the one the server answered it, or an embedded database it owns";
  private static final String IMPORT_EXPORT     = "an import or an export: writes or reads the records through the per-bucket gate";

  /**
   * The reviewed call sites, keyed as {@link CompiledClasses} keys them, each with why it does not present the schema to
   * a caller.
   */
  private static final Map<String, String> ALLOWED = new TreeMap<>(Map.ofEntries(//
      // THE READABLE WALK ITSELF
      Map.entry("security/SecurityHelper#readableTypes", "the readable walk itself: every type, filtered for the bound user"),
      Map.entry("security/SecurityHelper#canReadEveryType", "answers a yes/no on the grants of the user: describes no type"),
      Map.entry("security/SecurityHelper#canReadEveryVertexType", "answers a yes/no on the grants of the user: describes no type"),
      Map.entry("security/SecurityHelper#checkCreateOnAnyGraphType", "answers a yes/no on the grants of the user: describes no type"),
      Map.entry("server/security/ServerSecurityDatabaseUser#withFileAccess", "derives the per-type permissions themselves"),
      Map.entry("database/GlobalVariableStore#requireWriteGrant", "answers a yes/no on the grants of the user: describes no type"),
      // SCHEMA
      Map.entry("schema/Schema#hasUnidirectionalEdgeTypes", "answers a yes/no for the engine's own edge handling"),
      Map.entry("schema/MultiTypeIndexes#entries", SCHEMA_INTERNAL),
      Map.entry("schema/MultiTypeIndexes#find", SCHEMA_INTERNAL),
      Map.entry("schema/MultiTypeIndexes#remove", SCHEMA_INTERNAL),
      Map.entry("schema/LocalSchema#getTypeNameDependants",
          "collects the properties declared OF a type for the DROP TYPE guard and the rename carry: a schema write, asked by a "
              + "user granted UPDATE_SCHEMA (issue #11305)"),
      Map.entry("schema/LocalSchema#getPropertyNamesMissingFromDictionary",
          "the recovery at open: collects the declared names the dictionary lost, for the warning it logs, answers no caller (issue #16334)"),
      Map.entry("engine/Dictionary#updateName", "renames a dictionary entry in every type that uses it: a schema write"),
      Map.entry("engine/UnreferencedFiles#collectClaimedFileIds", "collects the files a type claims, to tell the unreferenced ones apart"),
      Map.entry("engine/timeseries/TimeSeriesShardOrder#typesOf", "orders the time series types for the engine's own locking"),
      Map.entry("query/opencypher/query/CypherConstraintRegistry#findOwner", "resolves the type holding a named constraint for DDL"),
      Map.entry("query/opencypher/query/CypherConstraintRegistry#findIndexOwner", "resolves the constraint owning an index for DDL"),
      Map.entry("query/opencypher/query/CypherSchemaCommands#dropUnrecordedConstraint", "resolves the type a dropped constraint belongs to: DDL"),
      Map.entry("query/sql/parser/DropTypeStatement#hasLightweightEdges", "DDL: checks what a DROP TYPE would leave behind"),
      Map.entry("schema/LocalEdgeType#findLightweightEdge",
          "DDL: looks for the lightweight edges an ALTER TYPE ... lightweight = false or unique = true would strand or duplicate (issue #12248)"),
      // MAINTENANCE
      Map.entry("database/LocalDatabase#getExternalBucketFilesOutsideDatabase",
          "the drop: collects the files of the external buckets to delete with the database, describes no type (issue #16272)"),
      Map.entry("database/DatabaseComparator#compareTypes", MAINTENANCE),
      Map.entry("database/DatabaseComparatorErrorsReporter#compareTypes", MAINTENANCE),
      Map.entry("database/DocumentValidator#findUnsatisfiableDateRegexps", MAINTENANCE),
      Map.entry("database/DocumentValidator#requireDateConstraintsSatisfiableUnder", MAINTENANCE),
      Map.entry("engine/DatabaseChecker#checkExternalProperties", MAINTENANCE),
      Map.entry("engine/DatabaseChecker#checkIndexes", MAINTENANCE),
      Map.entry("engine/DatabaseChecker#checkOutsideAnyTransaction", MAINTENANCE),
      Map.entry("graph/GraphDatabaseChecker#collectEdgeSegmentBucketIds", MAINTENANCE),
      Map.entry("graph/GraphDatabaseChecker#collectEdgesToReconnect", MAINTENANCE),
      Map.entry("graph/GraphDatabaseChecker#reclaimOrphanedEdgeSegments", MAINTENANCE),
      Map.entry("graph/LinkedEdgesCheck#findEdgesInto", MAINTENANCE),
      Map.entry("query/opencypher/procedures/db/DbMigrateLegacyTemporals#execute", "a maintenance write, through the per-bucket gate"),
      // GRAPH ENGINE
      Map.entry("graph/GraphEngine#forEachLightEdgeFarCopy", GRAPH_INTERNAL),
      Map.entry("graph/GraphEngine#getAllVertices", READ_THROUGH_GATE),
      Map.entry("graph/GraphEngine#lightEdgeTypesWithoutFarCopy", GRAPH_INTERNAL),
      Map.entry("graph/GraphEngine#reconnectEdgesFromSurvivors", GRAPH_INTERNAL),
      Map.entry("graph/IncomingEdgeLookup$Snapshot#addLightweightEdges", GRAPH_INTERNAL),
      Map.entry("graph/IncomingEdgeLookup#closure", GRAPH_INTERNAL),
      Map.entry("graph/IncomingEdgeLookup$Snapshot#scanEdgesInto", GRAPH_INTERNAL),
      Map.entry("function/sql/graph/SQLFunctionBellmanFord#getAllVertices", READ_THROUGH_GATE),
      Map.entry("graph/GAVVertex#providerCovers", GAV_INTERNAL),
      Map.entry("graph/olap/CSRBuilder#concreteEdgeTypes", GAV_INTERNAL),
      Map.entry("graph/olap/CSRBuilder#concreteVertexTypes", GAV_INTERNAL),
      Map.entry("graph/olap/GraphAnalyticalView#coversEdgeType", GAV_INTERNAL),
      Map.entry("graph/olap/GraphAnalyticalViewAutoCreate#createIfEligible",
          "runs when a database opens: counts the vertices and edges of every type to decide whether the automatic view fits its "
              + "limits (issue #11439): the totals go to the server log, answers no caller"),
      Map.entry("graph/olap/GraphAnalyticalView#coveredBucketIds",
          "resolves the buckets of the types the view covers, to check the bound user against each: answers a yes/no, describes no type"),
      Map.entry("graph/olap/GraphAnalyticalView#coversEveryEdge", GAV_INTERNAL),
      Map.entry("graph/olap/GraphAnalyticalView#holdsJoinedEdgeTypes", GAV_INTERNAL),
      Map.entry("graph/olap/GraphAnalyticalView#joinedVertexTypes", GAV_INTERNAL),
      Map.entry("graph/olap/GraphAnalyticalView#registerChangeListeners", GAV_INTERNAL),
      Map.entry("graph/olap/GraphAnalyticalView#unlistedVertexBuckets", GAV_INTERNAL),
      // QUERY PLANNING AND EXECUTION
      Map.entry("query/opencypher/Labels#areTypesDisjoint",
          "query planning: answers whether a record can be of two types, to choose the relationships a plan tells apart; describes no "
              + "type to the caller (issue #15731)"),
      Map.entry("query/opencypher/Labels#matchingVertexTypes", PLANNER),
      Map.entry("query/opencypher/ast/PatternPredicateExpression#checkScanOfTheFirstNodeReadable", PATTERN_CHECK),
      Map.entry("query/opencypher/ast/PatternPredicateExpression#checkTypesReadable", PATTERN_CHECK),
      Map.entry("query/opencypher/ast/PatternPredicateExpression#checkUntypedRelationshipsReadable", PATTERN_CHECK),
      Map.entry("query/opencypher/ast/PatternPredicateExpression#readsEveryEdgeType", PATTERN_CHECK),
      Map.entry("query/opencypher/executor/IdSeekValues#relationshipsHaveRecords",
          "query planning: answers whether any edge type holds lightweight edges, which a RID cannot fetch, to choose the id seek "
              + "or the walk; describes no type to the caller (issue #12134)"),
      Map.entry("query/opencypher/executor/CountStarShapeDetector$PairJoinStatistics#vertices", PLANNER),
      Map.entry("query/opencypher/executor/MatchStepBuilder#isTypeScanCheaperThanWalk",
          "query planning: sums the vertices of every vertex type into a cost estimate that picks a plan, answers no caller "
              + "(issue #11874)"),
      Map.entry("query/opencypher/executor/operators/GAVEdgeRef#trackedEdgeTypes", PLANNER),
      Map.entry("query/opencypher/executor/operators/MultiTypeNodeSeek#countVertices",
          "query execution: counts every vertex type through countType, which refuses a denied type, to weigh a computed IN list "
              + "against the scan (issue #15730): a count that picks a lookup, answers no caller"),
      Map.entry("query/opencypher/executor/steps/MatchNodeStep#countOfLabels",
          "query planning: sums the vertices of the labels, or of every vertex type for a node with none, into the number of records "
              + "the scan reads, to weigh an index seek of a computed IN list against it (issue #13966): a count that picks a plan, "
              + "answers no caller"),
      Map.entry("query/opencypher/executor/steps/PairHashJoinOp#executeOLTP", PLANNER),
      Map.entry("query/opencypher/executor/steps/PartitionedTriangleOp#executeOLTP", PLANNER),
      Map.entry("query/opencypher/executor/steps/TypeCountStep#countAllVertices", "counts each type through countType, which refuses a denied type"),
      Map.entry("query/opencypher/optimizer/CypherOptimizer#mayWalkAUnidirectionalEdge",
          "query planning: answers whether any edge type is unidirectional, to choose the node a pattern starts from; describes no "
              + "type to the caller (issue #15730)"),
      Map.entry("query/opencypher/optimizer/statistics/StatisticsProvider#coverOfVertexTypes",
          "query planning: weighs the indexes that answer a lookup over the vertex types a node pattern's labels select, counting "
              + "only the types the user may read (issues #15730, #15778)"),
      Map.entry("query/opencypher/optimizer/statistics/StatisticsProvider#getReadableVertexCardinality",
          "query planning: sums the vertices of the types the user may read into a cost estimate (issue #15730)"),
      Map.entry("query/sql/executor/FetchFromLightweightEdgeTypeStep#init", PLANNER),
      Map.entry("query/sql/executor/MatchExecutionPlanner#createRootPlan",
          "the untyped MATCH root scans every vertex bucket through the per-bucket gate, which refuses a denied type as MATCH (n) does"),
      Map.entry("query/sql/parser/FindReferencesStatement#resolveTypesToScan", READ_THROUGH_GATE),
      // GREMLIN
      Map.entry("gremlin/ArcadeCountGlobalStep#processNextStart", "a traversal: the count reads every bucket through the per-bucket gate, which refuses a denied type"),
      Map.entry("gremlin/ArcadeGraph#edges", READ_THROUGH_GATE),
      Map.entry("gremlin/ArcadeGraph#vertices", READ_THROUGH_GATE),
      Map.entry("gremlin/LightweightEdges#exist", GRAPH_INTERNAL),
      Map.entry("gremlin/LightweightEdges#lightweightTypeNames", GRAPH_INTERNAL),
      // IMPORT / EXPORT / CLIENTS
      Map.entry("gremlin/integration/importer/format/GraphSONImporterFormat#typeNames",
          "an import: collects the names of the types the target had before it, to tell an embedded document of a known type from a "
              + "plain map (issue #14830): describes no type to the caller"),
      Map.entry("integration/exporter/format/JsonlExporterFormat#exportDatabase", IMPORT_EXPORT),
      Map.entry("integration/importer/format/AbstractImporterFormat#countRecordsOfKind", IMPORT_EXPORT),
      Map.entry("integration/importer/format/CSVImporterFormat#findVertexByKey", IMPORT_EXPORT),
      Map.entry("console/Console#executeInfo", CLIENT),
      Map.entry("remote/RemoteDocumentType#getBuckets", CLIENT),
      Map.entry("remote/RemoteDocumentType#isSuperTypeOf", CLIENT)));

  @Test
  void everyWalkOfTheTypesThatAnswersACallerIsTheReadableOne() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    assertThat(classes).as("the census must read the classes of every module").hasSizeGreaterThan(3000);

    final Map<String, Set<String>> callSites = callSitesOf(classes);
    assertThat(callSites).as("the census must reach the call sites it is known to cover")
        .containsKeys("security/SecurityHelper#readableTypes");

    assertThat(CompiledClasses.unreviewed(callSites, ALLOWED)).as(
        "walk the types with SecurityHelper.readableTypes(database), or list the call site in ALLOWED with the reason it does "
            + "not present the schema to a caller").isEmpty();
    assertThat(CompiledClasses.stale(callSites, ALLOWED)).as("ALLOWED entries that no longer walk the types: remove them").isEmpty();
  }

  /**
   * The control: the shapes the source-text census could not see - a hoisted schema under another name, a method
   * reference, a call on an implementation, a class outside the {@code com.arcadedb} packages (#11273) - are call sites
   * here, written in classes of this module's own tests and read the way the census reads a module.
   */
  @Test
  void theCensusSeesEveryShapeOfTheWalk() throws Exception {
    final Map<String, byte[]> probes = CompiledClasses.ofTheProbes();
    assertThat(probes).as("the probes must be read as a module is").containsKey("org/acme/routes/OutOfPackageSchemaProbe.class");

    // the probes implement no Schema: the owners come from the modules, as in the census
    final Map<String, byte[]> withModules = new HashMap<>(CompiledClasses.ofEveryModule());
    withModules.putAll(probes);
    final Map<String, Set<String>> sites = callSitesOf(withModules);

    assertThat(sites.keySet()).contains("census/CensusProbe#hoisted", "census/CensusProbe#methodReference",
        "census/CensusProbe#onTheImplementation", "census/CensusProbe#inALambda", "census/CensusProbe$Nested#hoisted",
        "org/acme/routes/OutOfPackageSchemaProbe#listEveryTypeToTheCaller");
    assertThat(sites.keySet()).doesNotContain("census/CensusProbe#readable", "census/CensusProbe#notASchema");
  }

  /**
   * Every call site of the walk, keyed by {@code class#method}, with the owners it was called on. The owners are the
   * authority and every class that implements it, directly or through a super type.
   */
  private static Map<String, Set<String>> callSitesOf(final Map<String, byte[]> classes) {
    final Set<String> owners = CompiledClasses.implementationsOf(AUTHORITY, classes);
    return CompiledClasses.callSitesOf(classes, (owner, name, desc) -> owners.contains(owner) && WALK.equals(name) && WALK_DESC.equals(desc));
  }
}
