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
package com.arcadedb.integration.importer;

import com.arcadedb.Constants;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.Callable;
import com.arcadedb.utility.LongHashSet;
import com.arcadedb.utility.Pair;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;

/**
 * Importer of a Neo4j database exported in JSONL format. To export a Neo4j database follow the instructions in https://neo4j.com/labs/apoc/4.3/export/json/.
 * The resulting file contains one json per line.
 * <br>
 * Uses {@link GraphBatch} for high-performance bulk import: vertices are created with pre-allocated edge segments,
 * and edges are buffered in flat primitive arrays then flushed sorted by vertex for sequential I/O.
 * <br>
 * ID mapping uses a primitive {@link LongLongMap} when Neo4j IDs are canonical decimal numbers (the common case with APOC
 * exports), falling back to a {@link CompactStringLongMap} for any other ID, {@code "01"} included. The primitive map
 * uses ~24 bytes/entry and the compact one ~30 bytes plus the characters of the id, vs ~156 bytes/entry for a
 * {@code HashMap<String, RID>}.
 * <br>
 * Neo4j is a registered mark of Neo4j, Inc.
 *
 * @author Luca Garulli
 */
public class Neo4jImporter {
  protected            Database                       database;
  protected            Callable<Void, JSONObject>     parsingCallback;
  protected            int                            indexPageSize            = LSMTreeIndexAbstract.DEF_PAGE_SIZE;
  protected            int                            bucketsPerType           = 1;
  private              boolean                        closeDatabaseAfterImport = true;
  private              InputStream                    inputStream;
  private              String                         databasePath;
  private              String                         inputFile;
  private              boolean                        overwriteDatabase        = false;
  private              Type                           typeForDecimals          = Type.DECIMAL;
  private final        Map<String, Long>              totalVerticesByType      = new HashMap<>();
  private              long                           totalVerticesParsed      = 0L;
  private final        Map<String, Long>              totalEdgesByType         = new HashMap<>();
  private              long                           totalEdgesParsed         = 0L;
  private              long                           totalAttributesParsed    = 0L;
  private              int                            batchSize                = 10_000;
  private              long                           beginTimeVerticesCreation;
  private              long                           beginTimeEdgesCreation;
  private              boolean                        error                    = false;
  private final        ImporterContext                context;
  // THE LINES ALREADY COUNTED IN context.errors: THE FILE IS READ THREE TIMES, SO A BAD LINE IS MET IN EVERY PASS, AND ONE THAT ONLY A
  // LATER PASS FAILS ON (A NODE WITH NO id IS READ BY THE VERTEX PASS ONLY) MUST STILL BE COUNTED
  private final        LongHashSet                    errorLines               = new LongHashSet();
  private final        Map<String, Map<String, Type>> schemaProperties         = new HashMap<>();
  // Optional fractional seconds, zone offset and bracketed zone region id, so ISO-8601 values Neo4j
  // actually emits for LocalDateTime/OffsetDateTime/ZonedDateTime properties (e.g.
  // "2015-06-24T12:50:35.556+01:00" or "2015-06-24T12:50:35.556+01:00[Europe/London]") parse instead
  // of failing DateTimeFormatter's whole-string match on the trailing characters. The region id, when
  // present, is only consumed to satisfy the whole-string match: the numeric offset it accompanies
  // already pins the exact instant, so the region id itself is not needed to compute it.
  final static         DateTimeFormatter              dateTimeISO8601Format    = new DateTimeFormatterBuilder()
      .appendPattern("yyyy-MM-dd'T'HH:mm:ss")
      .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true).optionalEnd()
      .optionalStart().appendOffsetId()
      .optionalStart().appendLiteral('[').appendZoneRegionId().appendLiteral(']').optionalEnd()
      .optionalEnd()
      .toFormatter();
  // Vertex type holding the nodes that carry no label, and the super type of every label-derived type. The
  // reserved sentinel Cypher's own "no labels" bookkeeping uses (Labels.NO_LABEL_TYPE), not a literal "Node" -
  // found while fixing issue #6395: "Node" is exactly the kind of ordinary-looking name a real schema might
  // also want as a genuine label, and Labels.getLabels/getOwnLabels only ever filtered a supertype's name by
  // exact match against the two names that used to mean "no labels" (V, Vertex) - "Node" was never one of
  // them, so it leaked as a phantom label onto every node this importer produced (labels(n) reported
  // ["Node", "Person"] rather than ["Person"]) independently of, and before, that issue. Reusing the sentinel -
  // now filtered at every depth by construction - keeps the "one query reaches every imported vertex" property
  // this root exists for while making it invisible to labels() the same way it already is for Cypher's own
  // unlabelled nodes.
  private final static String                         ROOT_NODE_TYPE           = Labels.NO_LABEL_TYPE;

  // The property every imported vertex carries its Neo4j id in, unique on ROOT_NODE_TYPE. A node of the export can have
  // a property of that name of its own (a business key, a UUID): that value is kept under DISPLACED_ID_PROPERTY instead of
  // being overwritten by the Neo4j id (issue #12045).
  private static final String                         NEO4J_ID_PROPERTY        = "id";
  private static final String                         DISPLACED_ID_PROPERTY    = "_id";
  private              boolean                        displacedIdReported      = false;

  // Neo4j ID -> packed ArcadeDB RID mapping, populated during vertex pass.
  // Uses primitive LongLongMap for numeric IDs (common case), falls back to HashMap for non-numeric IDs.
  private              LongLongMap                    numericIdMap;
  private              CompactStringLongMap           stringIdMap;
  private              boolean                        useNumericIds            = true;

  public Neo4jImporter(final InputStream inputStream, final String... args) {
    parseArguments(args);
    this.inputStream = inputStream;
    this.context = new ImporterContext();
    if (inputStream == null)
      syntaxError("Input Stream is null");
  }

  public Neo4jImporter(final String... args) {
    parseArguments(args);
    this.context = new ImporterContext();
    if (inputFile == null)
      syntaxError("Missing input file. Use -f <file-path>");
  }

  public Neo4jImporter(final Database database, final ImporterContext context) {
    this.database = database;
    this.context = context;
    this.closeDatabaseAfterImport = false;
    initPackingConstants();
  }

  public static void main(final String[] args) throws IOException {
    new Neo4jImporter(args).run();
  }

  public void run() throws IOException {
    if (databasePath == null)
      log("Checking Neo4j database from file '%s'...", inputFile);
    else {
      log("Importing Neo4j database from file '%s' to '%s'", inputFile, databasePath);

      DatabaseFactory factory = new DatabaseFactory(databasePath);
      if (factory.exists()) {
        if (!overwriteDatabase) {
          error("Database already exists on path '%s'", databasePath);
          return;
        } else {
          database = factory.open();
          error("Found existent database at '%s', dropping it and recreate a new one", databasePath);
          database.drop();
        }
      }

      // CREATE THE DATABASE
      database = factory.create();
    }

    try {
      context.startedOn = System.currentTimeMillis();
      errorLines.clear();

      // PARSE THE FILE THE 1ST TIME TO CREATE THE SCHEMA AND CACHE EDGES IN RAM
      log("- Creation of the schema: types, properties and indexes");
      syncSchema();

      // PARSE THE FILE AGAIN TO CREATE VERTICES USING GRAPHBATCH
      log("- Creation of vertices started");
      beginTimeVerticesCreation = System.currentTimeMillis();
      parseVertices();

      // PARSE THE FILE AGAIN TO CREATE EDGES USING GRAPHBATCH
      log("- Creation of edges started: creating edges between vertices");
      beginTimeEdgesCreation = System.currentTimeMillis();
      parseEdges();

      final long elapsed = (System.currentTimeMillis() - context.startedOn) / 1000;

      log("***************************************************************************************************");
      // THE EDGES DROPPED FOR A MISSING ENDPOINT OR LABEL ARE NO LONGER IN warnings: THEY ARE skippedEdges, SO THE SUMMARY SAYS SO (#12047)
      log("Import of Neo4j database completed in %,d secs with %,d errors, %,d warnings and %,d skipped edges.", elapsed,
          context.errors.get(), context.warnings.get(), context.skippedEdges.get());
      log("\nSUMMARY\n");
      log("- Vertices.............: %,d", totalVerticesParsed);
      for (final Map.Entry<String, Long> entry : totalVerticesByType.entrySet()) {
        final String typeName = entry.getKey();
        final Long verticesByClass = totalVerticesByType.get(typeName);
        final long entries = verticesByClass != null ? verticesByClass : 0L;
        final String additional = "";

        log("-- %-20s: %,d %s", typeName, entries, additional);
      }
      log("- Edges................: %,d", totalEdgesParsed);
      for (final Map.Entry<String, Long> entry : totalEdgesByType.entrySet()) {
        final String typeName = entry.getKey();
        final Long edgesByClass = totalEdgesByType.get(typeName);
        final long entries = edgesByClass != null ? edgesByClass : 0L;
        final String additional = "";

        log("-- %-20s: %,d %s", typeName, entries, additional);
      }
      log("- Total attributes.....: %,d", totalAttributesParsed);
      log("***************************************************************************************************");
      log("");
      log("NOTES:");

      if (database != null)
        log("- you can find your new ArcadeDB database in '" + database.getDatabasePath() + "'");

    } finally {
      numericIdMap = null;
      stringIdMap = null;
      if (database != null && closeDatabaseAfterImport)
        database.close();
    }
  }

  public boolean isError() {
    return error;
  }

  private void syncSchema() throws IOException {
    final VertexType rootNodeType = database.getSchema().buildVertexType().withName(ROOT_NODE_TYPE)
        .withTotalBuckets(bucketsPerType).withIgnoreIfExists(true).create();
    rootNodeType.getOrCreateProperty("id", Type.STRING);
    rootNodeType.getOrCreateTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, new String[] { "id" }, indexPageSize);

    readFile(json -> {
      switch (json.getString("type")) {
      case "node":
        // A node with no labels is kept on the root type rather than dropped: it still carries an id and properties,
        // and the alternative is silent data loss.
        final Pair<String, List<String>> labels = typeNameFromLabels(json);
        if (labels == null) {
          inferPropertyType(json, ROOT_NODE_TYPE);
          break;
        }

        if (!database.getSchema().existsType(labels.getFirst())) {
          final VertexType type = database.getSchema().buildVertexType().withName(labels.getFirst())
              .withTotalBuckets(bucketsPerType).withIgnoreIfExists(true).create();
          if (labels.getSecond() != null) {
            for (final String parent : labels.getSecond()) {
              final VertexType parentType = database.getSchema().getOrCreateVertexType(parent);
              parentType.addSuperType(rootNodeType);

              type.addSuperType(parentType);
            }
          } else
            type.addSuperType(rootNodeType);
        }

        inferPropertyType(json, labels.getFirst());

        break;

      case "relationship":
        final String edgeLabel = json.has("label") && !json.isNull("label") ? validateLabel(json.getString("label")) : null;
        if (edgeLabel != null)
          database.getSchema().buildEdgeType().withName(edgeLabel).withTotalBuckets(bucketsPerType).withIgnoreIfExists(true)
              .create();

        inferPropertyType(json, edgeLabel);
        break;
      }
      return null;
    });
  }

  private void inferPropertyType(final JSONObject json, final String label) {
    if (!json.has("properties"))
      return;

    // TRY TO INFER PROPERTY TYPES
    final Map<String, Type> typeProperties = schemaProperties.computeIfAbsent(label, k -> new HashMap<>());

    final JSONObject properties = json.getJSONObject("properties");
    for (final String propName : properties.keySet()) {
      ++totalAttributesParsed;

      Type currentType = typeProperties.get(propName);
      if (currentType == null) {
        Object propValue = properties.get(propName);
        if (propValue != null && !propValue.equals(JSONObject.NULL)) {

          if (propValue instanceof String string) {
            // CHECK IF IT'S A DATE
            try {
              dateTimeISO8601Format.parse(string);
              currentType = Type.DATETIME;
            } catch (final DateTimeParseException e) {
              currentType = Type.STRING;
            }
          } else {
            if (propValue instanceof JSONObject object)
              propValue = object.toMap();
            else if (propValue instanceof JSONArray array)
              propValue = array.toList();

            currentType = Type.getTypeByValue(propValue);
          }

          typeProperties.put(propName, currentType);
        }
      }
    }
  }

  private void parseVertices() throws IOException {
    final AtomicInteger lineNumber = new AtomicInteger();
    numericIdMap = new LongLongMap(1024);
    useNumericIds = true;

    try (final GraphBatch batch = database.batch()
        .withBidirectional(false)
        .withWAL(false)
        .withPreAllocateEdgeChunks(true)
        .withCommitEvery(0)
        .build()) {

      // Whether the transaction opened below is still the current one. Cleared right before every commit -
      // LocalDatabase#commit() pops the transaction in a finally, so a commit that throws still leaves this
      // method's transaction off the stack, and rolling back after that would discard the CALLER's instead
      // (issue #7272).
      final boolean[] txOpen = { false };

      // The transaction this method pushed, so the commit and the rollback below can prove that the live one is
      // still it. The flag alone cannot prove that: parsingCallback belongs to the caller and runs inside the
      // loop, so it can resolve this method's transaction and leave the flag set - and because begin() nests,
      // what commit() would then find and resolve is the CALLER's outer transaction (issue #7328). Re-read after
      // every begin(), never assumed to survive one.
      final TransactionContext[] ownTx = { null };

      // Vertices an intermediate commit already made durable. context.createdVertices counts every vertex the
      // batch allocated, the ones still inside the transaction a failure rolls back included. Seeded from the
      // counter rather than from 0: the embedding constructor takes an ImporterContext from its caller, so a
      // context that already carries durable vertices would otherwise be zeroed by the correction below.
      final long[] committedVertices = { context.createdVertices.get() };

      // Whether the loop ran to its own trailing commit. Distinct from txOpen: a commit() that throws pops the
      // transaction in its own finally, so txOpen is already false there, yet the batch it failed to make
      // durable still has to come back off the counter.
      boolean completed = false;

      // Whether the transaction this method is about to use belongs to the import, as opposed to predating it -
      // and so whether this method may commit it, roll it back, and correct its own counters against it. Read
      // once, before the first begin() below, the same way every other row loop in the tree does (see
      // ImporterContext#importOwnsTransaction): asking again after begin() would always answer "the caller's",
      // since a transaction is then always active (issue #8073).
      final boolean ownsTransaction = context.importOwnsTransaction(database);

      // Owning the transaction ALWAYS begins a fresh one, unconditionally, exactly as before: parsingCallback
      // belongs to the caller and runs inside the loop below, so it can resolve a transaction it can see, and only
      // a nested transaction pushed here - strictly this method's own - keeps that from reaching up to whatever a
      // real caller transaction below it holds (issue #7328). Only a caller-owned transaction joins whatever is
      // already active rather than nesting a new one: begin() nests, and a nested commit below is independently
      // durable, so a caller who wrapped this import in a transaction to commit or discard it as a unit used to
      // find the vertices already on disk and a later rollback() taking nothing back (issue #8073). The `else if`
      // is defensive - importOwnsTransaction() already guarantees a transaction is active whenever it answers
      // false, for a caller that resolved its own transaction between that check and this call - so txOpen[0] is
      // set from whether THIS call actually pushed a transaction, not from ownsTransaction directly: were the
      // defensive branch ever taken, ownsTransaction would stay false while this call is nonetheless the only
      // one that pushed a transaction and can resolve it, and tying txOpen[0] to ownsTransaction there would leak
      // it - never committed, never rolled back.
      final boolean pushedTransaction;
      if (ownsTransaction) {
        database.begin();
        pushedTransaction = true;
      } else if (!database.isTransactionActive()) {
        log("- WARNING: importOwnsTransaction() answered false but no transaction was active on entry to "
            + "parseVertices(): the invariant it documents did not hold. Proceeding as if this import owns the "
            + "transaction it is about to push.");
        database.begin();
        pushedTransaction = true;
      } else
        pushedTransaction = false;
      txOpen[0] = pushedTransaction;
      ownTx[0] = currentTransaction();

      try {
        readFileSimple(json -> {
          lineNumber.incrementAndGet();

          switch (json.getString("type")) {
          case "node":
            context.parsed.incrementAndGet();
            ++totalVerticesParsed;
            if (context.parsed.get() > 0 && context.parsed.get() % 1_000_000 == 0) {
              final long elapsed = System.currentTimeMillis() - beginTimeVerticesCreation;
              log("- Status update: created %,d vertices (%,d vertices/sec)", context.createdVertices.get(),
                  context.createdVertices.get() / elapsed * 1000);
            }

            final Pair<String, List<String>> type = typeNameFromLabels(json);
            if (type == null) {
              log("- found vertex in line %d without labels. Importing it as '%s'.", lineNumber.get(), ROOT_NODE_TYPE);
              context.warnings.incrementAndGet();
            }

            final String typeName = type != null ? type.getFirst() : ROOT_NODE_TYPE;
            final String id = json.getString("id");

            try {
              final Map<String, Object> props;
              if (json.has("properties"))
                props = setProperties(json.getJSONObject("properties"), schemaProperties.get(typeName));
              else
                props = new HashMap<>();
              final Object ownId = props.put(NEO4J_ID_PROPERTY, id);
              if (ownId != null)
                keepDisplacedId(props, ownId, id);

              final MutableVertex vertex = batch.createVertex(typeName, props);
              final long packedRID = packRID(vertex.getIdentity());
              putId(id, packedRID);
              context.createdVertices.incrementAndGet();

              incrementVerticesByType(typeName);
            } catch (Exception e) {
              error("- Error on saving vertex with id %s: %s", id, e.getMessage());
              context.errors.incrementAndGet();
            }

            // Gated on pushedTransaction, not ownsTransaction: a transaction that predates this import is never
            // this method's to commit piecemeal, only to accumulate into and hand back to whoever owns it (issue
            // #8073), and gating on ownsTransaction alone would also skip this for a transaction the defensive
            // branch above pushed, which this method is nonetheless the only one able to commit or roll back.
            if (pushedTransaction && context.createdVertices.get() > 0 && (context.createdVertices.get() % batchSize == 0
                || ImporterTransactions.isBatchLarge(ownTx[0]))) {
              // Through the one commit protocol of this class, which restores the flag on failure (issues #8116,
              // #11046). Gated like the trailing commit: a parsingCallback that resolved this transaction leaves a
              // caller's on top, which is not this loop's to commit (issue #7328)
              commitOwnTransaction(txOpen, ownTx[0]);
              committedVertices[0] = context.createdVertices.get();
              database.begin();
              txOpen[0] = true;
              ownTx[0] = currentTransaction();
            }

            break;

          case "relationship":
            // READ IN THE EDGE PASS. NOT COUNTED AS SKIPPED: skippedEdges IS WHAT THE REPORT CALLS THE EDGES THE IMPORT
            // DROPPED, AND COUNTING EVERY RELATIONSHIP HERE REPORTED ALL OF THEM, CREATED OR NOT (ISSUE #12047)
            break;
          }

          if (parsingCallback != null)
            parsingCallback.call(json);

          return null;
        });

        // Gated on this method's own transaction being the live one, and NOT on the ambient
        // database.isTransactionActive(): begin() nests, so a live transaction here is no evidence that the live
        // one is the one this method pushed. Once that one is gone - a parsingCallback of the caller's that
        // resolved it, say - the ambient test sees the CALLER's outer transaction instead and commits that
        // (issue #7328, the same asymmetry #7272 fixed on the four other row loops).
        commitOwnTransaction(txOpen, ownTx[0]);
        txOpen[0] = false;
        committedVertices[0] = context.createdVertices.get();
        completed = true;
      } finally {
        // In the finally rather than in a catch so that an Error - an OutOfMemoryError is the one a large import
        // can realistically raise - resolves the transaction too.
        if (ownTransactionIsResolvable(txOpen[0], ownTx[0])) {
          txOpen[0] = false;
          try {
            database.rollback();
          } catch (final Exception rollbackFailure) {
            // Swallowed: a throw here would replace the failure the caller can actually act on with one about
            // the cleanup, and would skip the counter correction below.
            error("- Could not roll back after the vertex import failed: the transaction it opened may still be "
                + "on the stack: %s", rollbackFailure.getMessage());
          }
        }
        txOpen[0] = false;

        // Outside the txOpen branch above, because a commit() that threw has already popped its own transaction
        // and would otherwise leave the batch it failed to write counted as if it had survived. Gated on
        // pushedTransaction for the same reason the rollback above is: the vertices accumulated into a caller's own
        // transaction are the caller's to commit or discard, so their fate is not this method's to report on.
        if (!completed && pushedTransaction) {
          // What the report calls "created" has to be what survived: leaving the counter at the number of
          // vertices read would credit the import with the ones the rollback just took away.
          final long readVertices = context.createdVertices.get();
          context.createdVertices.set(committedVertices[0]);

          if (committedVertices[0] > 0)
            log("- Vertex import failed after %,d vertices: the import is PARTIAL - %,d of them an earlier batch "
                    + "commit made durable and they stay on the disk, the other %,d were rolled back", readVertices,
                committedVertices[0], readVertices - committedVertices[0]);
        }
      }
    }

    final long elapsedInSecs = (System.currentTimeMillis() - context.startedOn) / 1000;

    log("- Creation of vertices completed: created %,d vertices (%,d vertices/sec elapsed=%,d secs)",
        context.createdVertices.get(),
        elapsedInSecs > 0 ? (context.createdVertices.get() / elapsedInSecs) : 0, elapsedInSecs);
    log("- ID mapping mode: %s", useNumericIds ? "numeric (primitive long[])" : "string (HashMap)");
  }

  /**
   * Creates one edge, however the caller-ownership decision in {@link #parseEdges()} chose to: buffered into a
   * {@link GraphBatch} for its sorted bulk connect, or straight through {@link Vertex#newEdge} when the transaction
   * belongs to the caller and nothing here may publish ahead of it (issue #8073).
   */
  @FunctionalInterface
  private interface EdgeCreator {
    void create(RID fromRID, String type, RID toRID, Object[] propsArray);
  }

  private void parseEdges() throws IOException {
    final AtomicInteger lineNumber = new AtomicInteger();

    // Whether this call owns the transaction it is about to use. Read once, before either branch below might
    // begin one, the same way parseVertices() does (issue #8073). GraphBatch's sorted bulk connect algorithm ends
    // with an unconditional, independently durable commit as part of its own crash-safety design - even with no
    // periodic commits in between, so it can never simply "join" a caller's transaction the way a plain row loop
    // can. A caller-owned transaction therefore skips GraphBatch entirely below and creates each edge directly,
    // one at a time, into whatever transaction is already active: slower, but exact, and only taken on the path a
    // caller-owned transaction around this import is a shape anyone actually uses.
    final boolean ownsTransaction = context.importOwnsTransaction(database);

    final EdgeCreator edgeCreator;
    final GraphBatch batch;
    if (ownsTransaction) {
      batch = database.batch()
          .withBatchSize(batchSize)
          .withBidirectional(true)
          .withWAL(false)
          .withCommitEvery(batchSize)
          .build();
      edgeCreator = (fromRID, type, toRID, propsArray) -> {
        if (propsArray != null)
          batch.newEdge(fromRID, type, toRID, propsArray);
        else
          batch.newEdge(fromRID, type, toRID);
      };
    } else {
      batch = null;
      edgeCreator = (fromRID, type, toRID, propsArray) -> {
        final Vertex fromVertex = database.lookupByRID(fromRID, true).asVertex();
        // The 3-arg overload, not the deprecated 4-arg one that takes an explicit bidirectional flag: bidirectional
        // is now defined at the edge type's schema level, and a literal true here never triggers the deprecated
        // overload's only extra behavior (throwing when !bidirectional && type.isBidirectional()), so the two calls
        // are exactly equivalent - no reason to add a new call site for the deprecated one.
        fromVertex.newEdge(type, toRID, propsArray);
      };
    }

    // Java 9+'s try-with-resources over an already-declared effectively-final variable: null-safe (batch is null on
    // the caller-owned-transaction path, where try-with-resources skips close() rather than throwing), and unlike
    // a manual try/finally it attaches a close() failure as SUPPRESSED to a readFileSimple() failure instead of
    // replacing it, so a double failure does not hide which one happened first.
    try (batch) {
      readFileSimple(json -> {
        lineNumber.incrementAndGet();

        switch (json.getString("type")) {
        case "node":
          break;

        case "relationship":
          context.parsed.incrementAndGet();
          ++totalEdgesParsed;
          if (context.parsed.get() > 0 && context.parsed.get() % 1_000_000 == 0) {
            final long elapsed = System.currentTimeMillis() - beginTimeEdgesCreation;
            log("- Status update: created %,d edges %s (%,d edges/sec)", context.createdEdges.get(), totalEdgesByType,
                context.createdEdges.get() / elapsed * 1000);
          }

          final String type = json.has("label") && !json.isNull("label") ? validateLabel(json.getString("label")) : null;
          if (type == null) {
            log("- found edge in line %d without labels. Skip it.", lineNumber.get());
            context.skippedEdges.incrementAndGet();
            return null;
          }

          final JSONObject start = json.getJSONObject("start");
          final String startId = start.getString("id");
          final long fromPacked = getId(startId);
          if (fromPacked == LongLongMap.EMPTY) {
            log("- cannot create relationship with id '%s' in line %d. Vertex id '%s' not found. Skip it.", json.getString("id", ""), lineNumber.get(), startId);
            // THE EDGE IS DROPPED: skippedEdges, THE COUNTER THE CSV ROUTE REPORTS THE SAME CASE IN (ISSUE #12047)
            context.skippedEdges.incrementAndGet();
            return null;
          }

          final JSONObject end = json.getJSONObject("end");
          final String endId = end.getString("id");
          final long toPacked = getId(endId);
          if (toPacked == LongLongMap.EMPTY) {
            log("- cannot create relationship with id '%s' in line %d. Vertex id '%s' not found. Skip it.", json.getString("id", ""), lineNumber.get(), endId);
            context.skippedEdges.incrementAndGet();
            return null;
          }

          final RID fromRID = unpackRID(fromPacked);
          final RID toRID = unpackRID(toPacked);

          try {
            Object[] propsArray = null;
            if (json.has("properties")) {
              final Map<String, Object> edgeProps = setProperties(json.getJSONObject("properties"), schemaProperties.get(type));
              if (!edgeProps.isEmpty()) {
                // Flatten map to key-value array
                propsArray = new Object[edgeProps.size() * 2];
                int i = 0;
                for (final Map.Entry<String, Object> entry : edgeProps.entrySet()) {
                  propsArray[i++] = entry.getKey();
                  propsArray[i++] = entry.getValue();
                }
              }
            }

            edgeCreator.create(fromRID, type, toRID, propsArray);

            context.createdEdges.incrementAndGet();
            incrementEdgesByType(type);
          } catch (Exception e) {
            error("- Error on saving edge between %s and %s: %s", fromRID, toRID, e.getMessage());
            context.errors.incrementAndGet();
          }

          break;
        }

        if (parsingCallback != null)
          parsingCallback.call(json);

        return null;
      });
    }

    final long elapsedInSecs = (System.currentTimeMillis() - context.startedOn) / 1000;

    log("- Creation of edges completed: created %,d edges, (%,d edges/sec elapsed=%,d secs)", context.createdEdges.get(),
        elapsedInSecs > 0 ? (context.createdEdges.get() / elapsedInSecs) : 0, elapsedInSecs);
  }

  /**
   * Keeps the node's own {@code id} property, which the Neo4j id has just replaced in {@code props}, under
   * {@link #DISPLACED_ID_PROPERTY}, and says so once per import in the report. A node that already has a
   * {@code DISPLACED_ID_PROPERTY} of its own has nowhere to keep it: the vertex is refused (counted as an error) rather than
   * stored without one of the two values.
   */
  private void keepDisplacedId(final Map<String, Object> props, final Object ownId, final String neo4jId) {
    if (props.containsKey(DISPLACED_ID_PROPERTY))
      throw new ImportException(
          "Node " + neo4jId + " has both an '" + NEO4J_ID_PROPERTY + "' and an '" + DISPLACED_ID_PROPERTY + "' property: '"
              + NEO4J_ID_PROPERTY + "' holds the Neo4j id after the import, so its own value would be lost");

    props.put(DISPLACED_ID_PROPERTY, ownId);
    if (!displacedIdReported) {
      displacedIdReported = true;
      context.addWarning("Node properties named '" + NEO4J_ID_PROPERTY + "' (first on node " + neo4jId + ") are kept as '"
          + DISPLACED_ID_PROPERTY + "': '" + NEO4J_ID_PROPERTY + "' holds the Neo4j id of every imported vertex");
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  ID mapping: numeric (primitive) or string (HashMap) mode
  // ═══════════════════════════════════════════════════════════════════

  /**
   * Stores a Neo4j ID -> packed RID mapping. Tries numeric mode first; on the first ID that is not the canonical decimal
   * form of a long, migrates all existing entries to the string HashMap and switches permanently.
   * <p>
   * Canonical only: {@code "01"}, {@code "+1"} and {@code "-0"} parse to the same long as another id, so taking them on the
   * numeric path made two nodes share one entry - the second replaced the first, and the relationships of the first were
   * attached to the second - and the migration, which re-keys every entry with {@code Long.toString}, then lost the
   * spelling the relationships use (issue #12046). {@link CanonicalNumber#parseLong} decides, and it also refuses
   * {@code Long.MIN_VALUE}, the empty marker of {@link LongLongMap}, which could not be stored as a key.
   */
  private void putId(final String id, final long packedRID) {
    if (useNumericIds) {
      final long numericId = CanonicalNumber.parseLong(id);
      if (numericId != CanonicalNumber.NOT_CANONICAL_LONG) {
        numericIdMap.put(numericId, packedRID);
        return;
      }
      migrateToStringMode();
    }
    stringIdMap.put(id, packedRID);
  }

  /**
   * Looks up a Neo4j ID and returns the packed RID, or {@link LongLongMap#EMPTY} if not found.
   */
  private long getId(final String id) {
    if (useNumericIds) {
      // WHILE IN NUMERIC MODE EVERY STORED ID IS CANONICAL: ANY OTHER SPELLING NAMES A NODE THAT IS NOT THERE
      final long numericId = CanonicalNumber.parseLong(id);
      return numericId == CanonicalNumber.NOT_CANONICAL_LONG ? LongLongMap.EMPTY : numericIdMap.get(numericId);
    }
    // CompactStringLongMap.MISSING IS LongLongMap.EMPTY: BOTH ARE Long.MIN_VALUE
    return stringIdMap.get(id);
  }

  /**
   * Migrates from primitive LongLongMap to HashMap when an ID that is not the canonical decimal form of a long is
   * encountered.
   */
  private void migrateToStringMode() {
    log("- Neo4j ID that is not the canonical form of a number detected, switching to string-based ID mapping");
    useNumericIds = false;
    stringIdMap = new CompactStringLongMap(numericIdMap.size() * 2);
    numericIdMap.forEach((key, value) -> stringIdMap.put(Long.toString(key), value));
    numericIdMap = null;
  }

  // Bit layout for packing RID (bucketId, position) into a single long.
  // Default: 10 bits for bucket (max 1,023) and 53 bits for position (max ~9 quadrillion).
  // Adjustable via -bucketBits <n> to support databases with more buckets at the cost of position range.
  // The sign bit is never used: a packed RID is never negative, so it can never be LongLongMap.EMPTY (Long.MIN_VALUE),
  // which getId() answers for "not found". Using all 64 bits made the first record of bucket 512 pack to exactly that
  // value, and every relationship of that vertex was skipped as "vertex not found" (found while working on #15210).
  private              int  bucketBits  = 10;
  private              int  maxBucketId;
  private              long posMask;

  private void initPackingConstants() {
    maxBucketId = (1 << bucketBits) - 1;
    posMask = (1L << (63 - bucketBits)) - 1;
  }

  /** Packs a RID (bucketId, position) into a single non-negative long. */
  long packRID(final RID rid) {
    final int bucketId = rid.getBucketId();
    if (bucketId > maxBucketId)
      throw new IllegalStateException(
          "Bucket ID " + bucketId + " exceeds the " + bucketBits + "-bit maximum (" + maxBucketId
              + "). Use -bucketBits <n> to increase (e.g. -bucketBits 16 supports up to 65,535 buckets).");
    // A POSITION PAST THE MASK USED TO BE TRUNCATED SILENTLY, AND THE RELATIONSHIPS OF THE VERTEX WENT TO ANOTHER RECORD
    if (rid.getPosition() > posMask)
      throw new IllegalStateException(
          "Position " + rid.getPosition() + " of " + rid + " exceeds the " + (63 - bucketBits) + "-bit maximum (" + posMask
              + "). Use -bucketBits <n> to decrease the bits of the bucket id.");
    return ((long) bucketId << (63 - bucketBits)) | rid.getPosition();
  }

  /** Unpacks a long back into a RID. */
  RID unpackRID(final long packed) {
    return new RID((int) (packed >>> (63 - bucketBits)), packed & posMask);
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Property conversion
  // ═══════════════════════════════════════════════════════════════════

  private Map<String, Object> setProperties(final JSONObject properties, final Map<String, Type> typeSchema) {
    final Map<String, Object> result = new HashMap<>();

    for (final String propName : properties.keySet()) {
      Object propValue = properties.get(propName);

      if (propValue == JSONObject.NULL)
        propValue = null;
      else if (propValue instanceof JSONObject object)
        propValue = setProperties(object, null);
      else if (propValue instanceof JSONArray array)
        propValue = array.toList();
      else if (propValue instanceof String string && typeSchema != null && typeSchema.get(propName) == Type.DATETIME) {
        try {
          final TemporalAccessor parsed = dateTimeISO8601Format.parse(string);
          final Instant instant = parsed.isSupported(ChronoField.OFFSET_SECONDS) ?
              OffsetDateTime.from(parsed).toInstant() :
              LocalDateTime.from(parsed).atZone(ZoneId.systemDefault()).toInstant();
          propValue = instant.toEpochMilli();
        } catch (final DateTimeException e) {
          // Covers both parse() (DateTimeParseException) and the from() resolution calls above,
          // which are declared to throw the broader DateTimeException.
          log("Invalid date '%s', ignoring conversion to timestamp and leaving it as string", propValue);
          context.errors.incrementAndGet();
        }
      } else if (propValue instanceof BigDecimal) {
        propValue = typeForDecimals.newInstance(propValue);
      }

      result.put(propName, propValue);
    }

    return result;
  }

  public InputStream openInputStream() throws IOException {
    if (inputStream != null) {
      inputStream.reset();
      return inputStream;
    }

    final File file = new File(inputFile);
    if (!file.exists()) {
      error = true;
      throw new IllegalArgumentException("File '" + inputFile + "' not found");
    }

    return file.getName().endsWith("gz") ? new GZIPInputStream(new FileInputStream(file)) : new FileInputStream(file);
  }

  /**
   * Reads the JSONL file line by line, calling the callback for each valid JSON record.
   * Used by syncSchema (which only reads, no record creation) with its own transaction management.
   */
  /** The transaction on top of this thread's stack, see {@link ImporterTransactions#currentTransaction}. */
  private TransactionContext currentTransaction() {
    return ImporterTransactions.currentTransaction(database);
  }

  /** Whether the loop's own transaction is the live one, see {@link ImporterTransactions#isOwnTransactionLive}. */
  private boolean ownTransactionIsResolvable(final boolean txOpen, final TransactionContext ownTransaction) {
    return ImporterTransactions.isOwnTransactionLive(database, txOpen, ownTransaction);
  }

  /**
   * Commits the loop's own transaction through the one commit protocol of the importers, which restores the flag when the
   * commit fails without resolving it (issue #11046), see {@link ImporterTransactions#commitOwnTransaction}.
   */
  private void commitOwnTransaction(final boolean[] txOpen, final TransactionContext ownTransaction) {
    ImporterTransactions.commitOwnTransaction(database, txOpen, ownTransaction);
  }

  private void readFile(final Callable<Void, JSONObject> callback) throws IOException {
    database.begin();
    // Whether the transaction just opened is still the current one - cleared by the commit below so a rollback in the
    // finally can never pop a transaction this method has already committed away, let alone the caller's own (issue
    // #7272), and restored when that commit fails without resolving it (issue #11046).
    final boolean[] txOpen = { true };
    // The transaction this method pushed, so the commit and the rollback below can prove the live one is still it.
    // See the same pair in parseVertices(): begin() nests, and the callback can resolve this transaction from
    // under us (issue #7328).
    final TransactionContext ownTx = currentTransaction();

    try {
      try (InputStream inputStream = openInputStream()) {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream, DatabaseFactory.getDefaultCharset()))) {
          for (long lineNumber = 0; ; ++lineNumber) {
            try {
              final String line = reader.readLine();
              if (line == null)
                break;

              final JSONObject json = new JSONObject(line);
              final String type = json.getString("type");
              if ("node".equals(type) || "relationship".equals(type))
                callback.call(json);
              else {
                log("Invalid 'type' content on line %d of the input JSONL file. The line will be ignored. JSON: %s", lineNumber, line);
                countLineError(lineNumber);
              }
            } catch (final JSONException e) {
              log("Error on parsing json on line %d of the input JSONL file. The line will be ignored.", lineNumber);
              countLineError(lineNumber);
            }
          }
        }
      }

      // Gated on this method's own transaction being the live one rather than on the ambient
      // database.isTransactionActive(), for the reason spelled out at the same point in parseVertices(): begin()
      // nests, so ambient liveness is no evidence that the live transaction is the one this method pushed
      // (issue #7328).
      commitOwnTransaction(txOpen, ownTx);
      txOpen[0] = false;
    } finally {
      // In the finally rather than in a catch so that an Error - an OutOfMemoryError is the one a large import
      // can realistically raise - resolves the transaction too.
      if (ownTransactionIsResolvable(txOpen[0], ownTx)) {
        try {
          database.rollback();
        } catch (final Exception rollbackFailure) {
          // Swallowed: a throw here would replace the failure the caller can actually act on - the I/O error that
          // aborted the read - with one about the cleanup.
          error("- Could not roll back after reading the input failed: the transaction it opened may still be on "
              + "the stack: %s", rollbackFailure.getMessage());
        }
      }
    }
  }

  /** Counts the bad line once, whichever pass meets it first. */
  private void countLineError(final long lineNumber) {
    if (errorLines.add(lineNumber))
      context.errors.incrementAndGet();
  }

  /**
   * Simplified file reader for vertex/edge passes that use GraphBatch.
   * GraphBatch handles its own transaction management, so this method just reads and dispatches.
   */
  private void readFileSimple(final Callable<Void, JSONObject> callback) throws IOException {
    try (InputStream inputStream = openInputStream()) {
      try (BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream, DatabaseFactory.getDefaultCharset()))) {
        for (long lineNumber = 0; ; ++lineNumber) {
          try {
            final String line = reader.readLine();
            if (line == null)
              break;

            final JSONObject json = new JSONObject(line);
            final String type = json.getString("type");
            if ("node".equals(type) || "relationship".equals(type))
              callback.call(json);
            else {
              log("Invalid 'type' content on line %d of the input JSONL file. The line will be ignored. JSON: %s", lineNumber, line);
              countLineError(lineNumber);
            }
          } catch (final JSONException e) {
            log("Error on parsing json on line %d of the input JSONL file. The line will be ignored.", lineNumber);
            countLineError(lineNumber);
          }
        }
      }
    }
  }

  private void incrementVerticesByType(final String label) {
    final Long vertices = totalVerticesByType.get(label);
    totalVerticesByType.put(label, vertices == null ? 1 : vertices + 1);
  }

  private void incrementEdgesByType(final String label) {
    final Long edges = totalEdgesByType.get(label);
    totalEdgesByType.put(label, edges == null ? 1 : edges + 1);
  }

  private Pair<String, List<String>> typeNameFromLabels(final JSONObject json) {
    final JSONArray nodeLabels = json.has("labels") && !json.isNull("labels") ? json.getJSONArray("labels") : null;
    if (nodeLabels != null && !nodeLabels.isEmpty()) {
      if (nodeLabels.length() > 1) {
        // MULTI LABEL, CREATE A NEW MIXED TYPE THAT EXTEND ALL THE LABELS BY USING INHERITANCE
        final List<String> list = nodeLabels.toList().stream().map(String.class::cast).map(Neo4jImporter::validateLabel)
            .sorted(Comparator.naturalOrder()).collect(Collectors.toList());
        return new Pair<>(String.join(Labels.LABEL_SEPARATOR, list), list);
      } else
        return new Pair<>(validateLabel((String) nodeLabels.get(0)), null);
    }
    return null;
  }

  /**
   * Validates an untrusted import label before it becomes a type name and, through it, an on-disk file name.
   * <p>
   * Neo4j allows any string in a backtick-quoted label, and almost all of them survive here: a type name is
   * percent-encoded on its way to the bucket name, and the component-file name is parsed right-to-left off its
   * fixed {@code .fileId.pageSize.vVersion.ext} tail, so dots, accents and colons round-trip. Only four classes of
   * label are refused, and each of them for a reason that cannot be encoded away.
   */
  static String validateLabel(final String label) {
    if (label == null)
      return null;

    if (label.isEmpty())
      throw new ImportException("Invalid label: it cannot be empty");

    // Would address a file outside the database directory once used as a bucket name.
    if (label.indexOf('/') > -1 || label.indexOf('\\') > -1 || ".".equals(label) || "..".equals(label))
      throw new ImportException("Invalid label '" + label + "': it cannot contain path separators or be '.' or '..'");

    // Left untouched by percent-encoding and not a legal file name character on Windows.
    if (label.indexOf('*') > -1)
      throw new ImportException("Invalid label '" + label + "': it cannot contain '*'");

    // The labels of a multi-label node are joined with this separator to build the composite type name, so a label
    // containing it would be indistinguishable from a composite of two labels.
    if (label.contains(Labels.LABEL_SEPARATOR))
      throw new ImportException("Invalid label '" + label + "': '" + Labels.LABEL_SEPARATOR
          + "' is reserved to join the labels of a multi-label node");

    // TypeBuilder refuses a comma in a type name: an index name embeds its property list as "Type[a,b]".
    if (label.indexOf(',') > -1)
      throw new ImportException("Invalid label '" + label + "': it cannot contain ','");

    return label;
  }

  private void log(final String text, final Object... args) {
    if (args.length == 0)
      System.out.println(text);
    else
      System.out.printf(text + "%n", args);
  }

  private void error(final String text, final Object... args) {
    if (args.length == 0)
      System.out.println(text);
    else
      System.out.println(text.formatted(args));
  }

  private void syntaxError(final String s) {
    log("Syntax error: " + s);
    error = true;
    printHelp();
  }

  private void printHeader() {
    log(Constants.PRODUCT + " " + Constants.getVersion() + " - Neo4j Importer");
  }

  private void printHelp() {
    log("Use:");
    log("-d <database-path>: create a database from the Neo4j export");
    log("-i <input-file>: path to the Neo4j export file in JSONL format");
    log("-o: overwrite an existent database");
    log("-decimalType <type>: use <type> for decimals. <type> can be FLOAT, DOUBLE and DECIMAL. By default decimalType is DECIMAL.");
    log("-bucketBits <n>: bits for bucket ID in RID packing (default 10, max bucket ID 1,023). Increase if you have many types/buckets.");
  }

  private void parseArguments(final String... args) {
    printHeader();

    String state = null;
    for (final String arg : args) {
      if ("-?".equals(arg))
        printHelp();
      else if ("-d".equals(arg))
        state = "databasePath";
      else if ("-i".equals(arg))
        state = "inputFile";
      else if ("-o".equals(arg))
        overwriteDatabase = true;
      else if ("-b".equals(arg))
        state = "batchSize";
      else if ("-decimalType".equals(arg))
        state = "decimalType";
      else if ("-bucketBits".equals(arg))
        state = "bucketBits";
      else if (state != null) {
        if ("databasePath".equals(state))
          databasePath = arg;
        else if ("inputFile".equals(state))
          inputFile = arg;
        else if ("batchSize".equals(state))
          batchSize = Integer.parseInt(arg);
        else if ("decimalType".equals(state))
          typeForDecimals = Type.valueOf(arg.toUpperCase(Locale.ENGLISH));
        else if ("bucketBits".equals(state)) {
          bucketBits = Integer.parseInt(arg);
          if (bucketBits < 1 || bucketBits > 32)
            syntaxError("bucketBits must be between 1 and 32");
        }
      }
    }

    initPackingConstants();
  }

  // ═══════════════════════════════════════════════════════════════════
  //  LongLongMap: open-addressing primitive long-to-long hash map
  // ═══════════════════════════════════════════════════════════════════

  /**
   * Open-addressing hash map from primitive long to primitive long, with no object overhead.
   * Uses ~24 bytes per entry at 70% load factor (16 bytes for key+value arrays + table overhead).
   * Modeled after {@code GraphImporter.IntIntMap} but with long keys and values.
   */
  static final class LongLongMap {
    static final long EMPTY = Long.MIN_VALUE;

    private long[] keys;
    private long[] values;
    private int    mask;
    private int    size;
    private int    threshold;

    LongLongMap(final int expected) {
      int cap = Integer.highestOneBit(Math.max(16, (int) (expected / 0.7))) << 1;
      keys = new long[cap];
      values = new long[cap];
      mask = cap - 1;
      threshold = (int) (cap * 0.7);
      Arrays.fill(keys, EMPTY);
    }

    void put(final long key, final long value) {
      if (key == EMPTY)
        throw new IllegalArgumentException("Key cannot be Long.MIN_VALUE (reserved as EMPTY sentinel)");
      if (size >= threshold)
        resize();
      int i = index(key);
      while (keys[i] != EMPTY && keys[i] != key)
        i = (i + 1) & mask;
      if (keys[i] == EMPTY)
        size++;
      keys[i] = key;
      values[i] = value;
    }

    /**
     * Stores {@code value} for {@code key} unless the map already holds the key.
     *
     * @return the value already held for {@code key}, or {@link #EMPTY} when this call stored it
     */
    long putIfAbsent(final long key, final long value) {
      if (key == EMPTY)
        throw new IllegalArgumentException("Key cannot be Long.MIN_VALUE (reserved as EMPTY sentinel)");
      int i = index(key);
      while (keys[i] != EMPTY) {
        if (keys[i] == key)
          return values[i];
        i = (i + 1) & mask;
      }
      keys[i] = key;
      values[i] = value;
      if (++size >= threshold)
        resize();
      return EMPTY;
    }

    long get(final long key) {
      int i = index(key);
      while (keys[i] != EMPTY) {
        if (keys[i] == key)
          return values[i];
        i = (i + 1) & mask;
      }
      return EMPTY;
    }

    int size() {
      return size;
    }

    void forEach(final LongLongConsumer consumer) {
      for (int i = 0; i < keys.length; i++)
        if (keys[i] != EMPTY)
          consumer.accept(keys[i], values[i]);
    }

    private int index(final long key) {
      // Fibonacci hashing for good distribution
      return (int) ((key * 0x9E3779B97F4A7C15L) >>> (64 - Integer.numberOfTrailingZeros(keys.length))) & mask;
    }

    private void resize() {
      final int newCap = keys.length << 1;
      final long[] oldKeys = keys;
      final long[] oldValues = values;
      keys = new long[newCap];
      values = new long[newCap];
      mask = newCap - 1;
      threshold = (int) (newCap * 0.7);
      Arrays.fill(keys, EMPTY);
      for (int i = 0; i < oldKeys.length; i++)
        if (oldKeys[i] != EMPTY) {
          int j = index(oldKeys[i]);
          while (keys[j] != EMPTY)
            j = (j + 1) & mask;
          keys[j] = oldKeys[i];
          values[j] = oldValues[i];
        }
    }

    @FunctionalInterface
    interface LongLongConsumer {
      void accept(long key, long value);
    }
  }
}
