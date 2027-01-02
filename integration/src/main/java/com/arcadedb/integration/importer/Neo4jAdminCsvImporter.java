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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.IndexMaintenanceSuspension;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.univocity.parsers.common.TextParsingException;
import com.univocity.parsers.csv.CsvParser;
import com.univocity.parsers.csv.CsvParserSettings;

import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

/**
 * Imports the CSV layout {@code neo4j-admin database import full} consumes: node and relationship groups, each made of a
 * header and one or more data files, with columns typed as {@code name:ID(Group)}, {@code :LABEL}, {@code :START_ID(Group)},
 * {@code :END_ID(Group)}, {@code :TYPE}, {@code :IGNORE} and typed properties ({@code name:int}, {@code name:string[]}, ...).
 * <p>
 * As in {@code neo4j-admin}, the header of a group is the first line of its first file: a separate header file holds only
 * that line, and a group without one simply starts its first data file with it. Every file may be gzipped or zipped
 * whatever its extension: the compression is read from the content.
 * <p>
 * Nodes become vertices of the type openCypher's {@code CREATE} gives the same labels ({@code A~B} for a node labelled
 * {@code A} and {@code B}, extending both), so {@code labels(n)} and {@code MATCH (n:A)} answer as they would on Neo4j.
 * The id of a node is kept as a property only when its {@code :ID} column has a name, as {@code neo4j-admin} does.
 * Property values are converted to the type the header declares, and no schema property is declared: a property name can
 * carry different types in different groups, which a Neo4j graph allows.
 * <p>
 * The import runs in two passes, both through {@link GraphBatch}: the node groups create the vertices (WAL off by default)
 * and fill the id map, then the relationship groups create the edges, buffered and connected sorted by vertex. Ids are kept
 * per id group, in a primitive map while they are canonical decimal numbers and in a {@link CompactStringLongMap} otherwise.
 * <p>
 * Usage from an embedded application:
 * <pre>{@code
 * Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database)
 *     .nodes(new File("nodes_headers_1.csv"), new File("nodes_1.csv.gzip"))
 *     .relationships(new File("rels_headers_1.csv"), new File("rels_1.csv.gzip"))
 *     .skipDuplicateNodes(true)
 *     .ignoreEmptyStrings(true)
 *     .run();
 * }</pre>
 * The import commits its own transactions, so it refuses to start inside one the caller opened. Nothing else may write to
 * the vertices it creates while it runs: as {@code GraphImporter}, the edge pass tells {@link GraphBatch} that the first edge
 * it adds to a vertex in a direction finds its edge list empty (issue #9575), which is true of a vertex this import has just
 * created and saves a read of it, but an edge another transaction added to it in the meantime would no longer be reachable
 * from it.
 * <br>
 * Neo4j is a registered mark of Neo4j, Inc.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class Neo4jAdminCsvImporter {
  /** How {@code :ID}, {@code :START_ID} and {@code :END_ID} values are read, as {@code neo4j-admin --id-type}. */
  public enum IdType {
    /** Any string; the default. A named {@code :ID} column stores it as a string property. */
    STRING,
    /** A long integer. A named {@code :ID} column stores it as a long property. */
    INTEGER
  }

  /**
   * What the import did. {@code badNodesSkipped} counts node rows refused because their id was empty;
   * {@code badRelationshipsSkipped} counts relationships skipped because an endpoint was empty or not imported, or the
   * type was missing.
   */
  public record Stats(long nodes, long relationships, long duplicateNodesSkipped, long badNodesSkipped, long badRelationshipsSkipped,
                      long elapsedMillis) {
  }

  private static final String      DEFAULT_ID_GROUP    = "";
  private static final Object[]    NO_PROPERTIES       = new Object[0];
  private static final int         MAX_LOGGED_PROBLEMS = 100;
  private static final int         MAX_HEADER_COLUMNS  = 8192;
  // THE WIDEST ROW READ WITH ignoreExtraColumns: THE PARSER KEEPS ONE ARRAY OF THIS SIZE
  private static final int         MAX_ROW_COLUMNS     = 65_536;
  // OPTIONS OF neo4j-admin THAT ONLY TUNE ITS OWN RESOURCES OR REPORTING
  private static final Set<String> IGNORED_OPTIONS     = Set.of("high-io", "high-parallel-io", "processors", "threads", "max-memory",
      "report-file", "verbose", "skip-bad-entries-logging", "cache-on-heap", "read-buffer-size");
  private static final int         PROGRESS_EVERY      = 1_000_000;
  // RID PACKING OF THE ORDINAL TABLE: 16 BITS OF BUCKET ID, 48 BITS OF POSITION
  private static final int         POSITION_BITS       = 48;
  private static final long        POSITION_MASK       = (1L << POSITION_BITS) - 1;
  private static final int         CHUNK_SHIFT         = 16;
  private static final int         CHUNK_SIZE          = 1 << CHUNK_SHIFT;
  private static final int         CHUNK_MASK          = CHUNK_SIZE - 1;

  private final List<Group> nodeGroups                = new ArrayList<>();
  private final List<Group> relationshipGroups        = new ArrayList<>();
  private       Database    database;
  private       char        delimiter                 = ',';
  private       char        arrayDelimiter            = ';';
  private       char        quote                     = '"';
  private       IdType      idType                    = IdType.STRING;
  private       Charset     charset                   = StandardCharsets.UTF_8;
  private       boolean     skipDuplicateNodes        = false;
  private       boolean     skipBadRelationships      = true;
  private       long        badTolerance              = -1;
  private       boolean     ignoreEmptyStrings        = false;
  private       boolean     ignoreExtraColumns        = false;
  private       boolean     trimStrings               = false;
  private       boolean     autoSkipSubsequentHeaders = false;
  private       boolean     normalizeTypes            = true;
  private       boolean     useWAL                    = false;
  private       int         commitEvery               = 50_000;

  // STATE OF ONE RUN
  private final Map<String, IdSpace> idSpaces           = new HashMap<>();
  private final Set<String>          edgeTypes          = new HashSet<>();
  private       long[][]             ridByOrdinal       = new long[16][];
  private       long[][]             outEdgeSeen        = new long[16][];
  private       long[][]             inEdgeSeen         = new long[16][];
  private       long                 ordinals           = 0;
  private       long                 nodes              = 0;
  private       long                 relationships      = 0;
  private       long                 duplicateNodes     = 0;
  private       long                 badNodes           = 0;
  private       long                 badRelationships   = 0;
  private       long                 loggedProblems     = 0;
  private       boolean              started            = false;
  // SET BY cancel() FROM ANY THREAD, READ ONCE PER ROW BY THE THREAD OF THE IMPORT
  private volatile boolean           cancelled          = false;

  public Neo4jAdminCsvImporter(final Database database) {
    if (database == null)
      throw new IllegalArgumentException("Database is null");
    this.database = database;
  }

  /** For the command line, which validates the input before it creates the database the import writes to. */
  private Neo4jAdminCsvImporter() {
  }

  /**
   * Adds a node group: the first line of the first file is the header, every other line of every file is a node.
   *
   * @param files the header file followed by the data files, as {@code neo4j-admin import --nodes=<header>,<data>...}
   */
  public Neo4jAdminCsvImporter nodes(final File... files) {
    return nodes(List.of(), files);
  }

  /**
   * Adds a node group whose nodes all carry {@code labels} on top of the labels of their {@code :LABEL} columns, as
   * {@code neo4j-admin import --nodes=Label1:Label2=<header>,<data>...}.
   */
  public Neo4jAdminCsvImporter nodes(final List<String> labels, final File... files) {
    nodeGroups.add(new Group(true, labels == null ? List.of() : List.copyOf(labels), null, requireFiles(files)));
    return this;
  }

  /**
   * Adds a relationship group: the first line of the first file is the header, every other line of every file is a
   * relationship. The header must have a {@code :TYPE} column.
   */
  public Neo4jAdminCsvImporter relationships(final File... files) {
    return relationships(null, files);
  }

  /**
   * Adds a relationship group whose relationships have the type {@code type} when the row does not set one in a
   * {@code :TYPE} column, as {@code neo4j-admin import --relationships=TYPE=<header>,<data>...}.
   */
  public Neo4jAdminCsvImporter relationships(final String type, final File... files) {
    relationshipGroups.add(new Group(false, List.of(), type == null || type.isEmpty() ? null : type, requireFiles(files)));
    return this;
  }

  /** Field delimiter, {@code ,} by default. */
  public Neo4jAdminCsvImporter delimiter(final char delimiter) {
    this.delimiter = delimiter;
    return this;
  }

  /** Delimiter between the elements of an array value and between labels in a {@code :LABEL} cell, {@code ;} by default. */
  public Neo4jAdminCsvImporter arrayDelimiter(final char arrayDelimiter) {
    this.arrayDelimiter = arrayDelimiter;
    return this;
  }

  /** Quote character, {@code "} by default. A quote inside a quoted value is written doubled. */
  public Neo4jAdminCsvImporter quote(final char quote) {
    this.quote = quote;
    return this;
  }

  /** How ids are read, {@link IdType#STRING} by default. */
  public Neo4jAdminCsvImporter idType(final IdType idType) {
    this.idType = idType == null ? IdType.STRING : idType;
    return this;
  }

  /** Encoding of the files, UTF-8 by default. */
  public Neo4jAdminCsvImporter charset(final Charset charset) {
    this.charset = charset == null ? StandardCharsets.UTF_8 : charset;
    return this;
  }

  /** A node id seen again in the same id group keeps the first node and skips the row, instead of failing the import. */
  public Neo4jAdminCsvImporter skipDuplicateNodes(final boolean skipDuplicateNodes) {
    this.skipDuplicateNodes = skipDuplicateNodes;
    return this;
  }

  /**
   * A relationship with an endpoint that is empty or was not imported, or with no type, is skipped and counted (the
   * default) instead of failing the import.
   */
  public Neo4jAdminCsvImporter skipBadRelationships(final boolean skipBadRelationships) {
    this.skipBadRelationships = skipBadRelationships;
    return this;
  }

  /**
   * The most bad relationships {@link #skipBadRelationships} skips: one more fails the import, as
   * {@code neo4j-admin --bad-tolerance}. Negative, the default, means no limit.
   */
  public Neo4jAdminCsvImporter badTolerance(final long badTolerance) {
    this.badTolerance = badTolerance;
    return this;
  }

  /** An empty quoted string ({@code ""}) sets no property, instead of setting an empty string. */
  public Neo4jAdminCsvImporter ignoreEmptyStrings(final boolean ignoreEmptyStrings) {
    this.ignoreEmptyStrings = ignoreEmptyStrings;
    return this;
  }

  /**
   * A row with more columns than its header ignores the extra ones, instead of failing the import. A row wider than 65,536
   * columns fails the import anyway.
   */
  public Neo4jAdminCsvImporter ignoreExtraColumns(final boolean ignoreExtraColumns) {
    this.ignoreExtraColumns = ignoreExtraColumns;
    return this;
  }

  /**
   * Skips the first line of every file of a group but the first when it repeats the header, for groups whose data files
   * all start with it, as {@code neo4j-admin --auto-skip-subsequent-headers}.
   */
  public Neo4jAdminCsvImporter autoSkipSubsequentHeaders(final boolean autoSkipSubsequentHeaders) {
    this.autoSkipSubsequentHeaders = autoSkipSubsequentHeaders;
    return this;
  }

  /** Strips leading and trailing whitespace from string values. Off by default: values are kept as written. */
  public Neo4jAdminCsvImporter trimStrings(final boolean trimStrings) {
    this.trimStrings = trimStrings;
    return this;
  }

  /**
   * Stores {@code byte}, {@code short} and {@code int} values as longs and {@code float} values as doubles, as
   * {@code neo4j-admin --normalize-types} does by default.
   */
  public Neo4jAdminCsvImporter normalizeTypes(final boolean normalizeTypes) {
    this.normalizeTypes = normalizeTypes;
    return this;
  }

  /** Writes the imported records through the WAL. Off by default, as every bulk load of {@link GraphBatch}. */
  public Neo4jAdminCsvImporter wal(final boolean useWAL) {
    this.useWAL = useWAL;
    return this;
  }

  /** Vertices created per transaction in the node pass, 50,000 by default. */
  public Neo4jAdminCsvImporter commitEvery(final int commitEvery) {
    if (commitEvery < 1)
      throw new IllegalArgumentException("commitEvery must be greater than 0");
    this.commitEvery = commitEvery;
    return this;
  }

  /**
   * Runs the import. Can be called once per instance.
   *
   * @throws ImportException on input the import cannot read: a malformed header, a value that does not parse as the type
   *                         its column declares, a duplicate node with {@link #skipDuplicateNodes} off, a bad relationship
   *                         with {@link #skipBadRelationships} off
   * @throws ImportCancelledException when {@link #cancel} stopped the import
   */
  public Stats run() throws IOException {
    if (started)
      throw new IllegalStateException("The import already ran: create a new importer to import again");
    started = true;

    if (database == null)
      throw new IllegalStateException("No database to import into");
    if (database.isTransactionActive())
      throw new IllegalStateException("The import commits its own transactions and cannot run inside a transaction of the caller");

    final long beginTime = System.currentTimeMillis();

    // Checked up front, so a missing file or a malformed header fails the import before anything is written
    final List<Header> nodeHeaders = validate(nodeGroups);
    final List<Header> relationshipHeaders = validate(relationshipGroups);

    try (final IndexMaintenanceSuspension maintenance = IndexMaintenanceSuspension.suspend(database, "Neo4jAdminCsvImporter")) {
      importNodes(nodeHeaders);
      importRelationships(relationshipHeaders);
      // A CANCEL THAT ARRIVED WHILE THE LAST RELATIONSHIPS WERE BEING LINKED
      checkNotCancelled();
    } finally {
      // THE ID MAP CAN TAKE GIGABYTES ON A LARGE IMPORT: NOTHING NEEDS IT ONCE THE EDGES ARE IN
      idSpaces.clear();
      ridByOrdinal = null;
      outEdgeSeen = null;
      inEdgeSeen = null;
    }

    final Stats stats = new Stats(nodes, relationships, duplicateNodes, badNodes, badRelationships,
        System.currentTimeMillis() - beginTime);
    LogManager.instance().log(this, Level.INFO,
        "neo4j-admin CSV import completed in %,d ms: %,d nodes, %,d relationships, %,d duplicate nodes skipped, %,d bad nodes skipped, %,d bad relationships skipped",
        stats.elapsedMillis(), stats.nodes(), stats.relationships(), stats.duplicateNodesSkipped(), stats.badNodesSkipped(),
        stats.badRelationshipsSkipped());
    return stats;
  }

  /**
   * Stops a running import: {@link #run} ends with an {@link ImportCancelledException}. Can be called from any thread, and
   * returns without waiting for the import to stop. Called before {@link #run}, that run imports nothing; called after it
   * ended, it has no effect. Interrupting the thread of the import does not stop it.
   * <p>
   * The database is left consistent and holds a part of the graph, which nothing takes back: discard it when it was created
   * for this import. In the node pass the import stops at the next row. In the relationship pass it reads no other row and
   * drops the relationships still buffered, then links the ones already written to their nodes, so it takes a time
   * proportional to them. Stopping halfway through that would leave relationships reachable from one side only.
   */
  public void cancel() {
    cancelled = true;
  }

  private void checkNotCancelled() {
    if (cancelled)
      throw new ImportCancelledException("The import was cancelled after " + nodes + " nodes and " + relationships + " relationships");
  }

  /**
   * Opens every file of the groups and parses their headers, writing nothing.
   *
   * @throws java.io.FileNotFoundException when a file cannot be opened
   * @throws ImportException               when a header is malformed
   */
  private List<Header> validate(final List<Group> groups) throws IOException {
    if (nodeGroups.isEmpty() && relationshipGroups.isEmpty())
      throw new IllegalArgumentException("Nothing to import: add at least one node group");

    final List<Header> headers = new ArrayList<>(groups.size());
    for (final Group group : groups) {
      for (final File file : group.files)
        // THE OPEN RAISES THE FileNotFoundException NAMING THE PATH
        new FileInputStream(file).close();
      headers.add(readHeader(group));
    }
    return headers;
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Node pass
  // ═══════════════════════════════════════════════════════════════════

  private void importNodes(final List<Header> headers) throws IOException {
    if (headers.isEmpty())
      return;

    final Schema schema = database.getSchema();

    try (final GraphBatch batch = database.batch()
        .withBidirectional(false)
        .withWAL(useWAL)
        .withPreAllocateEdgeChunks(false)
        .withCommitEvery(0)
        .build()) {

      // Through the one transaction protocol of the importers (ImporterTransactions): run() refused a caller transaction, so
      // every transaction here is this loop's own, and a refused commit cannot strand it on the thread (issue #11046)
      final boolean[] txOpen = { false };
      final TransactionContext[] ownTx = { null };
      final long[] inTransaction = { 0 };
      beginTransaction(txOpen, ownTx);
      try {
        for (final Header header : headers) {
          final IdSpace idSpace = header.idColumn >= 0 ? idSpaces.computeIfAbsent(header.idGroups[header.idColumn], k -> new IdSpace()) : null;
          final Map<String, String> typeByLabelKey = new HashMap<>();
          final Object[] properties = new Object[header.propertyCount() * 2 + 2];

          readRows(header, (row, file, line) -> {
            // THE ID: DUPLICATES AND EMPTY IDS ARE DECIDED BEFORE ANYTHING IS CREATED
            String id = null;
            long ordinal = -1;
            if (idSpace != null) {
              id = header.idColumn < row.length ? row[header.idColumn] : null;
              if (id == null || id.isEmpty()) {
                ++badNodes;
                logProblem("Node at %s:%d has an empty id: skipped", file, line);
                return;
              }

              ordinal = ordinals;
              final long existing;
              try {
                existing = idSpace.putIfAbsent(id, ordinal);
              } catch (final ImportException e) {
                throw new ImportException(e.getMessage() + " (node at " + file + ":" + line + ")", e);
              }
              if (existing != CompactStringLongMap.MISSING) {
                if (!skipDuplicateNodes)
                  throw new ImportException(
                      "Duplicate node id '" + id + "' at " + file + ":" + line + describeGroup(header.idGroups[header.idColumn])
                          + ". Use skipDuplicateNodes to keep the first node and skip the others");
                ++duplicateNodes;
                logProblem("Duplicate node id '%s' at %s:%d: skipped", id, file, line);
                return;
              }
              ++ordinals;
            }

            final String typeName = resolveVertexType(schema, header, row, typeByLabelKey, file, line);

            int count = 0;
            if (id != null && header.names[header.idColumn] != null) {
              properties[count++] = header.names[header.idColumn];
              properties[count++] = idType == IdType.INTEGER ? parseIntegerId(id, file, line) : id;
            }
            count = convertProperties(header, row, properties, count, file, line);

            final MutableVertex vertex = batch.createVertex(typeName, count == 0 ? NO_PROPERTIES : Arrays.copyOf(properties, count));
            if (ordinal >= 0)
              setRid(ordinal, vertex.getIdentity());

            if (++nodes % PROGRESS_EVERY == 0)
              LogManager.instance().log(this, Level.INFO, "neo4j-admin CSV import: %,d nodes imported", nodes);

            if (++inTransaction[0] % commitEvery == 0 || ImporterTransactions.isBatchLarge(ownTx[0])) {
              ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
              beginTransaction(txOpen, ownTx);
            }
          });
        }

        ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
      } finally {
        ImporterTransactions.rollbackOwnTransaction(database, txOpen, ownTx);
      }
    }
  }

  private void beginTransaction(final boolean[] txOpen, final TransactionContext[] ownTx) {
    ImporterTransactions.beginOwnTransaction(database, txOpen, ownTx);
    ((DatabaseInternal) database).getTransaction().setUseWALForThisTransaction(useWAL);
  }

  private String resolveVertexType(final Schema schema, final Header header, final String[] row, final Map<String, String> typeByLabelKey,
      final String file, final long line) {
    // THE LABEL CELLS OF A FILE TAKE A HANDFUL OF DISTINCT VALUES: THE TYPE IS RESOLVED ONCE PER VALUE
    final int[] labelColumns = header.labelColumns;
    final String key;
    if (labelColumns.length == 0)
      key = "";
    else if (labelColumns.length == 1)
      key = labelColumns[0] < row.length && row[labelColumns[0]] != null ? row[labelColumns[0]] : "";
    else {
      final StringBuilder buffer = new StringBuilder();
      for (final int column : labelColumns) {
        if (column < row.length && row[column] != null)
          buffer.append(row[column]);
        buffer.append('\u0000');
      }
      key = buffer.toString();
    }

    final String cached = typeByLabelKey.get(key);
    if (cached != null)
      return cached;

    final List<String> labels = new ArrayList<>(header.group.labels);
    for (final int column : labelColumns)
      if (column < row.length && row[column] != null)
        for (final String label : split(row[column], arrayDelimiter)) {
          final String trimmed = label.strip();
          if (!trimmed.isEmpty())
            labels.add(trimmed);
        }

    final String typeName;
    try {
      for (final String label : labels) {
        Labels.requireUsableLabelName(label, "a label of the neo4j-admin CSV import");
        Neo4jImporter.validateLabel(label);
      }

      if (labels.isEmpty()) {
        schema.getOrCreateVertexType(Labels.NO_LABEL_TYPE);
        typeName = Labels.NO_LABEL_TYPE;
      } else
        typeName = Labels.ensureCompositeType(schema, labels);
    } catch (final ImportException | CommandSemanticException | SchemaException e) {
      throw new ImportException("Invalid labels " + labels + " at " + file + ":" + line + ": " + e.getMessage(), e);
    }

    if (!(schema.getType(typeName) instanceof VertexType))
      throw new ImportException("Label '" + typeName + "' at " + file + ":" + line + " is already the name of a non-vertex type");

    typeByLabelKey.put(key, typeName);
    return typeName;
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Relationship pass
  // ═══════════════════════════════════════════════════════════════════

  private void importRelationships(final List<Header> headers) throws IOException {
    if (headers.isEmpty())
      return;

    final Schema schema = database.getSchema();

    // As GraphImporter's edge batches: every vertex of this import was created without edges, so the first edge of a
    // vertex in a direction is handed to the batch with a hint that spares it a read of the vertex (issue #9575)
    try (final GraphBatch batch = database.batch()
        .withBatchSize(500_000)
        .withBidirectional(true)
        .withWAL(useWAL)
        .withParallelFlush(false)
        .withCommitEvery(50_000)
        .withMaxVertices(ordinals)
        .build()) {

      try {
        for (final Header header : headers) {
          final IdSpace startSpace = idSpaces.get(header.idGroups[header.startColumn]);
          final IdSpace endSpace = idSpaces.get(header.idGroups[header.endColumn]);
          final Object[] properties = new Object[header.propertyCount() * 2];

          readRows(header, (row, file, line) -> {
            final String startId = header.startColumn < row.length ? row[header.startColumn] : null;
            final String endId = header.endColumn < row.length ? row[header.endColumn] : null;

            final long from = lookup(startSpace, startId);
            if (from < 0) {
              badRelationship(file, line, "start node '" + startId + "' not found");
              return;
            }
            final long to = lookup(endSpace, endId);
            if (to < 0) {
              badRelationship(file, line, "end node '" + endId + "' not found");
              return;
            }

            String type = header.typeColumn >= 0 && header.typeColumn < row.length ? row[header.typeColumn] : null;
            if (type == null || type.isEmpty())
              type = header.group.type;
            if (type == null) {
              badRelationship(file, line, "no relationship type");
              return;
            }
            ensureEdgeType(schema, type, file, line);

            final int count = convertProperties(header, row, properties, 0, file, line);

            int hints = 0;
            if (markFirstEdge(outEdgeSeen, from))
              hints |= GraphBatch.SOURCE_HAS_NO_OUT_EDGES;
            if (markFirstEdge(inEdgeSeen, to))
              hints |= GraphBatch.DESTINATION_HAS_NO_IN_EDGES;

            batch.newEdgeWithHints(getRid(from), type, getRid(to), hints, count == 0 ? NO_PROPERTIES : Arrays.copyOf(properties, count));

            if (++relationships % PROGRESS_EVERY == 0)
              LogManager.instance().log(this, Level.INFO, "neo4j-admin CSV import: %,d relationships imported", relationships);
          });
        }
      } catch (final ImportCancelledException e) {
        // DROPS THE BUFFERED EDGES, WHICH close() WOULD WRITE, AND LINKS THE ONES ALREADY WRITTEN ON BOTH SIDES
        batch.abandon();
        throw e;
      }
    }
  }

  private void ensureEdgeType(final Schema schema, final String type, final String file, final long line) {
    if (edgeTypes.contains(type))
      return;
    try {
      Labels.requireUsableRelationshipTypeName(type);
      Neo4jImporter.validateLabel(type);
      if (schema.existsType(type) && !(schema.getType(type) instanceof EdgeType))
        throw new ImportException("it is already the name of a non-edge type");
      schema.getOrCreateEdgeType(type);
    } catch (final ImportException | CommandSemanticException | SchemaException e) {
      throw new ImportException("Invalid relationship type '" + type + "' at " + file + ":" + line + ": " + e.getMessage(), e);
    }
    edgeTypes.add(type);
  }

  private void badRelationship(final String file, final long line, final String reason) {
    if (!skipBadRelationships)
      throw new ImportException("Bad relationship at " + file + ":" + line + ": " + reason
          + ". Use skipBadRelationships to skip such relationships instead");
    if (badTolerance >= 0 && badRelationships >= badTolerance)
      throw new ImportException("Bad relationship at " + file + ":" + line + ": " + reason + ". More than " + badTolerance
          + " bad relationships, the tolerance set with badTolerance");
    ++badRelationships;
    logProblem("Bad relationship at %s:%d: %s. Skipped", file, line, reason);
  }

  /** The ordinal of the node {@code id} names, or -1 when the id is empty or was not imported. */
  private long lookup(final IdSpace space, final String id) {
    if (space == null || id == null || id.isEmpty())
      return -1;
    final long ordinal = space.get(id);
    return ordinal == CompactStringLongMap.MISSING ? -1 : ordinal;
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Values
  // ═══════════════════════════════════════════════════════════════════

  private int convertProperties(final Header header, final String[] row, final Object[] properties, int count, final String file,
      final long line) {
    final int[] columns = header.propertyColumns;
    for (final int column : columns) {
      if (column >= row.length)
        break;
      final String cell = row[column];
      if (cell == null)
        // AN EMPTY UNQUOTED CELL: NO VALUE
        continue;

      final Object value;
      try {
        value = header.arrays[column] ? convertArray(header.types[column], cell) : convert(header.types[column], cell);
      } catch (final NumberFormatException e) {
        throw new ImportException(
            "Value '" + cell + "' of column '" + header.names[column] + "' at " + file + ":" + line + " is not a valid " + header.types[column]
                .name().toLowerCase(Locale.ENGLISH) + (header.arrays[column] ? "[]" : ""), e);
      }

      if (value != null) {
        properties[count++] = header.names[column];
        properties[count++] = value;
      }
    }
    return count;
  }

  private Object convert(final PropertyType type, final String cell) {
    return convert(type, cell, normalizeTypes);
  }

  private Object convert(final PropertyType type, final String cell, final boolean normalize) {
    if (type == PropertyType.STRING) {
      final String value = trimStrings ? cell.strip() : cell;
      return value.isEmpty() && ignoreEmptyStrings ? null : value;
    }

    final String value = cell.strip();
    if (value.isEmpty())
      // AN EMPTY VALUE OF A NON-STRING COLUMN IS NO VALUE, QUOTED OR NOT
      return null;

    return switch (type) {
      case INT -> normalize ? (Object) Long.parseLong(value) : (Object) Integer.parseInt(value);
      case LONG -> Long.parseLong(value);
      case SHORT -> normalize ? (Object) Long.parseLong(value) : (Object) Short.parseShort(value);
      case BYTE -> normalize ? (Object) Long.parseLong(value) : (Object) Byte.parseByte(value);
      case FLOAT -> normalize ? (Object) Double.parseDouble(value) : (Object) Float.parseFloat(value);
      case DOUBLE -> Double.parseDouble(value);
      // AS neo4j-admin: ONLY THE EXACT "true" IS TRUE, "TRUE" INCLUDED IS FALSE
      case BOOLEAN -> "true".equals(value);
      case CHAR -> {
        if (value.length() != 1)
          throw new NumberFormatException("not a single character");
        yield value;
      }
      default -> throw new IllegalStateException("Unexpected type " + type);
    };
  }

  private Object convertArray(final PropertyType type, final String cell) {
    if (cell.isEmpty())
      return null;
    final List<String> parts = split(cell, arrayDelimiter);
    final List<Object> values = new ArrayList<>(parts.size());
    for (final String part : parts) {
      final Object value;
      if (type == PropertyType.STRING)
        value = trimStrings ? part.strip() : part;
      else
        // ARRAYS KEEP THEIR DECLARED ELEMENT TYPE: neo4j-admin --normalize-types APPLIES TO SCALARS ONLY
        value = convert(type, part, false);
      if (value != null)
        values.add(value);
    }
    return values;
  }

  private Object parseIntegerId(final String id, final String file, final long line) {
    try {
      return Long.parseLong(id.strip());
    } catch (final NumberFormatException e) {
      throw new ImportException("Node id '" + id + "' at " + file + ":" + line + " is not an integer, as the INTEGER id type requires", e);
    }
  }

  private static List<String> split(final String value, final char separator) {
    final List<String> parts = new ArrayList<>(4);
    int begin = 0;
    for (int i = 0; i < value.length(); i++)
      if (value.charAt(i) == separator) {
        parts.add(value.substring(begin, i));
        begin = i + 1;
      }
    parts.add(value.substring(begin));
    return parts;
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Ordinal table: the RID of every node with an id, and whether it got its first edge in each direction
  // ═══════════════════════════════════════════════════════════════════

  private void setRid(final long ordinal, final RID rid) {
    final int bucketId = rid.getBucketId();
    final long position = rid.getPosition();
    if (bucketId > 0xFFFF || position > POSITION_MASK)
      throw new ImportException("Record " + rid + " is past the range of the import id map");

    final int chunk = (int) (ordinal >>> CHUNK_SHIFT);
    if (chunk >= ridByOrdinal.length) {
      final int newLength = Math.max(ridByOrdinal.length * 2, chunk + 1);
      ridByOrdinal = Arrays.copyOf(ridByOrdinal, newLength);
      outEdgeSeen = Arrays.copyOf(outEdgeSeen, newLength);
      inEdgeSeen = Arrays.copyOf(inEdgeSeen, newLength);
    }
    if (ridByOrdinal[chunk] == null) {
      ridByOrdinal[chunk] = new long[CHUNK_SIZE];
      outEdgeSeen[chunk] = new long[CHUNK_SIZE >>> 6];
      inEdgeSeen[chunk] = new long[CHUNK_SIZE >>> 6];
    }
    ridByOrdinal[chunk][(int) (ordinal & CHUNK_MASK)] = ((long) bucketId << POSITION_BITS) | position;
  }

  private RID getRid(final long ordinal) {
    final long packed = ridByOrdinal[(int) (ordinal >>> CHUNK_SHIFT)][(int) (ordinal & CHUNK_MASK)];
    return new RID((int) (packed >>> POSITION_BITS), packed & POSITION_MASK);
  }

  /** Marks the ordinal in {@code bits} and answers whether it was not marked yet. */
  private static boolean markFirstEdge(final long[][] bits, final long ordinal) {
    final long[] chunk = bits[(int) (ordinal >>> CHUNK_SHIFT)];
    final int index = (int) (ordinal & CHUNK_MASK);
    final long mask = 1L << (index & 63);
    final long word = chunk[index >>> 6];
    if ((word & mask) != 0)
      return false;
    chunk[index >>> 6] = word | mask;
    return true;
  }

  /**
   * The ids of one id group. A primitive map while every id is the canonical decimal spelling of a long (with the STRING id
   * type), a {@link CompactStringLongMap} from the first one that is not, as {@link Neo4jImporter} does (issue #12046).
   */
  private final class IdSpace {
    private Neo4jImporter.LongLongMap numeric         = new Neo4jImporter.LongLongMap(1024);
    private CompactStringLongMap      strings;
    // Long.MIN_VALUE IS THE EMPTY MARKER OF THE PRIMITIVE MAP: WITH THE INTEGER ID TYPE ITS NODE IS KEPT HERE
    private long                      minValueOrdinal = CompactStringLongMap.MISSING;

    long putIfAbsent(final String id, final long ordinal) {
      if (idType == IdType.INTEGER) {
        final long key;
        try {
          key = parseInteger(id);
        } catch (final NumberFormatException e) {
          throw new ImportException("Id '" + id + "' is not an integer in the range of a long, as the INTEGER id type requires", e);
        }
        if (key == Long.MIN_VALUE) {
          final long existing = minValueOrdinal;
          if (existing == CompactStringLongMap.MISSING)
            minValueOrdinal = ordinal;
          return existing;
        }
        final long existing = numeric.putIfAbsent(key, ordinal);
        return existing == Neo4jImporter.LongLongMap.EMPTY ? CompactStringLongMap.MISSING : existing;
      }

      if (numeric != null) {
        final long key = CanonicalNumber.parseLong(id);
        if (key != CanonicalNumber.NOT_CANONICAL_LONG) {
          final long existing = numeric.putIfAbsent(key, ordinal);
          return existing == Neo4jImporter.LongLongMap.EMPTY ? CompactStringLongMap.MISSING : existing;
        }
        migrateToStrings();
      }
      return strings.putIfAbsent(id, ordinal);
    }

    long get(final String id) {
      if (idType == IdType.INTEGER) {
        final long key;
        try {
          key = parseInteger(id);
        } catch (final NumberFormatException e) {
          return CompactStringLongMap.MISSING;
        }
        if (key == Long.MIN_VALUE)
          return minValueOrdinal;
        final long ordinal = numeric.get(key);
        return ordinal == Neo4jImporter.LongLongMap.EMPTY ? CompactStringLongMap.MISSING : ordinal;
      }

      if (numeric != null) {
        // WHILE IN NUMERIC MODE EVERY STORED ID IS CANONICAL: ANY OTHER SPELLING NAMES A NODE THAT IS NOT THERE
        final long key = CanonicalNumber.parseLong(id);
        if (key == CanonicalNumber.NOT_CANONICAL_LONG)
          return CompactStringLongMap.MISSING;
        final long ordinal = numeric.get(key);
        return ordinal == Neo4jImporter.LongLongMap.EMPTY ? CompactStringLongMap.MISSING : ordinal;
      }
      return strings.get(id);
    }

    /** THE INTEGER ID TYPE READS THE VALUE AS A NUMBER: "01" AND "1" ARE THE SAME NODE, AS IN neo4j-admin. */
    private static long parseInteger(final String id) {
      return Long.parseLong(id.strip());
    }

    private void migrateToStrings() {
      strings = new CompactStringLongMap(numeric.size() * 2);
      numeric.forEach((key, value) -> strings.putIfAbsent(Long.toString(key), value));
      numeric = null;
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  CSV reading
  // ═══════════════════════════════════════════════════════════════════

  @FunctionalInterface
  private interface RowConsumer {
    void accept(String[] row, String file, long line);
  }

  private Header readHeader(final Group group) throws IOException {
    final File first = group.files.get(0);
    final CsvParser parser = new CsvParser(parserSettings(MAX_HEADER_COLUMNS));
    try (final Reader reader = openReader(first)) {
      parser.beginParsing(reader);
      final String[] entries = parser.parseNext();
      if (entries == null)
        throw new ImportException("Header file '" + first + "' is empty");
      return Header.parse(group, entries, first.getName());
    } catch (final TextParsingException e) {
      throw parseFailure(e, first.getName(), MAX_HEADER_COLUMNS);
    } finally {
      parser.stopParsing();
    }
  }

  /**
   * The parser's failure as the import reports it. A failure of the input itself (a zip holding several files), raised while
   * the parser reads ahead, is reported as it is.
   */
  private static ImportException parseFailure(final TextParsingException e, final String fileName, final int maxColumns) {
    if (e.getCause() instanceof ImportException cause)
      return cause;
    return new ImportException(
        "Cannot parse " + fileName + ":" + e.getLineIndex() + " (a row can have at most " + maxColumns + " columns): "
            + Importer.parsingFailureReason(e), e);
  }

  /** Every row of the group, skipping the header line that starts its first file. */
  private void readRows(final Header header, final RowConsumer consumer) throws IOException {
    final CsvParserSettings settings = parserSettings(
        ignoreExtraColumns ? Math.max(MAX_ROW_COLUMNS, header.columns() + 64) : Math.max(512, header.columns() + 64));
    boolean first = true;
    for (final File file : header.group.files) {
      final String fileName = file.getName();
      final CsvParser parser = new CsvParser(settings);
      try (final Reader reader = openReader(file)) {
        parser.beginParsing(reader);
        final boolean firstFile = first;
        if (first) {
          parser.parseNext();
          first = false;
        }

        String[] row;
        boolean firstRow = true;
        while (true) {
          checkNotCancelled();
          row = parser.parseNext();
          if (row == null)
            break;

          if (firstRow) {
            firstRow = false;
            if (!firstFile && autoSkipSubsequentHeaders && Arrays.equals(row, header.entries))
              continue;
          }

          final long line = parser.getContext().currentLine();
          if (row.length > header.columns() && !ignoreExtraColumns && hasValuesPast(row, header.columns()))
            throw new ImportException(
                "Row at " + fileName + ":" + line + " has " + row.length + " columns, but its header has " + header.columns()
                    + ". Use ignoreExtraColumns to ignore the extra ones");

          consumer.accept(row, fileName, line);
        }
      } catch (final TextParsingException e) {
        throw parseFailure(e, fileName, settings.getMaxColumns());
      } finally {
        parser.stopParsing();
      }
    }
  }

  private static boolean hasValuesPast(final String[] row, final int columns) {
    for (int i = columns; i < row.length; i++)
      if (row[i] != null)
        return true;
    return false;
  }

  private CsvParserSettings parserSettings(final int maxColumns) {
    final CsvParserSettings settings = new CsvParserSettings();
    settings.getFormat().setDelimiter(delimiter);
    settings.getFormat().setQuote(quote);
    settings.getFormat().setQuoteEscape(quote);
    // UNDEFINED IT IS '\0', AND THE PARSER THEN DROPS THE NUL CHARACTERS OF A QUOTED VALUE THAT ALSO HOLDS AN ESCAPED QUOTE OR
    // CROSSES THE END OF ITS BUFFER (ISSUE #15964). A QUOTE ESCAPED BY ITSELF READS THE SAME WITH IT SET
    settings.getFormat().setCharToEscapeQuoteEscaping(quote);
    // NO COMMENT LINES IN THIS FORMAT: A VALUE STARTING WITH '#' IS A VALUE. THE SWITCH TOO, OR A ROW STARTING WITH A NUL IS ONE
    settings.setCommentProcessingEnabled(false);
    settings.getFormat().setComment('\0');
    settings.setDelimiterDetectionEnabled(false);
    settings.setQuoteDetectionEnabled(false);
    settings.setLineSeparatorDetectionEnabled(true);
    settings.setNormalizeLineEndingsWithinQuotes(false);
    // VALUES ARE KEPT AS WRITTEN: trimStrings DECIDES ABOUT WHITESPACE
    settings.setIgnoreLeadingWhitespaces(false);
    settings.setIgnoreTrailingWhitespaces(false);
    settings.setIgnoreLeadingWhitespacesInQuotes(false);
    settings.setIgnoreTrailingWhitespacesInQuotes(false);
    // AN EMPTY UNQUOTED CELL IS NO VALUE (null), AN EMPTY QUOTED ONE IS THE EMPTY STRING
    settings.setNullValue(null);
    settings.setEmptyValue("");
    settings.setMaxCharsPerColumn(-1);
    settings.setMaxColumns(maxColumns);
    settings.setReadInputOnSeparateThread(false);
    return settings;
  }

  /** Opens {@code file} decoding gzip or zip by its first bytes, whatever its extension ({@code .csv.gzip} included). */
  private Reader openReader(final File file) throws IOException {
    // A MISSING FILE IS THE FileNotFoundException THE OPEN RAISES, NAMING THE PATH
    final InputStream raw = new BufferedInputStream(new FileInputStream(file), 1 << 16);
    // THE OUTERMOST LAYER OPENED SO FAR: CLOSING IT CLOSES THE ONES BELOW
    InputStream opened = raw;
    try {
      raw.mark(4);
      final int b0 = raw.read();
      final int b1 = raw.read();
      final int b2 = raw.read();
      final int b3 = raw.read();
      raw.reset();

      final InputStream in;
      if (b0 == 0x1F && b1 == 0x8B)
        in = new GZIPInputStream(raw, 1 << 16);
      else if (b0 == 'P' && b1 == 'K' && b2 == 3 && b3 == 4) {
        final ZipInputStream zip = new ZipInputStream(raw);
        opened = zip;
        if (nextFileEntry(zip) == null)
          throw new ImportException("Zip file '" + file + "' holds no file");
        in = new SingleZipEntryInputStream(zip, file);
      } else
        in = raw;
      return new InputStreamReader(in, charset);
    } catch (final IOException | RuntimeException e) {
      try {
        opened.close();
      } catch (final IOException closeFailure) {
        e.addSuppressed(closeFailure);
      }
      throw e;
    }
  }

  private static ZipEntry nextFileEntry(final ZipInputStream zip) throws IOException {
    ZipEntry entry;
    while ((entry = zip.getNextEntry()) != null && entry.isDirectory()) {
      // DIRECTORIES HOLD NO DATA
    }
    return entry;
  }

  /**
   * The one file of a zip, as neo4j-admin reads a zipped input: a second file found at the end of the first fails the read,
   * instead of being left out of the import.
   */
  private static final class SingleZipEntryInputStream extends FilterInputStream {
    private final ZipInputStream zip;
    private final File           file;
    private       boolean        checked;

    private SingleZipEntryInputStream(final ZipInputStream zip, final File file) {
      super(zip);
      this.zip = zip;
      this.file = file;
    }

    @Override
    public int read() throws IOException {
      final int b = super.read();
      if (b < 0)
        checkNoMoreFiles();
      return b;
    }

    @Override
    public int read(final byte[] buffer, final int offset, final int length) throws IOException {
      final int read = super.read(buffer, offset, length);
      if (read < 0)
        checkNoMoreFiles();
      return read;
    }

    private void checkNoMoreFiles() throws IOException {
      if (checked)
        return;
      checked = true;
      final ZipEntry next = nextFileEntry(zip);
      if (next != null)
        throw new ImportException("Zip file '" + file + "' holds more than one file ('" + next.getName()
            + "'): a zipped input holds one file, as neo4j-admin requires");
    }
  }

  private void logProblem(final String message, final Object... args) {
    if (++loggedProblems <= MAX_LOGGED_PROBLEMS)
      LogManager.instance().log(this, Level.WARNING, message, args);
    else if (loggedProblems == MAX_LOGGED_PROBLEMS + 1)
      LogManager.instance().log(this, Level.WARNING, "More problems found: they are counted in the import summary and no longer logged");
  }

  private static String describeGroup(final String idGroup) {
    return idGroup.isEmpty() ? "" : " in id group '" + idGroup + "'";
  }

  private static List<File> requireFiles(final File... files) {
    if (files == null || files.length == 0)
      throw new IllegalArgumentException("A group needs at least one file: the header, or a data file starting with the header");
    for (final File file : files)
      if (file == null)
        throw new IllegalArgumentException("A file of the group is null");
    return List.of(files);
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Header
  // ═══════════════════════════════════════════════════════════════════

  private record Group(boolean nodes, List<String> labels, String type, List<File> files) {
  }

  enum ColumnKind {ID, LABEL, START_ID, END_ID, TYPE, IGNORE, PROPERTY}

  enum PropertyType {STRING, INT, LONG, SHORT, BYTE, FLOAT, DOUBLE, BOOLEAN, CHAR}

  /** The parsed header of a group: per column its kind, name, id group and property type. */
  static final class Header {
    final Group          group;
    final String[]       entries;
    final ColumnKind[]   kinds;
    final String[]       names;
    final String[]       idGroups;
    final PropertyType[] types;
    final boolean[]      arrays;
    final int[]          labelColumns;
    final int[]          propertyColumns;
    final int            idColumn;
    final int            startColumn;
    final int            endColumn;
    final int            typeColumn;

    private Header(final Group group, final String[] entries, final ColumnKind[] kinds, final String[] names, final String[] idGroups, final PropertyType[] types,
        final boolean[] arrays) {
      this.group = group;
      this.entries = entries;
      this.kinds = kinds;
      this.names = names;
      this.idGroups = idGroups;
      this.types = types;
      this.arrays = arrays;

      int id = -1;
      int start = -1;
      int end = -1;
      int type = -1;
      final List<Integer> labels = new ArrayList<>();
      final List<Integer> properties = new ArrayList<>();
      for (int i = 0; i < kinds.length; i++)
        switch (kinds[i]) {
        case ID -> id = i;
        case START_ID -> start = i;
        case END_ID -> end = i;
        case TYPE -> type = i;
        case LABEL -> labels.add(i);
        case PROPERTY -> properties.add(i);
        case IGNORE -> {
        }
        }
      this.idColumn = id;
      this.startColumn = start;
      this.endColumn = end;
      this.typeColumn = type;
      this.labelColumns = labels.stream().mapToInt(Integer::intValue).toArray();
      this.propertyColumns = properties.stream().mapToInt(Integer::intValue).toArray();
    }

    int columns() {
      return kinds.length;
    }

    int propertyCount() {
      return propertyColumns.length;
    }

    static Header parse(final Group group, final String[] entries, final String file) {
      final int n = entries.length;
      final ColumnKind[] kinds = new ColumnKind[n];
      final String[] names = new String[n];
      final String[] idGroups = new String[n];
      final PropertyType[] types = new PropertyType[n];
      final boolean[] arrays = new boolean[n];
      final Map<String, Integer> kindCount = new LinkedHashMap<>();
      final Set<String> propertyNames = new HashSet<>();

      for (int i = 0; i < n; i++) {
        final String entry = entries[i] == null ? "" : entries[i].strip();
        if (entry.isEmpty()) {
          kinds[i] = ColumnKind.IGNORE;
          continue;
        }

        final int colon = typeSeparator(entry);
        final String name = colon < 0 ? entry : entry.substring(0, colon);
        String typeSpec = colon < 0 ? "" : entry.substring(colon + 1).strip();

        // AN ID GROUP: ID(Group), START_ID(Group), END_ID(Group)
        String idGroup = DEFAULT_ID_GROUP;
        final int paren = typeSpec.indexOf('(');
        if (paren > -1) {
          if (!typeSpec.endsWith(")"))
            throw headerError(file, entry, "an id group must be written as TYPE(Group)");
          idGroup = typeSpec.substring(paren + 1, typeSpec.length() - 1).strip();
          typeSpec = typeSpec.substring(0, paren).strip();
        }

        final String upper = typeSpec.toUpperCase(Locale.ENGLISH);
        final ColumnKind kind = switch (upper) {
          case "ID" -> ColumnKind.ID;
          case "LABEL" -> ColumnKind.LABEL;
          case "START_ID" -> ColumnKind.START_ID;
          case "END_ID" -> ColumnKind.END_ID;
          case "TYPE" -> ColumnKind.TYPE;
          case "IGNORE" -> ColumnKind.IGNORE;
          default -> ColumnKind.PROPERTY;
        };
        if (paren > -1 && kind != ColumnKind.ID && kind != ColumnKind.START_ID && kind != ColumnKind.END_ID)
          throw headerError(file, entry, "only ID, START_ID and END_ID columns take an id group");

        kinds[i] = kind;
        idGroups[i] = idGroup;

        if (kind == ColumnKind.PROPERTY) {
          if (name.isEmpty())
            throw headerError(file, entry, "a property column needs a name");
          String scalar = upper;
          if (scalar.endsWith("[]")) {
            arrays[i] = true;
            scalar = scalar.substring(0, scalar.length() - 2);
          }
          types[i] = switch (scalar) {
            case "", "STRING" -> PropertyType.STRING;
            case "INT" -> PropertyType.INT;
            case "LONG" -> PropertyType.LONG;
            case "SHORT" -> PropertyType.SHORT;
            case "BYTE" -> PropertyType.BYTE;
            case "FLOAT" -> PropertyType.FLOAT;
            case "DOUBLE" -> PropertyType.DOUBLE;
            case "BOOLEAN" -> PropertyType.BOOLEAN;
            case "CHAR" -> PropertyType.CHAR;
            case "POINT", "DATE", "TIME", "LOCALTIME", "DATETIME", "LOCALDATETIME", "DURATION" ->
                throw headerError(file, entry, "the type '" + typeSpec + "' is not supported by this importer yet");
            default -> throw headerError(file, entry, "unknown type '" + typeSpec + "'");
          };
        }

        if (kind == ColumnKind.PROPERTY || (kind == ColumnKind.ID && !name.isEmpty())) {
          if (!propertyNames.add(name))
            throw headerError(file, entry, "the property '" + name + "' is declared twice");
          names[i] = name;
        } else if (!name.isEmpty())
          names[i] = name;

        if (kind != ColumnKind.PROPERTY && kind != ColumnKind.LABEL && kind != ColumnKind.IGNORE)
          kindCount.merge(upper, 1, Integer::sum);
      }

      for (final Map.Entry<String, Integer> entry : kindCount.entrySet())
        if (entry.getValue() > 1)
          throw new ImportException("Header of '" + file + "' has more than one " + entry.getKey() + " column");

      if (group.nodes()) {
        for (final String forbidden : new String[] { "START_ID", "END_ID", "TYPE" })
          if (kindCount.containsKey(forbidden))
            throw new ImportException("Header of node file '" + file + "' cannot have a " + forbidden + " column");
      } else {
        if (kindCount.containsKey("ID"))
          throw new ImportException("Header of relationship file '" + file + "' cannot have an ID column");
        for (int i = 0; i < n; i++)
          if (kinds[i] == ColumnKind.LABEL)
            throw new ImportException("Header of relationship file '" + file + "' cannot have a LABEL column");
        if (!kindCount.containsKey("START_ID") || !kindCount.containsKey("END_ID"))
          throw new ImportException("Header of relationship file '" + file + "' needs a START_ID and an END_ID column");
        if (!kindCount.containsKey("TYPE") && group.type() == null)
          throw new ImportException(
              "Header of relationship file '" + file + "' has no TYPE column and the group sets no relationship type");
      }

      return new Header(group, entries, kinds, names, idGroups, types, arrays);
    }

    /** The colon that starts the type: the last one outside parentheses, so {@code a:b:int} is the property {@code a:b}. */
    private static int typeSeparator(final String entry) {
      int depth = 0;
      int colon = -1;
      for (int i = 0; i < entry.length(); i++) {
        final char c = entry.charAt(i);
        if (c == '(')
          ++depth;
        else if (c == ')')
          --depth;
        else if (c == ':' && depth == 0)
          colon = i;
      }
      return colon;
    }

    private static ImportException headerError(final String file, final String entry, final String reason) {
      return new ImportException("Invalid header entry '" + entry + "' in '" + file + "': " + reason);
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Command line
  // ═══════════════════════════════════════════════════════════════════

  /**
   * Command line with the options of {@code neo4j-admin database import full}:
   * <pre>
   * --database=&lt;path&gt; [--overwrite-destination]
   * --nodes=[Label1:Label2=]&lt;header&gt;,&lt;data&gt;... (repeatable)
   * --relationships=[TYPE=]&lt;header&gt;,&lt;data&gt;... (repeatable)
   * [--delimiter=,] [--array-delimiter=;] [--quote="] [--id-type=string|integer] [--input-encoding=UTF-8]
   * [--skip-duplicate-nodes[=true]] [--skip-bad-relationships[=true]] [--ignore-empty-strings[=true]]
   * [--ignore-extra-columns[=true]] [--trim-strings[=true]] [--normalize-types[=true]] [--bad-tolerance=&lt;n&gt;]
   * [--auto-skip-subsequent-headers[=true]]
   * [@&lt;file&gt;] (reads more arguments from the file, one per line, as neo4j-admin does)
   * </pre>
   * The options of {@code neo4j-admin} that only tune its own resources ({@code --high-io}, {@code --processors}, ...) are
   * accepted and ignored, so an existing command line imports as it is.
   */
  public static void main(final String[] args) throws IOException {
    final Stats stats = runCommandLine(args);
    System.out.printf("Imported %,d nodes and %,d relationships in %,d ms (%,d duplicate nodes, %,d bad nodes and %,d bad relationships skipped)%n",
        stats.nodes(), stats.relationships(), stats.elapsedMillis(), stats.duplicateNodesSkipped(), stats.badNodesSkipped(),
        stats.badRelationshipsSkipped());
  }

  static Stats runCommandLine(final String[] args) throws IOException {
    String databasePath = null;
    boolean overwrite = false;
    final List<String[]> options = new ArrayList<>();
    final List<String> arguments = expandArgumentFiles(args);
    for (int i = 0; i < arguments.size(); i++) {
      final String arg = arguments.get(i);
      if (!arg.startsWith("--"))
        throw new IllegalArgumentException("Invalid argument '" + arg + "': options are written --name=value or --name value");
      final int eq = arg.indexOf('=');
      final String name = eq < 0 ? arg.substring(2) : arg.substring(2, eq);
      String value = eq < 0 ? null : arg.substring(eq + 1);
      // --name value, AS neo4j-admin ALSO TAKES IT
      if (value == null && i + 1 < arguments.size() && !arguments.get(i + 1).startsWith("--"))
        value = arguments.get(++i);
      if ("database".equals(name))
        databasePath = value;
      else if ("overwrite-destination".equals(name) || "force".equals(name))
        overwrite = value == null || Boolean.parseBoolean(value);
      else if (IGNORED_OPTIONS.contains(name))
        LogManager.instance().log(Neo4jAdminCsvImporter.class, Level.INFO, "Option '--%s' only tunes neo4j-admin: ignored", name);
      else
        options.add(new String[] { name, value });
    }
    if (databasePath == null || databasePath.isEmpty())
      throw new IllegalArgumentException("Missing --database=<path>");

    LogManager.instance().log(Neo4jAdminCsvImporter.class, Level.INFO, "%s %s - neo4j-admin CSV importer", Constants.PRODUCT,
        Constants.getVersion());

    // EVERY OPTION, FILE AND HEADER IS CHECKED BEFORE THE DESTINATION IS TOUCHED: A TYPO MUST NOT COST THE DATABASE IT REPLACES
    final Neo4jAdminCsvImporter importer = new Neo4jAdminCsvImporter();
    for (final String[] option : options)
      importer.applyOption(option[0], option[1]);
    importer.validate(importer.nodeGroups);
    importer.validate(importer.relationshipGroups);

    final DatabaseFactory factory = new DatabaseFactory(databasePath);
    if (factory.exists()) {
      if (!overwrite)
        throw new IllegalArgumentException("Database '" + databasePath + "' already exists: use --overwrite-destination to replace it");
      factory.open().drop();
    }

    try (final Database database = factory.create()) {
      importer.database = database;
      return importer.run();
    }
  }

  /**
   * The arguments with every {@code @file} replaced by the lines of the file: each non-blank line is one argument, or two
   * when it is written {@code --name value}.
   */
  static List<String> expandArgumentFiles(final String[] args) throws IOException {
    final List<String> expanded = new ArrayList<>();
    for (final String arg : args) {
      if (!arg.startsWith("@")) {
        expanded.add(arg);
        continue;
      }
      for (final String rawLine : Files.readAllLines(new File(arg.substring(1)).toPath(), StandardCharsets.UTF_8)) {
        final String line = rawLine.strip();
        if (line.isEmpty() || line.startsWith("#"))
          continue;
        // "--name value", ALSO WHEN THE VALUE HOLDS A '=' ("--nodes Person=nodes.csv"): THE FIRST SPACE COMES BEFORE IT
        final int space = line.indexOf(' ');
        final int eq = line.indexOf('=');
        if (line.startsWith("--") && space > 0 && (eq < 0 || space < eq)) {
          expanded.add(line.substring(0, space));
          expanded.add(line.substring(space + 1).strip());
        } else
          expanded.add(line);
      }
    }
    return expanded;
  }

  private void applyOption(final String name, final String value) {
    switch (name) {
    case "nodes" -> {
      final int eq = value == null ? -1 : value.indexOf('=');
      final List<String> labels = eq < 0 ? List.of() : List.of(value.substring(0, eq).split(":"));
      nodes(labels, files(eq < 0 ? value : value.substring(eq + 1)));
    }
    case "relationships" -> {
      final int eq = value == null ? -1 : value.indexOf('=');
      relationships(eq < 0 ? null : value.substring(0, eq), files(eq < 0 ? value : value.substring(eq + 1)));
    }
    case "delimiter" -> delimiter(character(name, value));
    case "array-delimiter" -> arrayDelimiter(character(name, value));
    case "quote" -> quote(character(name, value));
    case "id-type" -> idType(IdType.valueOf(requireValue(name, value).toUpperCase(Locale.ENGLISH)));
    case "input-encoding" -> charset(Charset.forName(requireValue(name, value)));
    case "skip-duplicate-nodes" -> skipDuplicateNodes(flag(value));
    case "skip-bad-relationships" -> skipBadRelationships(flag(value));
    case "ignore-empty-strings" -> ignoreEmptyStrings(flag(value));
    case "ignore-extra-columns" -> ignoreExtraColumns(flag(value));
    case "trim-strings" -> trimStrings(flag(value));
    case "auto-skip-subsequent-headers" -> autoSkipSubsequentHeaders(flag(value));
    case "normalize-types" -> normalizeTypes(flag(value));
    case "bad-tolerance" -> badTolerance(Long.parseLong(requireValue(name, value)));
    case "multiline-fields" -> {
      // QUOTED VALUES CAN ALWAYS SPAN LINES HERE
    }
    case "legacy-style-quoting" -> {
      if (flag(value))
        throw new IllegalArgumentException("Option '--legacy-style-quoting' is not supported: quotes inside a quoted value are written doubled");
    }
    default -> throw new IllegalArgumentException("Unknown option '--" + name + "'");
    }
  }

  private static File[] files(final String value) {
    if (value == null || value.isEmpty())
      throw new IllegalArgumentException("A group needs at least one file");
    final String[] paths = value.split(",");
    final File[] files = new File[paths.length];
    for (int i = 0; i < paths.length; i++)
      files[i] = new File(paths[i].strip());
    return files;
  }

  private static boolean flag(final String value) {
    return value == null || Boolean.parseBoolean(value);
  }

  private static String requireValue(final String name, final String value) {
    if (value == null || value.isEmpty())
      throw new IllegalArgumentException("Option '--" + name + "' needs a value");
    return value;
  }

  private static char character(final String name, final String value) {
    final String v = requireValue(name, value);
    if ("TAB".equalsIgnoreCase(v) || "\\t".equals(v))
      return '\t';
    if (v.length() != 1)
      throw new IllegalArgumentException("Option '--" + name + "' takes a single character, or TAB");
    return v.charAt(0);
  }
}
