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
package com.arcadedb.integration.importer.graph;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewPersistence;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexMaintenanceSuspension;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.integration.importer.CanonicalNumber;
import com.arcadedb.integration.importer.ImporterTransactions;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.StatementLengthLimit;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.FileUtils;

import java.io.File;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.logging.Level;

/**
 * High-performance, declarative graph importer using a CSR-first architecture:
 * <ol>
 *   <li><b>Pass 1</b> - Process each vertex source once: create vertices with full properties,
 *       and collect the edges a vertex source declares as compressed int arrays.</li>
 *   <li><b>Pass 2</b> - Create all edges, one batch per edge type with bidirectional=true for full
 *       IN+OUT traversal: first the collected ones, then each edge source, streamed straight from its
 *       file into its batch.</li>
 *   <li><b>Vector graphs</b> — Build the graph of every LSM vector index on a type the import wrote to,
 *       synchronously, so the index is queryable at index speed when {@link #run()} returns. Opt out with
 *       {@link Builder#withVectorGraphBuild(boolean)} to leave it to the index's own background rebuild.</li>
 * </ol>
 * <p>
 * <b>Memory.</b> What the import keeps grows with the vertex count, not with the edge count: per vertex,
 * its RID (8 bytes) and its identity in a hash map (11 to 17 bytes, 17 to 26 for a key wider than an
 * {@code int}), plus, while the edges are written, the head of its two edge lists in the edge
 * {@link GraphBatch} (32 to 48 bytes). That is roughly 12 to 17 GB for 200M vertices, on top of the page
 * cache ({@code arcadedb.maxPageRAM}, a quarter of the heap by default). Size the heap for the peak, not for
 * that: a table that grows holds its old copy and its new one, half as large again, while it copies,
 * which at 200M vertices is another 3 to 5 GB for a moment, once per identity map and once per edge
 * batch, and an edge batch that closes sorts the keys of the vertices it touched in an array of its
 * own, 1.6 GB more at that scale. A pass logs how far it has got
 * every {@value #PROGRESS_INTERVAL_MS} ms, and warns when the JVM spends most of its time collecting
 * garbage, which is what a heap too small for the load looks like (issue #9575).
 * <p>
 * The speculative background maintenance of the database's indexes (the vector index's inactivity rebuild) is
 * suspended for the whole of {@link #run()}, not only while one of its batches is open: the gap between the two
 * passes is where it used to fire and then run alongside the whole edge pass (issue #7432). The suspension covers
 * EVERY index of the database, as a {@link GraphBatch}'s does, and lasts for the load plus the graph build at the
 * end of it - half an hour at a few million vectors. An unrelated writer sharing the same open database has that
 * index's automatic rebuild deferred for that long; its writes stay searchable through the delta scan meanwhile.
 * The importer is meant for a database being loaded, not one serving other writers at the same time.
 * <p>
 * <b>Never point this at a database directory a running ArcadeDB Server (or any other process/JVM) already has
 * open</b> (issue #7479). {@code DatabaseFactory} opens the raw database files directly - the same files the
 * server's own embedded engine has open - and while the per-process lock file is meant to refuse that, it is
 * only as reliable as the filesystem's advisory locking: a Docker Desktop bind mount (Windows/macOS) does not
 * enforce {@code FileChannel.tryLock()} across the host/container boundary, so a second process can open the
 * same files anyway. Two independent, uncoordinated engine instances writing to one set of files is unsafe
 * regardless of that particular gap - one instance's own clean {@code close()} can remove WAL files the other
 * still has open, corrupting it. To bulk-load into a database a server is serving, use the server's own remote
 * protocol instead of an embedded {@code DatabaseFactory}, or stop the server for the duration of the import.
 * <p>
 * Usage:
 * <pre>
 * GraphImporter.builder(database)
 *     .vertex("User", xmlSource, v -&gt; {
 *         v.id("Id");
 *         v.property("displayName", "DisplayName");
 *         v.intProperty("reputation", "Reputation");
 *     })
 *     .vertex("Post", xmlSource, v -&gt; {
 *         v.id("Id");
 *         v.property("title", "Title");
 *         v.edgeIn("OwnerUserId", "Posted", "User");   // User→Post
 *         v.edgeOut("ParentId", "AnswerOf", "Post");    // Post→Post (deferred)
 *     })
 *     .build()
 *     .run();
 * </pre>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 * @see GraphBatch
 */
public class GraphImporter implements AutoCloseable {

  /**
   * A key that is not the canonical decimal text of a {@code long}, and the empty slot marker of
   * {@link LongIntMap}. {@code Long.MIN_VALUE} therefore never reaches the primitive maps: a key
   * spelled {@code "-9223372036854775808"} is kept with the textual keys, which resolve it the
   * same way, only boxed.
   *
   * @see #canonicalLong(String)
   */
  static final long NOT_CANONICAL_LONG = CanonicalNumber.NOT_CANONICAL_LONG;

  /**
   * Rows the vertex pass buffers before committing. The commit is what bounds the transaction's
   * memory on a large source, and it is also what makes a failed import PARTIAL rather than atomic:
   * everything up to the last multiple of this stays on the disk when a later row throws, which is
   * why {@link #processVertexSource} reports the committed count rather than the count read.
   */
  private static final int COMMIT_EVERY_ROWS = 50_000;

  /**
   * How a vertex RID is packed into one {@code long} (issue #9575): the bucket id above, the position in the low
   * {@value #RID_POSITION_BITS} bits - the layout {@code GraphBatch} already keys its vertices by.
   */
  static final int  RID_POSITION_BITS = 40;
  static final long RID_POSITION_MASK = (1L << RID_POSITION_BITS) - 1;
  private static final int MAX_PACKED_BUCKET_ID = (1 << (Long.SIZE - 1 - RID_POSITION_BITS)) - 1;

  /**
   * Rows between two looks at the clock while streaming edges, a power of two minus one used as a
   * mask: often enough that a source of slow rows still reports on time, rarely enough to cost nothing.
   */
  static final int  PROGRESS_ROW_MASK    = (1 << 12) - 1;
  /** How often a pass that is still running says how far it has got. */
  static final long PROGRESS_INTERVAL_MS = 30_000;
  /**
   * The share of a progress interval spent in garbage collection pauses above which the import warns that the heap
   * is too small for it. A JVM that is short of heap rarely throws: it collects back to back and the load slows to a
   * crawl, which from the outside looks like a hang (issue #9575).
   */
  static final int  GC_PRESSURE_PERCENT  = 50;

  /** The largest array the JVM reliably allocates. */
  static final int MAX_ARRAY_LENGTH = Integer.MAX_VALUE - 8;

  /** Load factor of the identity maps: linear probing expects ~6 probes for a miss at 0.7. */
  private static final double MAX_TABLE_LOAD = 0.7;

  private final Database                            database;
  private final List<VertexSourceDef>               vertexSources;
  private final List<EdgeSourceDef>                 edgeSources;
  private final long                                limit;
  private final boolean                             vectorGraphBuild;
  private final Map<String, TypeState>              typeStates     = new LinkedHashMap<>();
  private final Map<String, EdgeCollector>          edgeCollectors = new LinkedHashMap<>();

  private long totalVertices;
  private long totalEdges;
  // issue #9575: vertices the edge batches had to read to find the edge list they append to
  private long vertexHeadReads;
  private long unresolvedEdges;

  private GraphImporter(final Database database, final List<VertexSourceDef> vertexSources,
                        final List<EdgeSourceDef> edgeSources, final long limit, final boolean vectorGraphBuild) {
    this.database = database;
    this.vertexSources = vertexSources;
    this.edgeSources = edgeSources;
    this.limit = limit;
    this.vectorGraphBuild = vectorGraphBuild;
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Command-line entry point
  // ═══════════════════════════════════════════════════════════════════

  /**
   * Usage: {@code GraphImporter <json-config-file> <database-path> [data-dir]}
   * <p>
   * The JSON file describes vertex/edge sources and mappings. File paths in the JSON are resolved
   * relative to {@code data-dir} (defaults to the JSON file's parent directory).
   * The database is created fresh (any existing data is deleted).
   */
  public static void main(final String[] args) throws Exception {
    if (args.length < 2) {
      System.err.println("Usage: GraphImporter <json-config-file> <database-path> [data-dir]");
      System.exit(1);
    }

    final File jsonFile = new File(args[0]);
    final String dbPath = args[1];
    final String baseDir = args.length > 2 ? args[2] : jsonFile.getParent();

    final String json = new String(Files.readAllBytes(jsonFile.toPath()));
    final JSONObject config = new JSONObject(json);

    FileUtils.deleteRecursively(new File(dbPath));
    final Database database = new DatabaseFactory(dbPath).create();

    try {
      // PARSED FIRST, EXECUTED LAST. THE COMMANDS THEMSELVES NEED THE IMPORTED DATA, SO THEY STILL RUN AFTER THE
      // IMPORT - BUT A TYPO IN THE ENTRY THAT CARRIES ONE IS A CONFIGURATION MISTAKE, AND BEING TOLD ABOUT IT ONLY
      // ONCE EVERY ROW HAS BEEN READ MEANT REPEATING THE WHOLE IMPORT TO FIND OUT WHETHER THERE IS A SECOND ONE
      // (ISSUE #7864). AHEAD OF createSchemaFromConfig TOO, SO THE REFUSAL COSTS NOT EVEN THE TYPES IT WOULD
      // OTHERWISE HAVE LEFT BEHIND. THE DATABASE DIRECTORY ITSELF IS ALREADY CREATED BY THEN - main() RECREATES IT
      // BEFORE ANY OF THIS RUNS - SO WHAT A REFUSAL LEAVES ON DISK IS AN EMPTY DATABASE, NOT A HALF-BUILT SCHEMA
      final List<PostImportCommand> postImportCommands = parsePostImportCommands(config);

      // Auto-create schema from the JSON config
      createSchemaFromConfig(database, config);

      try (final GraphImporter importer = fromJSON(database, config, baseDir)) {
        importer.run();
        System.out.printf("Vertices: %,d%nEdges   : %,d%n", importer.getVertexCount(), importer.getEdgeCount());
      }

      // Execute post-import commands (e.g., CREATE GRAPH ANALYTICAL VIEW)
      executePostImportCommands(database, postImportCommands);
    } finally {
      database.close();
    }
  }

  /**
   * Creates vertex and edge types declared in the JSON config (if they don't already exist).
   * <p>
   * Reads its keys through {@link #required} for the same reason {@link #fromJSON} does, and because it runs
   * FIRST on the command-line path ({@code main} calls it before {@code fromJSON}): a config with no
   * {@code "type"} would otherwise be answered by the bare {@code JSONException} here and never reach the
   * sentence written for it (issue #7302, PR #7314 review).
   */
  public static void createSchemaFromConfig(final Database database, final JSONObject config) {
    database.transaction(() -> {
      if (config.has("vertices")) {
        final JSONArray vertices = config.getJSONArray("vertices");
        for (int i = 0; i < vertices.length(); i++) {
          final JSONObject vj = vertices.getJSONObject(i);
          final String typeName = required(vj, "type", "a vertex source", "the vertex type the rows are imported into");
          if (!database.getSchema().existsType(typeName))
            database.getSchema().createVertexType(typeName);
          if (vj.has("edges")) {
            final JSONArray edges = vj.getJSONArray("edges");
            for (int j = 0; j < edges.length(); j++) {
              final String edgeType = required(edges.getJSONObject(j), "edge",
                  "an \"edges\" entry of vertex source '" + typeName + "'", "the edge type to create");
              if (!database.getSchema().existsType(edgeType))
                database.getSchema().createEdgeType(edgeType);
            }
          }
        }
      }
      if (config.has("edgeSources")) {
        final JSONArray edgeSources = config.getJSONArray("edgeSources");
        for (int i = 0; i < edgeSources.length(); i++) {
          final String edgeType = required(edgeSources.getJSONObject(i), "edge", "an edge source",
              "the edge type the rows are imported into");
          if (!database.getSchema().existsType(edgeType))
            database.getSchema().createEdgeType(edgeType);
        }
      }
    });
  }

  /**
   * One {@code postImportCommands} entry, already validated: the language it is written in and the statement to run.
   *
   * @param language the query language the command is written in
   * @param command  the statement to execute after the import
   */
  public record PostImportCommand(String language, String command) {
  }

  /**
   * The {@code postImportCommands} array, parsed and validated, in the order it is declared.
   * <p>
   * Both keys are read through {@link #required}, like every other mandatory key in this file: they used to be read
   * with a bare {@code getString}, which answers a missing one with the {@code JSONException} naming the key and
   * nothing else that #7302 removed everywhere else - and answered it AFTER the whole import had run, the most
   * expensive moment in this file to be told only a key name (issue #7864). Parsing is separated from execution so
   * {@code main} can do this part before the first row is read; the execution still needs the imported data and
   * stays where it was.
   */
  public static List<PostImportCommand> parsePostImportCommands(final JSONObject config) {
    if (!config.has("postImportCommands"))
      return List.of();

    final JSONArray commands = config.getJSONArray("postImportCommands");
    final List<PostImportCommand> parsed = new ArrayList<>(commands.length());
    for (int i = 0; i < commands.length(); i++) {
      final JSONObject cmd = commands.getJSONObject(i);
      // The entry is named by its position: an array carries no other handle on which of several entries is meant,
      // and "a postImportCommands entry" alone leaves the reader counting.
      final String where = "\"postImportCommands\" entry #" + (i + 1);
      parsed.add(new PostImportCommand(
          required(cmd, "language", where, "the query language the command is written in"),
          required(cmd, "command", where, "the statement to execute after the import")));
    }
    return parsed;
  }

  /**
   * Executes post-import commands defined in the JSON config.
   * <p>
   * Format:
   * <pre>
   * "postImportCommands": [
   *   { "language": "sql", "command": "CREATE GRAPH ANALYTICAL VIEW ..." }
   * ]
   * </pre>
   */
  public static void executePostImportCommands(final Database database, final JSONObject config) {
    executePostImportCommands(database, parsePostImportCommands(config));
  }

  /**
   * Executes commands {@link #parsePostImportCommands} has already validated, and waits for any analytical view
   * they started building.
   */
  public static void executePostImportCommands(final Database database, final List<PostImportCommand> commands) {
    if (commands.isEmpty())
      // Nothing declared: no command to run, and so no analytical view for the wait below to be waiting on.
      return;

    for (final PostImportCommand cmd : commands) {
      LogManager.instance()
          .log(GraphImporter.class, Level.INFO, "Executing post-import command [%s]: %s", cmd.language(), cmd.command());
      try {
        StatementLengthLimit.allowing(cmd.command(), () -> database.command(cmd.language(), cmd.command())).close();
      } catch (final Exception e) {
        LogManager.instance().log(GraphImporter.class, Level.WARNING, "Post-import command failed: %s", e, cmd.command());
      }
    }

    // Wait for any async GAV builds triggered by post-import commands
    for (final GraphAnalyticalView gav : GraphAnalyticalViewRegistry.getAll(database).values()) {
      if (gav.getStatus() != GraphAnalyticalView.Status.READY) {
        LogManager.instance().log(GraphImporter.class, Level.INFO, "Waiting for GraphAnalyticalView '%s' to finish building...", gav.getName());
        if (gav.awaitReady(10, TimeUnit.MINUTES))
          LogManager.instance().log(GraphImporter.class, Level.INFO, "GraphAnalyticalView '%s' is ready", gav.getName());
        else
          // FAILED with its cause, or still building past the wait (issue #11011)
          LogManager.instance().log(GraphImporter.class, Level.WARNING, "GraphAnalyticalView '%s' is not ready: %s%s", gav.getName(),
              gav.getStatus(), gav.getBuildError() != null ? " (" + GraphAnalyticalView.describeBuildError(gav.getBuildError()) + ")" : "");
      }
    }
    // A view whose build failed before the loop above has left the registry, and only its recorded failure is left to report
    for (final String name : GraphAnalyticalViewPersistence.getDefinitions(database).keySet()) {
      final Throwable failure = GraphAnalyticalViewRegistry.get(database, name) == null ?
          GraphAnalyticalViewRegistry.getFailure(database, name) : null;
      if (failure != null)
        LogManager.instance().log(GraphImporter.class, Level.WARNING, "GraphAnalyticalView '%s' is not ready: FAILED (%s)", name,
            GraphAnalyticalView.describeBuildError(failure));
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  JSON Configuration
  // ═══════════════════════════════════════════════════════════════════

  /**
   * Creates a GraphImporter from a JSON configuration string.
   * <p>
   * Format (concise):
   * <pre>
   * {
   *   "vertices": [
   *     {
   *       "type": "User", "file": "Users.xml", "id": "Id",
   *       "properties": { "name": "DisplayName", "score": "int:Score", "active": "bool:Active" },
   *       "edges": [
   *         { "attribute": "FriendId", "edge": "Knows", "target": "User" },
   *         { "attribute": "ManagerId", "edge": "ManagedBy", "target": "User", "direction": "in" },
   *         { "attribute": "Tags", "edge": "HasTag", "target": "Tag", "split": "|" }
   *       ]
   *     }
   *   ],
   *   "edgeSources": [
   *     { "edge": "LinkedTo", "file": "Links.csv", "from": "PostId:Post", "to": "RelatedId:Post",
   *       "properties": { "linkType": "int:TypeId" } }
   *   ],
   *   "limit": 10000
   * }
   * </pre>
   * Property values: {@code "SourceAttr"} (string), {@code "int:SourceAttr"} (integer), {@code "bool:SourceAttr"} (boolean),
   * {@code "long:"}, {@code "double:"}, {@code "datetime:"}, {@code "vector:SourceAttr"} (dense {@code float[]} embedding)
   * and {@code "list:SourceAttr"} (generic list). The same prefixes apply to a vertex's {@code "properties"} and to an
   * {@code "edgeSources"} entry's {@code "properties"}.
   * File format auto-detected from extension (.xml, .csv, .jsonl). XML defaults to attribute-based {@code <row/>};
   * add {@code "element": "book"} to read child elements as fields. A CSV source takes {@code "delimiter"}, which is
   * a single character; an edge's {@code "split"} is a whole string and may be longer, e.g. {@code "split": ", "}.
   *
   * @param database the target database (schema must be pre-created)
   * @param json     the JSON configuration string
   * @param baseDir  base directory for resolving relative file paths
   */
  public static GraphImporter fromJSON(final Database database, final String json, final String baseDir) {
    return fromJSON(database, new JSONObject(json), baseDir);
  }

  /** Creates a GraphImporter from a parsed JSON configuration. */
  public static GraphImporter fromJSON(final Database database, final JSONObject config, final String baseDir) {
    final Builder b = builder(database);

    if (config.has("limit"))
      b.limit(config.getLong("limit"));
    if (config.has("vectorGraphBuild"))
      b.withVectorGraphBuild(config.getBoolean("vectorGraphBuild"));

    // Vertex sources
    if (config.has("vertices")) {
      final JSONArray vertices = config.getJSONArray("vertices");
      for (int i = 0; i < vertices.length(); i++)
        parseVertexSource(b, vertices.getJSONObject(i), baseDir);
    }

    // Edge-only sources
    if (config.has("edgeSources")) {
      final JSONArray edgeSources = config.getJSONArray("edgeSources");
      for (int i = 0; i < edgeSources.length(); i++)
        parseEdgeSource(b, edgeSources.getJSONObject(i), baseDir);
    }

    return b.build();
  }

  private static void parseVertexSource(final Builder b, final JSONObject vj, final String baseDir) {
    final String typeName = required(vj, "type", "a vertex source", "the vertex type the rows are imported into");
    final RecordSource source = createRecordSource(vj, baseDir, "vertex source '" + typeName + "'");

    b.vertex(typeName, source, v -> {
      if (vj.has("id"))
        v.id(vj.getString("id"));
      if (vj.has("nameId"))
        v.idByName(vj.getString("nameId"));
      if (vj.has("filter")) {
        final String spec = vj.getString("filter");
        final String[] parts = spec.split("=", 2);
        // Issue #7266: the same unguarded [1] the edge endpoints carried. A filter written without its '=' is a
        // configuration mistake, and it has to read as one rather than as an array index out of bounds.
        //
        // The EMPTY HALF is checked on the attribute only, deliberately, and not on both sides as
        // splitEdgeSourceEndpoint checks them: "attr=" filters for rows whose attribute IS empty, which two of the
        // three record sources can actually answer - XmlRowSource returns the raw attribute value, so attr="" is a
        // match, and JsonlRowSource returns "" for an explicit empty string. Only CsvRowSource folds empty to null
        // (CsvRowSource:98-101), where such a filter selects nothing. Rejecting it here would refuse a config that
        // is meaningful for the other two.
        if (parts.length != 2 || parts[0].isEmpty())
          throw new IllegalArgumentException("Vertex source '" + typeName + "' declares its filter as '" + spec
              + "': the form is \"filter\": \"attribute=value\", naming the attribute to test and the value that "
              + "selects the rows to import");
        v.filter(parts[0], parts[1]);
      }
      if (vj.getBoolean("deduplicate", false))
        v.deduplicate(true);

      // Properties: { "dbName": "SourceAttr" } or { "dbName": "int:SourceAttr" }
      if (vj.has("properties")) {
        final JSONObject props = vj.getJSONObject("properties");
        for (final String propName : props.keySet()) {
          final String spec = props.getString(propName);
          parsePropertySpec(v, propName, spec);
        }
      }

      // Edges
      if (vj.has("edges")) {
        final JSONArray edges = vj.getJSONArray("edges");
        for (int j = 0; j < edges.length(); j++) {
          final JSONObject ej = edges.getJSONObject(j);
          final String where = "an \"edges\" entry of vertex source '" + typeName + "'";
          final String attr = required(ej, "attribute", where, "the attribute holding the key of the vertex to link");
          final String edgeType = required(ej, "edge", where, "the edge type to create");
          final String target = required(ej, "target", where, "the vertex type the key resolves against");

          final boolean byName = ej.getBoolean("byName", false);
          if (ej.has("split"))
            v.splitEdge(attr, edgeType, target, ej.getString("split"));
          else if (byName && "in".equals(ej.getString("direction", "out")))
            v.edgeInByName(attr, edgeType, target);
          else if (byName)
            v.edgeOutByName(attr, edgeType, target);
          else if ("in".equals(ej.getString("direction", "out")))
            v.edgeIn(attr, edgeType, target);
          else
            v.edgeOut(attr, edgeType, target);
        }
      }
    });
  }

  private static void parseEdgeSource(final Builder b, final JSONObject ej, final String baseDir) {
    final String edgeType = required(ej, "edge", "an edge source", "the edge type the rows are imported into");
    final RecordSource source = createRecordSource(ej, baseDir, "edge source '" + edgeType + "'");

    b.edgeSource(edgeType, source, e -> {
      // "from": "PostId:Post" → attribute:vertexType
      final String[] fromParts = splitEdgeSourceEndpoint(edgeType, "from", ej.getString("from", null));
      e.from(fromParts[0], fromParts[1]);
      final String[] toParts = splitEdgeSourceEndpoint(edgeType, "to", ej.getString("to", null));
      e.to(toParts[0], toParts[1]);

      if (ej.has("properties")) {
        final JSONObject props = ej.getJSONObject("properties");
        for (final String propName : props.keySet())
          parsePropertySpec(e, propName, props.getString(propName));
      }
    });
  }

  /**
   * Splits an edge source's {@code "from"} / {@code "to"} value, whose form is {@code attribute:VertexType}.
   * <p>
   * Issue #7266: this used to be a bare {@code split(":")} followed by {@code [1]}. A value that forgot the
   * {@code :VertexType} half - precisely the mistake {@link #checkEdgeSourceEndpoint} was added to describe in a
   * sentence - answered one element and threw {@code ArrayIndexOutOfBoundsException} here, inside the consumer
   * {@link Builder#edgeSource} runs eagerly, so the validation never got the chance to report it. The two other
   * mis-shapes were worse than a crash because they were silent: a third colon was dropped on the floor, and an
   * empty half became an attribute or a vertex type that matches nothing, row after row.
   * <p>
   * An ABSENT key is the same mistake one step earlier, and reaches the reader the same way {@code
   * checkEdgeSourceEndpoint} phrases it: {@code getString(key)} throws a {@code JSONException} naming the key and
   * nothing else, so the value is read with a {@code null} default and answered here instead.
   */
  private static String[] splitEdgeSourceEndpoint(final String edgeType, final String endpoint, final String value) {
    if (value == null)
      throw new IllegalArgumentException("Edge source '" + edgeType + "' declares no '" + endpoint
          + "' endpoint: add \"" + endpoint + "\": \"attribute:VertexType\" to it, naming the attribute that holds "
          + "the key and the vertex type it resolves against");

    final String[] parts = value.split(":");
    if (parts.length != 2 || parts[0].isEmpty() || parts[1].isEmpty())
      throw new IllegalArgumentException("Edge source '" + edgeType + "' declares its '" + endpoint
          + "' endpoint as '" + value + "': the form is \"" + endpoint + "\": \"attribute:VertexType\", naming the "
          + "attribute that holds the key and the vertex type it resolves against");

    return parts;
  }

  /**
   * Reads a mandatory string key, naming what is missing and what it is for when it is absent (issue #7302).
   * <p>
   * {@code getString(key)} throws a {@code JSONException} that names the key and nothing else - true, and no help
   * to someone holding a configuration file that has to say something they were never told. Every other mistake
   * this parser can catch answers with the form the value takes and why; an absent key is the same mistake one
   * step earlier and now reads the same way, as {@link #splitEdgeSourceEndpoint} already made it for the edge
   * endpoints.
   *
   * @param where   what carries the key, in the words the configuration uses ("a vertex source").
   * @param purpose what the value is for, so the message says what to write and not only that something is
   *                missing.
   */
  private static String required(final JSONObject config, final String key, final String where,
      final String purpose) {
    final String value = config.getString(key, null);
    if (value == null)
      throw new IllegalArgumentException(capitalize(where) + " declares no \"" + key + "\": add \"" + key
          + "\": \"...\" to it, naming " + purpose);
    if (value.isBlank())
      throw new IllegalArgumentException(capitalize(where) + " declares \"" + key + "\" as an empty value: it names "
          + purpose + ", so it cannot be blank");
    return value;
  }

  private static String capitalize(final String text) {
    return text.isEmpty() ? text : Character.toUpperCase(text.charAt(0)) + text.substring(1);
  }

  /**
   * Splits a property spec into its type prefix and the source attribute it reads, and applies it.
   * <p>
   * Issue #7302: a prefix with nothing after it - {@code "int:"} - used to produce a property bound to an
   * attribute named the empty string, which matches nothing in any of the three record sources. Silent, row after
   * row, and indistinguishable in the result from a source file that simply has no such column. It is the same
   * class of configuration mistake #7266 gave a named error to everywhere else in this parser.
   */
  private static void parsePropertySpec(final PropertyConfig v, final String propName, final String spec) {
    if (spec.startsWith("int:"))
      v.intProperty(propName, attributeOf(propName, spec, 4));
    else if (spec.startsWith("long:"))
      v.longProperty(propName, attributeOf(propName, spec, 5));
    else if (spec.startsWith("double:"))
      v.doubleProperty(propName, attributeOf(propName, spec, 7));
    else if (spec.startsWith("bool:"))
      v.boolProperty(propName, attributeOf(propName, spec, 5));
    else if (spec.startsWith("vector:"))
      v.floatArrayProperty(propName, attributeOf(propName, spec, 7));
    else if (spec.startsWith("list:"))
      v.listProperty(propName, attributeOf(propName, spec, 5));
    else if (spec.startsWith("datetime:"))
      parseDatetimeSpec(v, propName, attributeOf(propName, spec, 9));
    else if (spec.isEmpty())
      throw new IllegalArgumentException("Property '" + propName + "' declares an empty source attribute: the "
          + "value names the attribute the property is read from, optionally prefixed with its type, as in "
          + "\"int:Score\"");
    else
      v.property(propName, spec);
  }

  /** The source attribute a typed spec reads, refusing the prefix with nothing after it. */
  private static String attributeOf(final String propName, final String spec, final int prefixLength) {
    final String attribute = spec.substring(prefixLength);
    if (attribute.isBlank())
      throw new IllegalArgumentException("Property '" + propName + "' declares its source as '" + spec
          + "': the form is \"" + spec.substring(0, prefixLength) + "SourceAttribute\", naming the attribute the "
          + "property is read from");
    return attribute;
  }

  /**
   * Parses a datetime property spec. Supports two forms:
   * <ul>
   *   <li>{@code "datetime:pickup_time"} - uses the default format {@code yyyy-MM-dd HH:mm:ss}</li>
   *   <li>{@code "datetime:yyyy-MM-dd'T'HH:mm:ss:pickup_time"} - custom format before the last {@code :attr}</li>
   * </ul>
   */
  private static void parseDatetimeSpec(final PropertyConfig v, final String propName, final String rest) {
    // If rest contains a ':' it could be format:attribute, but we need to be careful
    // because datetime formats themselves contain colons (e.g., HH:mm:ss).
    // Convention: if the rest contains no format separator, it's just the attribute name.
    // To specify a format, use "datetime:FORMAT|attribute" with pipe as separator.
    final int pipe = rest.indexOf('|');
    if (pipe < 0) {
      v.datetimeProperty(propName, rest);
      return;
    }

    // Issue #7302: the separator was tested with `pipe > 0`, so a spec whose format half is missing -
    // "datetime:|attr" - fell through to the no-format branch and bound the property to an attribute literally
    // named "|attr", which matches nothing. A pipe that IS there is a request for a custom format, and both
    // halves of that request have to be there.
    final String format = rest.substring(0, pipe);
    final String attribute = rest.substring(pipe + 1);
    if (format.isBlank() || attribute.isBlank())
      throw new IllegalArgumentException("Property '" + propName + "' declares its source as 'datetime:" + rest
          + "': the form is \"datetime:FORMAT|SourceAttribute\", naming the date format and the attribute the "
          + "property is read from, or \"datetime:SourceAttribute\" for the default format");
    v.datetimeProperty(propName, attribute, format);
  }

  /** Creates the appropriate RecordSource based on file extension or explicit format. */
  private static RecordSource createRecordSource(final JSONObject config, final String baseDir, final String where) {
    final String fileName = required(config, "file", where, "the file the rows are read from");
    final String filePath = new File(baseDir, fileName).getPath();
    final String autoFormat = fileName.endsWith(".csv") ? "csv" : fileName.endsWith(".jsonl") || fileName.endsWith(".ndjson") ? "jsonl" : "xml";
    final String format = config.getString("format", autoFormat);

    switch (format) {
    case "csv":
      final String delimiter = config.getString("delimiter", ",");
      if (delimiter.length() != 1)
        throw new IllegalArgumentException("Source '" + fileName + "' declares a delimiter of "
            + delimiter.length() + " characters (\"" + delimiter + "\"): a CSV field separator is a single "
            + "character, such as \",\" or \";\". Only a split-field edge takes a longer delimiter");
      final int skipLines = config.getInt("skipLines", 0);
      return new CsvRowSource(filePath, delimiter.charAt(0), skipLines);
    case "jsonl":
      return new JsonlRowSource(filePath);
    default: // xml
      final String element = config.getString("element", "row");
      final boolean childElements = !"row".equals(element) || config.getBoolean("childElements", false);
      return new XmlRowSource(filePath, element, childElements);
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Builder (programmatic API)
  // ═══════════════════════════════════════════════════════════════════

  public static Builder builder(final Database database) {
    return new Builder(database);
  }

  public static class Builder {
    private final Database              database;
    private final List<VertexSourceDef> vertexSources = new ArrayList<>();
    private final List<EdgeSourceDef>   edgeSources   = new ArrayList<>();
    private       long                  limit;
    private       boolean               vectorGraphBuild = true;

    Builder(final Database database) {
      this.database = database;
    }

    /**
     * Add a vertex type with its data source and property/edge mappings.
     * Sources are processed in the order they are added — ensure referenced types are added first.
     */
    public Builder vertex(final String typeName, final RecordSource source, final Consumer<VertexConfig> config) {
      final VertexConfig vc = new VertexConfig(typeName);
      config.accept(vc);
      vertexSources.add(new VertexSourceDef(typeName, source, vc));
      return this;
    }

    /**
     * Add an edge-only data source (no vertices created, both endpoints must already exist).
     */
    public Builder edgeSource(final String edgeType, final RecordSource source,
                              final Consumer<EdgeSourceConfig> config) {
      final EdgeSourceConfig ec = new EdgeSourceConfig(edgeType);
      config.accept(ec);
      edgeSources.add(new EdgeSourceDef(edgeType, source, ec));
      return this;
    }

    /**
     * Max records to process per source (0 = unlimited). Useful for testing.
     */
    public Builder limit(final long maxRecords) {
      this.limit = maxRecords;
      return this;
    }

    /**
     * Whether {@link #run()} ends by building the graph of every LSM vector index on a type the import wrote to
     * (the default), so the index answers at graph speed the moment the import returns and a database close that
     * follows finds nothing left to do. {@code false} leaves the build to the index's own background rebuild, which
     * starts once the index has been quiet for its inactivity window - only useful when the database stays open
     * long enough for that build to complete, since a close cancels it (issue #7432). JSON key:
     * {@code "vectorGraphBuild"}.
     */
    public Builder withVectorGraphBuild(final boolean enabled) {
      this.vectorGraphBuild = enabled;
      return this;
    }

    public GraphImporter build() {
      return new GraphImporter(database, vertexSources, edgeSources, limit, vectorGraphBuild);
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Configuration classes
  // ═══════════════════════════════════════════════════════════════════

  /**
   * Property mappings shared by vertex and edge sources, so a property spec means the same thing
   * wherever it is declared.
   */
  public abstract static class PropertyConfig {
    final List<PropDef> properties = new ArrayList<>();

    /**
     * Map a string property. Null source values are skipped.
     */
    public void property(final String name, final String attribute) {
      properties.add(new PropDef(name, attribute, PropType.STRING));
    }

    /**
     * Map an integer property. Missing/empty values default to 0.
     */
    public void intProperty(final String name, final String attribute) {
      properties.add(new PropDef(name, attribute, PropType.INTEGER));
    }

    /**
     * Map a boolean property (matches "True"/"true").
     */
    public void boolProperty(final String name, final String attribute) {
      properties.add(new PropDef(name, attribute, PropType.BOOLEAN));
    }

    /**
     * Map a long property. Missing/empty values default to 0.
     */
    public void longProperty(final String name, final String attribute) {
      properties.add(new PropDef(name, attribute, PropType.LONG));
    }

    /**
     * Map a double property. Missing/empty values default to 0.0.
     */
    public void doubleProperty(final String name, final String attribute) {
      properties.add(new PropDef(name, attribute, PropType.DOUBLE));
    }

    /**
     * Map a dense float vector property (an embedding), stored as {@code float[]}. JSONL sources
     * read the JSON array natively; the other sources parse the textual form
     * {@code "[0.1,0.2,0.3]"}. See {@link RecordReader#getFloatArray(String)}.
     * <p>
     * On a CSV source pick a delimiter the array does not contain ({@code ';'} rather than the
     * default {@code ','}): {@link CsvRowSource} splits on the delimiter with no quoting, so a
     * comma-delimited file would cut an unquoted array across several fields.
     */
    public void floatArrayProperty(final String name, final String attribute) {
      properties.add(new PropDef(name, attribute, PropType.FLOAT_ARRAY));
    }

    /**
     * Map a generic list property (e.g. an array of tags). Use
     * {@link #floatArrayProperty(String, String)} for numeric vectors: it avoids boxing every
     * element and is what a vector index consumes without conversion. The CSV delimiter caveat on
     * {@link #floatArrayProperty(String, String)} applies here too.
     */
    public void listProperty(final String name, final String attribute) {
      properties.add(new PropDef(name, attribute, PropType.LIST));
    }

    /**
     * Map a datetime property. The value is parsed as {@link LocalDateTime} using the default
     * format {@code yyyy-MM-dd HH:mm:ss} or a custom format if provided.
     */
    public void datetimeProperty(final String name, final String attribute) {
      properties.add(new PropDef(name, attribute, PropType.DATETIME));
    }

    /**
     * Map a datetime property with a custom format pattern.
     */
    public void datetimeProperty(final String name, final String attribute, final String format) {
      properties.add(new PropDef(name, attribute, PropType.DATETIME, format));
    }
  }

  public static class VertexConfig extends PropertyConfig {
    final String typeName;
    String  idAttribute;
    String  nameIdAttribute;
    String  filterAttribute;
    String  filterValue;
    boolean deduplicate;
    final List<EdgeDef> edges = new ArrayList<>();

    VertexConfig(final String typeName) {
      this.typeName = typeName;
    }

    /**
     * Enable deduplication: only the first row with a given id/nameId is imported as a vertex.
     * Subsequent rows with the same id/nameId are skipped. Useful when extracting a dimension
     * table from a denormalized file (e.g., extracting unique cities from a trips CSV).
     */
    public void deduplicate(final boolean enabled) {
      this.deduplicate = enabled;
    }

    /**
     * Filter rows: only rows where the attribute equals the given value are imported.
     * Enables splitting one file into multiple vertex types (e.g. Posts.xml → Question + Answer).
     * Format: {@code filter("PostTypeId", "1")} or in JSON: {@code "filter": "PostTypeId=1"}.
     * <p>
     * An EMPTY value is accepted and selects the rows that do not set the attribute at all -
     * {@code "filter": "PostTypeId="} in JSON - on every source alike, because every source reads an empty value
     * as "not set" ({@link RecordReader#get}). It used to depend on the file format instead: XML and JSONL handed
     * back the empty string and matched, CSV folded it to null and matched nothing, so one config split one file
     * two ways depending on what it had been exported to (issue #7332). An empty ATTRIBUTE is still refused,
     * because there is no row it could ever test.
     */
    public void filter(final String attribute, final String value) {
      this.filterAttribute = attribute;
      this.filterValue = value;
    }

    /**
     * Primary ID attribute, used to resolve edges. The key is the attribute's text exactly as the
     * source wrote it, so an integer, a value wider than an {@code int} and a string such as
     * {@code "W13696992"} all work, and two spellings the source kept apart (e.g. {@code "007"}
     * and {@code "7"}) stay two identities. An empty or absent value registers no key.
     */
    public void id(final String attribute) {
      this.idAttribute = attribute;
    }

    /**
     * Secondary ID, matched by {@code edgeOutByName}/{@code edgeInByName} and by
     * {@code splitEdge}. Declare it when a type is referenced through two different keys - a
     * numeric id from one file and a name from another; a single string key needs nothing more
     * than {@link #id(String)}.
     */
    public void idByName(final String attribute) {
      this.nameIdAttribute = attribute;
    }

    /**
     * Incoming edge: the foreign key references a vertex that points TO this vertex.
     * Example: Post has OwnerUserId → creates edge User→Post (Posted).
     */
    public void edgeIn(final String fkAttribute, final String edgeType, final String targetType) {
      edges.add(new EdgeDef(fkAttribute, edgeType, targetType, true, false, null));
    }

    /**
     * Outgoing edge: this vertex points TO the referenced vertex.
     * Example: Answer has ParentId → creates edge Answer→Question (AnswerOf).
     */
    public void edgeOut(final String fkAttribute, final String edgeType, final String targetType) {
      edges.add(new EdgeDef(fkAttribute, edgeType, targetType, false, false, null));
    }

    /**
     * Outgoing edge resolved by name: the FK attribute value is matched against the target type's
     * nameId (string-based). Example: Trip has city="Boston" -> creates edge Trip-[InCity]->City.
     */
    public void edgeOutByName(final String fkAttribute, final String edgeType, final String targetType) {
      edges.add(new EdgeDef(fkAttribute, edgeType, targetType, false, false, null, true));
    }

    /**
     * Incoming edge resolved by name.
     */
    public void edgeInByName(final String fkAttribute, final String edgeType, final String targetType) {
      edges.add(new EdgeDef(fkAttribute, edgeType, targetType, true, false, null, true));
    }

    /**
     * Split-field edge: a delimited field (e.g. {@code "|java|python|"}) creates one edge per
     * value, resolved by name against the target type's nameId. The wrapping delimiters are
     * optional on either end, so {@code "java|python"} yields the same two values.
     * <p>
     * The delimiter is the whole string, not its first character: {@code ", "} over
     * {@code "scifi, drama"} yields {@code "scifi"} and {@code "drama"}, with no leading space
     * left on the second. It may not be null or empty - either is refused when the import starts,
     * before a file is opened.
     */
    public void splitEdge(final String attribute, final String edgeType, final String targetType,
                          final String delimiter) {
      edges.add(new EdgeDef(attribute, edgeType, targetType, false, true, delimiter));
    }
  }

  public static class EdgeSourceConfig extends PropertyConfig {
    final String edgeType;
    String fromAttribute, fromVertexType;
    String toAttribute, toVertexType;

    EdgeSourceConfig(final String edgeType) {
      this.edgeType = edgeType;
    }

    /**
     * Source endpoint: the attribute holding the key of a {@code vertexType} vertex, matched
     * against that type's {@link VertexConfig#id(String)} attribute by its text, whatever its type.
     */
    public void from(final String attribute, final String vertexType) {
      this.fromAttribute = attribute;
      this.fromVertexType = vertexType;
    }

    /**
     * Destination endpoint. See {@link #from(String, String)}.
     */
    public void to(final String attribute, final String vertexType) {
      this.toAttribute = attribute;
      this.toVertexType = vertexType;
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Data source interface
  // ═══════════════════════════════════════════════════════════════════

  /**
   * Pluggable data source that iterates over records.
   */
  public interface RecordSource {
    void forEach(RecordVisitor visitor) throws Exception;

    /**
     * The single character this source splits a row into fields on, or {@code null} when the format
     * has none - JSONL and XML values are already distinct, with nothing cutting a row apart on a
     * delimiter character. Used only so {@code validateEdgeTargets()} can refuse a split-edge
     * delimiter that contains it (issue #7268): without this, a delimiter such as {@code ", "} over
     * a comma-delimited CSV is cut into columns before the split-edge walker ever runs, and the
     * operator sees only an unresolved-edge count pointing at the data files.
     */
    default Character fieldSeparator() {
      return null;
    }
  }

  @FunctionalInterface
  public interface RecordVisitor {
    void visit(RecordReader record) throws Exception;
  }

  /**
   * Read-only access to a record's attributes.
   */
  public interface RecordReader {
    /**
     * The attribute's textual value, or {@code null} when the row does not set it.
     * <p>
     * <b>Empty means not set, on every source.</b> An implementation must answer {@code null} for a value that is
     * present but empty, exactly as the typed accessors below do with their {@code !v.isEmpty()} test, as
     * {@code readProperty} does for a DATETIME (issue #7265) and as the JSONL typed accessors do (issue #7269).
     * Otherwise the same blank column behaves differently by file format - nothing stored when the row came from
     * CSV, an empty string stored when it came from JSONL or XML - and a downstream {@code IS NULL} filter or a
     * mandatory-property check then answers differently for two files carrying the same data (issue #7332).
     * <p>
     * {@link #emptyAsNull} is the one-line way to satisfy it. {@code isEmpty()}, never {@code isBlank()}: a
     * whitespace-only value is a data error rather than a blank cell, which is what every accessor below tests.
     */
    String get(String attribute);

    /**
     * {@code value} unless it is empty, in which case {@code null} - the "empty means not set" rule {@link #get}
     * states, in the one place every source can share it.
     */
    static String emptyAsNull(final String value) {
      return value != null && !value.isEmpty() ? value : null;
    }

    default int getInt(final String attribute) {
      final String v = get(attribute);
      return v != null && !v.isEmpty() ? Integer.parseInt(v) : 0;
    }

    default long getLong(final String attribute) {
      final String v = get(attribute);
      return v != null && !v.isEmpty() ? Long.parseLong(v) : 0L;
    }

    default double getDouble(final String attribute) {
      final String v = get(attribute);
      return v != null && !v.isEmpty() ? Double.parseDouble(v) : 0.0;
    }

    /**
     * Reads an attribute as a dense {@code float} vector (an embedding). Returns {@code null} when
     * the attribute is missing or empty, so the property is simply not set on the record.
     * <p>
     * The default implementation parses the textual form ({@code "[0.1,0.2,0.3]"}), which is how
     * flat formats such as CSV and XML carry a vector. Sources with a native array representation
     * (JSONL) override this to build the {@code float[]} without going through a string.
     * <p>
     * {@code float[]} rather than {@code List<Double>} is deliberate: a 768-dimension embedding
     * costs ~3KB as {@code float[]} against ~18KB as boxed doubles, and it is the exact
     * representation {@link VectorUtils#toFloatArray(Object)} hands to a
     * vector index, so indexing the imported property converts nothing.
     */
    default float[] getFloatArray(final String attribute) {
      final String v = get(attribute);
      if (v == null || v.isEmpty())
        return null;
      checkNotSplit(attribute, v);
      return VectorUtils.toFloatArray(v);
    }

    /**
     * Reads an attribute as a generic list (e.g. an array of tags). Returns {@code null} when the
     * attribute is missing or empty. The default implementation parses the textual JSON array form;
     * sources with a native array representation override it.
     */
    default List<Object> getList(final String attribute) {
      final String v = get(attribute);
      if (v == null || v.isEmpty())
        return null;
      checkNotSplit(attribute, v);
      return new JSONArray(v).toList();
    }

    /**
     * A textual array that opens but never closes was almost certainly cut in half by the source's
     * own field separator: {@link CsvRowSource} splits on the delimiter with no quoting, so an
     * unquoted {@code [0.1,0.2,0.3]} in a comma-delimited file arrives as {@code "[0.1"}. Parsing
     * that fragment fails with "does not hold a numeric array", which is true but points at the
     * data rather than at the delimiter, so say which one it is.
     */
    private static void checkNotSplit(final String attribute, final String value) {
      final String trimmed = value.trim();
      final boolean opens = trimmed.startsWith("[");
      if (opens == trimmed.endsWith("]"))
        return;
      throw new IllegalArgumentException("Attribute '" + attribute + "' holds "
          + (opens ? "the start of an array that never closes" : "the end of an array that never opened") + " ("
          + trimmed + "). A delimited source splits an unquoted array across fields when the delimiter also separates "
          + "the array's elements: use a delimiter the values do not contain, such as ';'");
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Execution
  // ═══════════════════════════════════════════════════════════════════

  public void run() throws Exception {
    final long start = System.currentTimeMillis();

    // A bulk load commits every COMMIT_EVERY_ROWS rows and writes its edges through WAL-less batches of its own, none
    // of which a caller's transaction can take back: a nested commit is independently durable. Refuse to start inside
    // one rather than let the caller believe a rollback undid the import (issue #8171).
    if (database.isTransactionActive())
      throw new IllegalStateException("GraphImporter commits its own batches and cannot run inside a transaction the "
          + "caller holds: commit or roll back the active transaction before starting the import");

    validateEdgeTargets();

    // Held around the WHOLE import, not only while one of the batches below is open. Each GraphBatch suspends the
    // indexes' speculative maintenance for its own lifetime (issue #7357), but this importer is not one batch: the
    // vertex batch closes, the edge sources are read for their topology with no batch open at all, then one edge
    // batch per edge type opens. The first close used to lift the only suspension and arm the vector index's
    // inactivity timer, which fired in that gap and started a full graph build that then ran alongside the whole
    // edge pass (issue #7432). The counts compose, so the batches' own suspensions nest inside this one.
    try (final IndexMaintenanceSuspension maintenance = IndexMaintenanceSuspension.suspend(database, "GraphImporter")) {
      // ── Pass 1: Create vertices + collect topology ──
      LogManager.instance().log(this, Level.INFO, "Pass 1: Vertices + Topology");

      // No edge segment is pre-allocated. It used to be, one per vertex at the batch's fixed initial size of 2 KB, and
      // the edges pass then filled a few dozen bytes of it: at 200M vertices that is ~400 GB written during the
      // vertex pass for nothing (issue #9575). The edges pass creates each segment at the exact size its edges need,
      // and writes the head pointers of a vertex once, both directions together, when its batch closes.
      try (final GraphBatch batch = database.batch()
          .withBidirectional(false)
          .withWAL(false)
          .withPreAllocateEdgeChunks(false)
          .withCommitEvery(0)
          .build()) {

        for (final VertexSourceDef vsd : vertexSources)
          processVertexSource(batch, vsd);
      }

      // Name keys resolve only the edges a vertex source declares, all of them collected by now. An id map is
      // still needed by the edge sources that name its type, and only by them: the others go now, before the
      // edge batches open, as all of them did when the edge sources were collected in this pass
      final Set<String> streamedEndpoints = new HashSet<>();
      for (final EdgeSourceDef esd : edgeSources) {
        streamedEndpoints.add(esd.config.fromVertexType);
        streamedEndpoints.add(esd.config.toVertexType);
      }
      for (final Map.Entry<String, TypeState> entry : typeStates.entrySet()) {
        entry.getValue().nameToIdx = null;
        if (!streamedEndpoints.contains(entry.getKey()))
          entry.getValue().idToIdx = null;
      }

      LogManager.instance().log(this, Level.INFO, "  Topology: %,d vertices, %,d edge refs from the vertex sources",
          totalVertices, countEdgeRefs());

      // ── Pass 2: Create edges from topology ──
      LogManager.instance().log(this, Level.INFO, "Pass 2: Edges (bidirectional)");

      // Each collector is dropped as soon as its edges are written, so the next batch has its buffers back
      for (final Iterator<EdgeCollector> it = edgeCollectors.values().iterator(); it.hasNext(); ) {
        flushEdgeType(it.next());
        it.remove();
      }

      // An edge source is streamed into its batch rather than collected first: its rows are the bulk of a large
      // graph, and buffering them took 8 bytes an edge before the first one was written, in arrays that cannot
      // hold more than 2^31 entries at all (issue #9575)
      for (final EdgeSourceDef esd : edgeSources)
        processEdgeSource(esd);

      for (final TypeState ts : typeStates.values())
        ts.idToIdx = null;

      // ── Vector graphs: the part of the index state the load leaves deferred, built before this returns ──
      // Still under the suspension: a build that ran here with the timer live could race an inactivity rebuild
      // for the same corpus. Once this has drained the pending count, lifting the suspension arms nothing.
      if (vectorGraphBuild)
        buildVectorGraphs();
    }

    final long elapsed = System.currentTimeMillis() - start;
    LogManager.instance().log(this, Level.INFO, "Import complete: %,d vertices, %,d edges in %d.%ds",
        totalVertices, totalEdges, elapsed / 1000, (elapsed % 1000) / 100);
    if (unresolvedEdges > 0)
      LogManager.instance().log(this, Level.WARNING,
          "%,d edges named an identity no vertex carries and were skipped: check that the referenced rows "
              + "are not filtered out and that both files spell the identity the same way", unresolvedEdges);
  }

  /**
   * Builds, synchronously, the graph of every LSM vector index on a type this import wrote to that has vectors its
   * graph does not cover yet. Indexes on other types are not this import's business, and one whose graph is
   * already current is skipped by the index itself.
   * <p>
   * Synchronous by design: the alternative is the index's own inactivity rebuild, which starts a window after the
   * load on a background thread, and the database close that follows every completed load cancels it - the
   * reporter of issue #7432 lost a 20-minute build over 4.2M vectors five seconds after "Import complete". A load
   * whose index would need another half hour of background work the caller cannot see is not complete.
   * <p>
   * A build that fails propagates: the data is on disk, but "Import complete" must not be logged over an index
   * that is not. It propagates AFTER the other indexes have had their builds (PR #7433 review): one index whose
   * build fails must not leave the graphs of the others unbuilt as well, or the caller would have to rerun the
   * whole import to get them. The first failure is what is thrown; the later ones are logged against it.
   */
  private void buildVectorGraphs() {
    RuntimeException firstFailure = null;
    // Matched on the type each bucket index names. A vector index declared on a parent type covers the buckets
    // of every subtype through one bucket index per bucket, and each of those names the SUBTYPE that owns the
    // bucket, so an import that writes only to a subtype matches its bucket index here without walking the
    // hierarchy (PR #7433 review; pinned by Issue7432GraphImporterVectorGraphTest).
    //
    // "Wrote to" is counted, not configured (PR #7433 review): a type is in typeStates as soon as a source names
    // it, or as soon as an edge points at it, and an edge collector exists for every edge mapping - a source that
    // was filtered down to nothing, or one that turned out empty, must not have this import rebuild an index it
    // never touched, over pending work that is somebody else's.
    final Set<String> touchedTypes = new HashSet<>();
    for (final Map.Entry<String, TypeState> entry : typeStates.entrySet())
      if (entry.getValue().count > 0)
        touchedTypes.add(entry.getKey());
    for (final EdgeCollector ec : edgeCollectors.values())
      if (ec.srcIdx.size > 0)
        touchedTypes.add(ec.edgeTypeName);

    for (final Index index : database.getSchema().getIndexes()) {
      if (!(index instanceof LSMVectorIndex vectorIndex) || !touchedTypes.contains(vectorIndex.getTypeName()))
        continue;

      final long t = System.currentTimeMillis();
      try {
        if (vectorIndex.buildVectorGraphIfPending(null))
          LogManager.instance().log(this, Level.INFO, "  Vector graph for index '%s' on type '%s' built in %,d ms",
              vectorIndex.getName(), vectorIndex.getTypeName(), System.currentTimeMillis() - t);
        else
          LogManager.instance().log(this, Level.FINE, "  Vector graph for index '%s' already current, nothing to build",
              vectorIndex.getName());
      } catch (final CancellationException e) {
        // The importer's own thread was interrupted: every later build would see the flag too and fail the same
        // way, so this is the caller's cancellation to receive now, not a failure to log and carry on from.
        throw e;
      } catch (final RuntimeException e) {
        if (firstFailure == null)
          firstFailure = e;
        else
          firstFailure.addSuppressed(e);
        LogManager.instance().log(this, Level.SEVERE, "  Vector graph for index '%s' on type '%s' could not be built: %s",
            e, vectorIndex.getName(), vectorIndex.getTypeName(), e.getMessage());
      }
    }

    if (firstFailure != null)
      throw firstFailure;
  }

  /**
   * Every edge names the vertex type at its other end, and an edge whose target type is not there
   * to resolve against contributes nothing at all - it used to do so silently, leaving a smaller
   * graph and no diagnostic, which is the same failure a mistyped type name produces. Nothing has
   * been written when this runs, so the name is reported as the configuration mistake it is.
   * <p>
   * A vertex source resolves a reference against the types imported so far, so naming another
   * vertex source only works when that source is declared first; a self-reference is resolved once
   * the source has been read to the end and needs no such ordering. A standalone edge source runs
   * after every vertex source and can name any of them.
   * <p>
   * Passing this is what lets {@link #collectEdge} and {@link #processEdgeSource} read a
   * {@link TypeState} without testing it for null: every type an edge names has one by the time
   * they run, and a name that could not is an error here rather than an edge quietly dropped.
   */
  private void validateEdgeTargets() {
    // One source per vertex type: processVertexSource() replaces the type's TypeState rather than
    // appending to it, so a second source for a name already taken leaves pass 2 resolving edges
    // collected against the first source's row indices into the second source's row arrays - an
    // out-of-bounds read, or worse an edge silently pointing at an unrelated vertex. Splitting one
    // type across files is a plausible thing to try, so it is refused rather than left to corrupt
    final Set<String> allTypes = new HashSet<>(vertexSources.size());
    final Set<String> typesWithId = new HashSet<>(vertexSources.size());
    final Set<String> typesWithNameId = new HashSet<>(vertexSources.size());
    for (final VertexSourceDef vsd : vertexSources) {
      if (!allTypes.add(vsd.typeName))
        throw new IllegalArgumentException("Vertex type '" + vsd.typeName + "' is declared by more than one "
            + "vertex source, which is not supported: one source imports a type. Give the sources distinct "
            + "type names, or read the files through a single source");
      if (vsd.config.idAttribute != null)
        typesWithId.add(vsd.typeName);
      if (vsd.config.nameIdAttribute != null)
        typesWithNameId.add(vsd.typeName);
    }

    final Set<String> importedSoFar = new HashSet<>(vertexSources.size());
    for (final VertexSourceDef vsd : vertexSources) {
      for (final EdgeDef ed : vsd.config.edges) {
        if (!ed.targetType.equals(vsd.typeName) && !importedSoFar.contains(ed.targetType))
          throw new IllegalArgumentException("Edge '" + ed.edgeType + "' declared on vertex source '"
              + vsd.typeName + "' targets vertex type '" + ed.targetType + "', which "
              + (allTypes.contains(ed.targetType) ?
              "is imported after it: declare the vertex source of '" + ed.targetType + "' before '" + vsd.typeName
                  + "', because a vertex source resolves references against the types already imported" :
              "no vertex source imports. Declared vertex types: " + allTypes));

        // A split walker advances by the delimiter's length, so an empty delimiter would never
        // advance and a null one throws. Both used to surface from inside the pass-1 row loop -
        // after vertices had been committed - as a StringIndexOutOfBoundsException or an NPE
        // naming nothing. They are configuration mistakes, reported here before a file is opened
        if (ed.isSplit && (ed.delimiter == null || ed.delimiter.isEmpty()))
          throw new IllegalArgumentException("Split edge '" + ed.edgeType + "' declared on vertex source '"
              + vsd.typeName + "' for attribute '" + ed.fkAttribute + "' declares "
              + (ed.delimiter == null ? "no delimiter" : "an empty delimiter")
              + ": give it the text that separates the field's values, such as \"|\" or \", \"");

        // A delimited source (CsvRowSource) cuts a row into fields on its own field separator before
        // any GraphImporter code sees it. A split delimiter that contains that character is therefore
        // cut apart the same way checkNotSplit() diagnoses for an array-valued property: only the
        // fragment up to the separator survives, and the rest is gone before the split-edge walker
        // ever runs. Sources with no field-separator concept (XML, JSONL) answer null and are exempt
        // (issue #7268)
        if (ed.isSplit) {
          final Character separator = vsd.source.fieldSeparator();
          if (separator != null && ed.delimiter.indexOf(separator) >= 0)
            throw new IllegalArgumentException("Split edge '" + ed.edgeType + "' declared on vertex source '"
                + vsd.typeName + "' for attribute '" + ed.fkAttribute + "' uses delimiter \"" + ed.delimiter
                + "\", which contains the source's own field separator '" + separator
                + "': the source already cut the field into columns using that character, so the split-edge "
                + "walker never sees the values it is supposed to split. Use a delimiter the field separator "
                + "does not contain, such as ';'");
        }

        final boolean resolvesByName = ed.byName || ed.isSplit;
        if (!(resolvesByName ? typesWithNameId : typesWithId).contains(ed.targetType))
          throw new IllegalArgumentException("Edge '" + ed.edgeType + "' declared on vertex source '"
              + vsd.typeName + "' resolves against the " + (resolvesByName ? "idByName()" : "id()")
              + " of vertex type '" + ed.targetType + "', which declares none");
      }
      importedSoFar.add(vsd.typeName);
    }

    for (final EdgeSourceDef esd : edgeSources) {
      checkEdgeSourceEndpoint(esd, esd.config.fromVertexType, "from", allTypes, typesWithId);
      checkEdgeSourceEndpoint(esd, esd.config.toVertexType, "to", allTypes, typesWithId);
    }
  }

  /**
   * A standalone edge source resolves both endpoints through {@link VertexConfig#id(String)} - a
   * type that declares only {@code idByName()} would match nothing, row after row. Since the
   * unified index takes a string key, such a type wants {@code id()} on that same attribute;
   * {@code idByName()} is for a type referenced through two different keys.
   */
  private static void checkEdgeSourceEndpoint(final EdgeSourceDef esd, final String vertexType,
                                              final String endpoint, final Set<String> allTypes,
                                              final Set<String> typesWithId) {
    if (vertexType == null)
      throw new IllegalArgumentException("Edge source '" + esd.edgeType + "' declares no '" + endpoint
          + "' endpoint: call " + endpoint + "(attribute, vertexType) on it");
    if (!allTypes.contains(vertexType))
      throw new IllegalArgumentException("Edge source '" + esd.edgeType + "' resolves its '" + endpoint
          + "' endpoint against vertex type '" + vertexType + "', which no vertex source imports. "
          + "Declared vertex types: " + allTypes);
    if (!typesWithId.contains(vertexType))
      throw new IllegalArgumentException("Edge source '" + esd.edgeType + "' resolves its '" + endpoint
          + "' endpoint against the id() of vertex type '" + vertexType + "', which declares none: an edge "
          + "source matches id(), not idByName(), and id() takes a string key just as well");
  }

  public long getVertexCount() {
    return totalVertices;
  }

  /**
   * Vertices the edge passes read to find the edge list they append to (issue #9575). A vertex this import created is
   * read only when an earlier edge of it was already handed to an edge batch, in the same direction.
   */
  public long getVertexHeadReads() {
    return vertexHeadReads;
  }

  public long getEdgeCount() {
    return totalEdges;
  }

  /**
   * Edges that could not be created because an endpoint named a key no vertex of the referenced
   * type carries. One per edge, not per endpoint: a row of an edge source whose {@code from} and
   * {@code to} both fail to resolve is one edge lost, and counts once - while a split field, where
   * every value is an edge of its own, counts once per value that resolved to nothing. The edge is
   * skipped - there is nothing to attach it to - but the count is what tells a caller that the
   * graph it got is smaller than the file it handed over, rather than leaving the import to look
   * complete.
   */
  public long getUnresolvedEdgeCount() {
    return unresolvedEdges;
  }

  @Override
  public void close() {
    typeStates.clear();
    edgeCollectors.clear();
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Pass 1: Process vertex sources
  // ═══════════════════════════════════════════════════════════════════

  private void processVertexSource(final GraphBatch batch, final VertexSourceDef vsd) throws Exception {
    final long t = System.currentTimeMillis();
    final VertexConfig vc = vsd.config;
    final TypeState ts = new TypeState();
    typeStates.put(vc.typeName, ts);

    final LongList rids = new LongList(100_000);
    final ProgressLog progress = new ProgressLog(vc.typeName, "vertices");
    final List<Object> propBuf = new ArrayList<>(vc.properties.size() * 2 + 4);

    // Prepare edge collectors for this source's edge definitions
    final List<EdgeDef> resolvedEdges = new ArrayList<>();
    final List<EdgeDef> deferredEdgeDefs = new ArrayList<>();
    for (final EdgeDef ed : vc.edges) {
      // For incoming edges the actual source vertex is the target type
      if (ed.incoming)
        getOrCreateEdgeCollector(ed.edgeType, ed.targetType, vc.typeName);
      else
        getOrCreateEdgeCollector(ed.edgeType, vc.typeName, ed.targetType);
      // A self-referencing edge can point at a row further down the same file, so its target key
      // is resolved after the pass. That includes a split field: resolving it inline would silently
      // keep only the references that happen to point backwards
      if (ed.targetType.equals(vc.typeName))
        deferredEdgeDefs.add(ed);
      else
        resolvedEdges.add(ed);
    }

    // One buffer of unresolved target keys per deferred definition, positionally aligned with
    // deferredEdgeDefs: two definitions of the same edge type must not share a buffer
    final List<DeferredSelfEdges> deferredSelf = new ArrayList<>(deferredEdgeDefs.size());
    for (int i = 0; i < deferredEdgeDefs.size(); i++)
      deferredSelf.add(new DeferredSelfEdges());

    final int[] count = {0};

    // Rows an intermediate commit already made durable. Counted apart from count[0] because a
    // failure rolls back the transaction in flight: what the report owes the operator is the number
    // of vertices that survived, which is what decides whether to resume, truncate or start over
    final int[] committed = {0};

    // Whether the transaction opened below is still the current one. database.rollback() pops
    // whatever transaction is on top of the stack, and this one nests inside the caller's when the
    // caller holds one (see LocalDatabase#begin()), so rolling back after it has already been
    // committed and popped would discard the CALLER's transaction instead of this method's
    final boolean[] txOpen = {false};

    database.begin();
    txOpen[0] = true;
    // The transaction just pushed, so a commit that fails without resolving it is told from one that popped it (issue #11046)
    final TransactionContext[] ownTx = { ImporterTransactions.currentTransaction(database) };

    final String filterAttr = vc.filterAttribute;
    final String filterVal = vc.filterValue;

    try {
      vsd.source.forEach(record -> {
        if (limit > 0 && count[0] >= limit)
          return;

        // Apply row filter (e.g. PostTypeId=1 for questions only)
        if (filterAttr != null) {
          final String v = record.get(filterAttr);
          // An EMPTY filter value selects the rows that leave the attribute unset, which is the only reading left
          // now that every source folds an empty value to null (issue #7332). Before that it worked on two sources
          // of three - XML and JSONL handed back "" and matched, CSV folded to null and matched nothing - so the
          // same config split one file two ways depending on the format it was exported to.
          if ((filterVal == null || filterVal.isEmpty()) ? v != null : !filterVal.equals(v))
            return;
        }

        // The raw text is the key: an identity is whatever the source wrote, so reading it as an int
        // would reject a string key and truncate one wider than an int. Read once - deduplication
        // looks the same key up that registration then stores
        final String id = vc.idAttribute != null ? identity(record, vc.idAttribute) : null;
        final String nameId = vc.nameIdAttribute != null ? identity(record, vc.nameIdAttribute) : null;

        // Deduplication: skip if this id/nameId was already imported
        if (vc.deduplicate && (ts.idToIdx.get(id) >= 0 || ts.nameToIdx.get(nameId) >= 0))
          return;

        final int idx = count[0];
        ts.idToIdx.put(id, idx);
        ts.nameToIdx.put(nameId, idx);

        // Build vertex properties
        propBuf.clear();
        for (final PropDef pd : vc.properties) {
          final Object val = readProperty(record, pd);
          if (val != null) {
            propBuf.add(pd.name);
            propBuf.add(val);
          }
        }

        final MutableVertex v = batch.createVertex(vc.typeName, propBuf.toArray());
        rids.add(packRID(v.getIdentity()));

        // Collect edges
        for (final EdgeDef ed : resolvedEdges)
          collectEdge(record, ed, vc.typeName, idx);

        // Collect deferred (self-referencing) edges: this row's index is already final, only the
        // target key has to wait for the rest of the file
        for (int i = 0; i < deferredEdgeDefs.size(); i++) {
          final EdgeDef ed = deferredEdgeDefs.get(i);
          final String fieldVal = ed.isSplit ? record.get(ed.fkAttribute) : identity(record, ed.fkAttribute);
          if (fieldVal == null)
            continue;
          final DeferredSelfEdges deferred = deferredSelf.get(i);
          if (ed.isSplit)
            collectSplitKeys(fieldVal, ed.delimiter, deferred, idx);
          else {
            deferred.srcIdx.add(idx);
            deferred.targetKeys.add(fieldVal);
          }
        }

        count[0]++;
        if (count[0] % COMMIT_EVERY_ROWS == 0 || ImporterTransactions.isBatchLarge(ownTx[0])) {
          // The flag is cleared before the call and restored when the commit fails without resolving the
          // transaction, which a refusal raised before the commit starts does (issue #11046)
          ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
          committed[0] = count[0];
          database.begin();
          txOpen[0] = true;
          ownTx[0] = ImporterTransactions.currentTransaction(database);
          progress.report(count[0]);
        }
      });

      ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
      txOpen[0] = false;
      committed[0] = count[0];
    } catch (final Exception e) {
      // Only when something was committed: below the first COMMIT_EVERY_ROWS the rollback takes the
      // whole source with it, so there is no partial import to warn about and the exception on its
      // own says everything there is to say
      if (committed[0] > 0)
        LogManager.instance().log(this, Level.WARNING,
            "  %-12s failed after importing %,d rows: the import is PARTIAL - %,d of them an earlier batch commit "
                + "made durable and they stay on the disk, the other %,d were rolled back along with the row that "
                + "failed. Resume the source after the committed rows, or empty the type before running it again",
            vc.typeName, count[0], committed[0], count[0] - committed[0]);
      throw e;
    } finally {
      // In the finally rather than in the catch so that an Error - an OutOfMemoryError is the one a
      // large import can realistically raise - resolves the transaction too. txOpen[0] is false on
      // every path that already committed, which is what keeps this from rolling back the caller's, and the
      // transaction is asked to still be the live one, for a commit that failed and was restored (issue #11046)
      if (ImporterTransactions.isOwnTransactionLive(database, txOpen[0], ownTx[0])) {
        txOpen[0] = false;
        try {
          database.rollback();
        } catch (final Exception rollbackFailure) {
          // A throw here would replace the exception on its way out with one about the cleanup, and
          // would skip the counter assignment below - which is this issue's own symptom, reached
          // through the code that fixes it. Reported and swallowed instead: the caller keeps the
          // failure it can act on, and this line says the transaction may still be pushed
          LogManager.instance().log(this, Level.SEVERE,
              "  %-12s could not roll back after the import failed: the transaction it opened may still be on the "
                  + "stack", rollbackFailure, vc.typeName);
        }
      }

      // The counters are assigned whatever happened: the number of vertices actually on the disk is
      // most valuable precisely when the import failed, and leaving it at zero reads as "nothing was
      // written" for a source that committed hundreds of thousands of rows.
      //
      // On the failure path the list holds every row READ while ts.count names only the committed
      // prefix, so the tail addresses records the rollback took away. Nothing reads them there:
      // run() has no per-source catch, so the failure aborts the import before pass 2 and before
      // the deferred self-edge resolution below, and close() clears typeStates. Give run() a
      // continue-on-error mode and this has to stop at committed[0] on the failure path.
      //
      // The backing array is kept as it is rather than trimmed: a trim copies it, and at 200M
      // vertices the copy is 1.6 GB allocated while the original is still alive (issue #9575)
      ts.rids = rids.data;
      ts.count = committed[0];
      totalVertices += ts.count;
    }

    // Resolve deferred self-referencing edges (srcType == dstType == thisType)
    for (int i = 0; i < deferredEdgeDefs.size(); i++) {
      final EdgeDef ed = deferredEdgeDefs.get(i);
      final EdgeCollector ec = edgeCollectors.get(ed.edgeType + "|" + vc.typeName + "|" + vc.typeName);
      final IdIndex index = ed.byName || ed.isSplit ? ts.nameToIdx : ts.idToIdx;
      unresolvedEdges += deferredSelf.get(i).resolveInto(index, ec, ed.incoming);
    }

    LogManager.instance().log(this, Level.INFO, "  %-12s %,d vertices (%,d ms)", vc.typeName, ts.count,
        System.currentTimeMillis() - t);
  }

  private void collectEdge(final RecordReader record, final EdgeDef ed,
                           final String thisType, final int thisIdx) {
    // Lookup by composite key matching how the collector was created
    final String srcType = ed.incoming ? ed.targetType : thisType;
    final String dstType = ed.incoming ? thisType : ed.targetType;
    final EdgeCollector ec = edgeCollectors.get(ed.edgeType + "|" + srcType + "|" + dstType);

    if (ed.isSplit) {
      // Split field: e.g. "|java|python|css|". Kept in step with collectSplitKeys(), which walks a
      // field the same way for a self-referencing split - a shared walker would have to hand each
      // value to a closure, and this runs once per row
      final String fieldVal = record.get(ed.fkAttribute);
      if (fieldVal == null || fieldVal.isEmpty())
        return;
      final TypeState targetTs = typeStates.get(ed.targetType);
      // the whole delimiter separates the values, not its first character: a ", " reduced to ','
      // leaves every value but the first carrying the space, resolving against nothing.
      // validateEdgeTargets() has already refused a null or empty one, which the stride below
      // could not advance past
      final String delim = ed.delimiter;
      final int delimLen = delim.length();
      int start = fieldVal.startsWith(delim) ? delimLen : 0;
      int pos;
      while (start < fieldVal.length()) {
        pos = fieldVal.indexOf(delim, start);
        // the convention wraps the field in delimiters, but a last value without a closing one is
        // still a value: it used to be dropped, and not even counted as an edge lost
        final int end = pos == -1 ? fieldVal.length() : pos;
        if (end > start) {
          final int ti = targetTs.nameToIdx.get(fieldVal.substring(start, end));
          if (ti >= 0) {
            ec.srcIdx.add(thisIdx);
            ec.dstIdx.add(ti);
          } else
            unresolvedEdges++;
        }
        start = end + delimLen;
      }
    } else {
      // An absent or empty attribute means "this row has no such reference" and is not an
      // unresolved endpoint. It is the only way to say so: 0 used to double as that marker, which
      // made a vertex whose key really is 0 impossible to point at
      final String key = identity(record, ed.fkAttribute);
      if (key == null)
        return;
      final TypeState targetTs = typeStates.get(ed.targetType);
      final int targetIdx = (ed.byName ? targetTs.nameToIdx : targetTs.idToIdx).get(key);
      if (targetIdx < 0) {
        unresolvedEdges++;
        return;
      }

      if (ed.incoming) {
        ec.srcIdx.add(targetIdx);
        ec.dstIdx.add(thisIdx);
      } else {
        ec.srcIdx.add(thisIdx);
        ec.dstIdx.add(targetIdx);
      }
    }
  }

  /**
   * Reads an identity attribute, reporting an attribute that is absent or empty as {@code null} -
   * "this row carries no such key". The readers disagree on which of the two an empty field is:
   * {@link CsvRowSource} already hands back {@code null}, while {@link JsonlRowSource} and
   * {@link XmlRowSource} hand back the empty string for {@code "id": ""} and {@code id=""}. Left to
   * each reader, an empty id would be a key of its own, and every row carrying one would collide on
   * it - the last silently winning any edge that referenced it.
   */
  private static String identity(final RecordReader record, final String attribute) {
    final String value = record.get(attribute);
    return value == null || value.isEmpty() ? null : value;
  }

  /**
   * Appends one deferred key per value of a delimited field (e.g. {@code "|java|python|"}), all
   * sharing the same source vertex. Splits on the whole delimiter, exactly as the inline walker in
   * {@link #collectEdge} does; a null or empty one never gets here, {@link #validateEdgeTargets}
   * having refused it.
   */
  private static void collectSplitKeys(final String fieldVal, final String delimiter,
                                       final DeferredSelfEdges deferred, final int thisIdx) {
    if (fieldVal.isEmpty())
      return;
    final int delimLen = delimiter.length();
    int start = fieldVal.startsWith(delimiter) ? delimLen : 0;
    int pos;
    while (start < fieldVal.length()) {
      pos = fieldVal.indexOf(delimiter, start);
      final int end = pos == -1 ? fieldVal.length() : pos;
      if (end > start) {
        deferred.srcIdx.add(thisIdx);
        deferred.targetKeys.add(fieldVal.substring(start, end));
      }
      start = end + delimLen;
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Pass 2: Create edges
  // ═══════════════════════════════════════════════════════════════════

  private void flushEdgeType(final EdgeCollector ec) {
    if (ec.srcIdx.size == 0)
      return;
    final long t = System.currentTimeMillis();
    final String edgeType = ec.edgeTypeName;
    final TypeState srcTs = typeStates.get(ec.srcType);
    final TypeState dstTs = typeStates.get(ec.dstType);
    final ProgressLog progress = new ProgressLog(edgeType, "edges");

    // A collected edge type knows its edge count: it touches at most two vertices an edge
    final GraphBatch batch = newEdgeBatch(Math.min(endpointVertices(srcTs, dstTs), 2L * ec.srcIdx.size));
    try (batch) {
      final int[] sSrc = ec.srcIdx.data;
      final int[] sDst = ec.dstIdx.data;
      final int size = ec.srcIdx.size;

      // A vertex-derived edge carries no properties: only an edge source declares any
      for (int i = 0; i < size; i++) {
        batch.newEdgeWithHints(srcTs.rid(sSrc[i]), edgeType, dstTs.rid(sDst[i]), endpointHints(srcTs, sSrc[i], dstTs, sDst[i]));
        if ((i & PROGRESS_ROW_MASK) == 0)
          progress.report(i);
      }
    } finally {
      vertexHeadReads += batch.getVertexHeadReads();
    }
    totalEdges += ec.srcIdx.size;
    LogManager.instance().log(this, Level.INFO, "  %-12s %,8d (%s→%s, %,d ms)",
        edgeType, ec.srcIdx.size, ec.srcType, ec.dstType, System.currentTimeMillis() - t);
  }

  /**
   * Streams an edge-only source straight into a batch of its own: each row is resolved against the
   * identity map of its endpoint types and handed to the batch, which buffers and sorts a bounded
   * window of edges by itself. Nothing the source holds is kept, so the import's memory no longer
   * grows with the edge count (issue #9575). It used to be collected first, 8 bytes an edge before
   * the first one was written, into arrays that cannot hold more than 2^31 entries at all.
   * <p>
   * A row that fails (a value its declared type cannot read) aborts the import as it always did,
   * but the edges of the rows before it are on the disk by then: the batch is closed rather than
   * abandoned on the way out, because abandoning it would leave the edges its earlier commits wrote
   * unreachable from their vertices. The warning logged says how many there are.
   */
  private void processEdgeSource(final EdgeSourceDef esd) throws Exception {
    final long t = System.currentTimeMillis();
    final EdgeSourceConfig cfg = esd.config;
    final String edgeType = cfg.edgeType;
    final TypeState fromTs = typeStates.get(cfg.fromVertexType);
    final TypeState toTs = typeStates.get(cfg.toVertexType);
    final List<PropDef> propDefs = cfg.properties;
    final List<Object> props = new ArrayList<>(propDefs.size() * 2);
    final long[] rows = {0};
    final long[] created = {0};
    final long unresolvedBefore = unresolvedEdges;
    final ProgressLog progress = new ProgressLog(edgeType, "edge rows");

    final long touchable = endpointVertices(fromTs, toTs);
    final GraphBatch batch = newEdgeBatch(limit > 0 ? Math.min(touchable, 2 * limit) : touchable);
    try (batch) {
      esd.source.forEach(record -> {
        if (limit > 0 && rows[0] >= limit)
          return;
        rows[0]++;
        if ((rows[0] & PROGRESS_ROW_MASK) == 0)
          progress.report(rows[0]);

        final int si = fromTs.idToIdx.get(identity(record, cfg.fromAttribute));
        final int di = toTs.idToIdx.get(identity(record, cfg.toAttribute));
        if (si < 0 || di < 0) {
          unresolvedEdges++;
          return;
        }

        props.clear();
        for (final PropDef pd : propDefs) {
          // INTEGER, LONG and DOUBLE always carry a value, 0 for a blank cell, as the typed accessors
          // answer; everything else goes through the reader vertices use, so a spec means the same
          // thing on an edge source as on a vertex, and a blank one sets nothing
          final Object value = switch (pd.type) {
            case INTEGER -> readInt(record, pd);
            case LONG -> readLong(record, pd);
            case DOUBLE -> readDouble(record, pd);
            default -> readProperty(record, pd);
          };
          if (value != null) {
            props.add(pd.name);
            props.add(value);
          }
        }
        final int hints = endpointHints(fromTs, si, toTs, di);
        if (props.isEmpty())
          batch.newEdgeWithHints(fromTs.rid(si), edgeType, toTs.rid(di), hints);
        else
          batch.newEdgeWithHints(fromTs.rid(si), edgeType, toTs.rid(di), hints, props.toArray());
        created[0]++;
      });
    } catch (final Exception | Error e) {
      if (created[0] > 0)
        LogManager.instance().log(this, Level.WARNING,
            "  %-12s failed at row %,d: the import is PARTIAL - the %,d edges of the rows before it were written and connected",
            edgeType, rows[0], created[0]);
      throw e;
    } finally {
      totalEdges += created[0];
      vertexHeadReads += batch.getVertexHeadReads();
    }

    final long unresolved = unresolvedEdges - unresolvedBefore;
    LogManager.instance().log(this, Level.INFO, "  %-12s %,8d (%s→%s, %,d ms)",
        edgeType, created[0], cfg.fromVertexType, cfg.toVertexType, System.currentTimeMillis() - t);
    if (unresolved > 0)
      LogManager.instance().log(this, Level.WARNING,
          "  %-12s %,d rows name an identity no %s vertex carries: those edges were skipped",
          edgeType, unresolved,
          cfg.fromVertexType.equals(cfg.toVertexType) ? cfg.fromVertexType : cfg.fromVertexType + "/" + cfg.toVertexType);
  }

  /**
   * The batch one edge type is written through. {@code maxVertices} bounds how many vertices its
   * edges can touch, which is how many edge-list heads the batch keeps until it closes: the table
   * holding them still grows from small, but its last growth stops at that bound instead of
   * overshooting it by up to half while two tables are alive.
   */
  private GraphBatch newEdgeBatch(final long maxVertices) {
    return database.batch()
        .withBatchSize(500_000)
        .withBidirectional(true)
        .withWAL(false)
        .withParallelFlush(false)
        .withCommitEvery(50_000)
        .withMaxVertices(maxVertices)
        .build();
  }

  /**
   * What the edge batch may skip reading about the two endpoints (issue #9575): every vertex of this import is created
   * without edges, so the first time one is handed to an edge batch in a direction, its edge list in that direction is known
   * to be empty. Each later edge of it, in this batch or another, is left to the batch to find. A vertex is marked when its
   * edge is handed over, not when the batch commits: if that batch fails, the later edges of the vertex go unhinted, which
   * costs a read and never an edge.
   */
  private static int endpointHints(final TypeState srcTs, final int si, final TypeState dstTs, final int di) {
    int hints = 0;
    if (srcTs.firstOutEdge(si))
      hints |= GraphBatch.SOURCE_HAS_NO_OUT_EDGES;
    if (dstTs.firstInEdge(di))
      hints |= GraphBatch.DESTINATION_HAS_NO_IN_EDGES;
    return hints;
  }

  private static long endpointVertices(final TypeState srcTs, final TypeState dstTs) {
    return srcTs == dstTs ? srcTs.count : (long) srcTs.count + dstTs.count;
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Internal helpers
  // ═══════════════════════════════════════════════════════════════════

  /**
   * Key by (edgeType, srcType, dstType) — the same edge type can connect different vertex type pairs
   * (e.g. POSTED: User→Question and POSTED: User→Answer). Only vertex sources collect edges, and
   * theirs carry no properties, so every edge of one triple can share a collector; an edge source is
   * streamed and never gets one.
   * <p>
   * The parts are joined with a pipe, which a schema type name cannot contain, so two different
   * triples cannot collide on one key.
   */
  private EdgeCollector getOrCreateEdgeCollector(final String edgeType, final String srcType, final String dstType) {
    final String key = edgeType + "|" + srcType + "|" + dstType;
    return edgeCollectors.computeIfAbsent(key, k -> new EdgeCollector(edgeType, srcType, dstType));
  }

  private static final DateTimeFormatter DEFAULT_DATETIME_FMT = new DateTimeFormatterBuilder()
      .appendPattern("yyyy-MM-dd HH:mm:ss")
      .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd()
      .toFormatter(Locale.ENGLISH);

  private static Object readProperty(final RecordReader record, final PropDef pd) {
    switch (pd.type) {
    case INTEGER:
      return readInt(record, pd);
    case LONG:
      return readLong(record, pd);
    case DOUBLE:
      return readDouble(record, pd);
    case BOOLEAN:
      // get() returns a String, so there is no format to get wrong: anything but "True" is false
      return "True".equalsIgnoreCase(record.get(pd.attribute));
    case FLOAT_ARRAY:
      try {
        return record.getFloatArray(pd.attribute);
      } catch (final IllegalArgumentException | JSONException e) {
        throw badValue(pd, "a vector", "a numeric array", e);
      }
    case LIST:
      try {
        return record.getList(pd.attribute);
      } catch (final IllegalArgumentException | JSONException e) {
        throw badValue(pd, "a list", "an array", e);
      }
    case DATETIME: {
      final String v = record.get(pd.attribute);
      // Empty means "not set", as it does in the RecordReader defaults above: getInt/getLong/
      // getDouble answer 0 and getFloatArray/getList answer null for an empty value, so a blank
      // cell in an optional datetime column must not abort the import either. null is already this
      // branch's "not set" answer and both call sites drop it, so returning it needs nothing else.
      // A value that is present but not whitespace-free is still a data error: isEmpty(), not
      // isBlank(), is what every accessor above tests (#7265)
      if (v == null || v.isEmpty())
        return null;
      // DateUtils.getFormatter(), not DateTimeFormatter.ofPattern(): the latter binds the JVM default locale, so the
      // same file imported on two machines would parse a textual month/day name differently, or not at all (#7144)
      final DateTimeFormatter fmt = pd.datetimeFormat != null
          ? DateUtils.getFormatter(pd.datetimeFormat)
          : DEFAULT_DATETIME_FMT;
      try {
        // The instant a text with an offset or a zone names is stored as the UTC wall clock, as on every other write path
        // (issues #10498, #10596): parsing straight into a LocalDateTime took the local fields and dropped the offset the pattern
        // had read
        return DateUtils.parseDateTimeWithFormat(v, fmt, null);
      } catch (final DateTimeParseException e) {
        throw badValue(pd, "a datetime", "one", e);
      }
    }
    default:
      return record.get(pd.attribute);
    }
  }

  // The numeric readers return primitives, so an edge source can fill its primitive buffers without
  // boxing every value through readProperty, and still report a bad value the same way.

  private static int readInt(final RecordReader record, final PropDef pd) {
    try {
      return record.getInt(pd.attribute);
    } catch (final IllegalArgumentException | JSONException e) {
      throw badValue(pd, "an integer", "one", e);
    }
  }

  private static long readLong(final RecordReader record, final PropDef pd) {
    try {
      return record.getLong(pd.attribute);
    } catch (final IllegalArgumentException | JSONException e) {
      throw badValue(pd, "a long", "one", e);
    }
  }

  private static double readDouble(final RecordReader record, final PropDef pd) {
    try {
      return record.getDouble(pd.attribute);
    } catch (final IllegalArgumentException | JSONException e) {
      throw badValue(pd, "a double", "one", e);
    }
  }

  /**
   * Names the property and the source attribute, so a bad value in a bulk load says which mapping to
   * look at instead of surfacing as a bare NumberFormatException or JSONException from inside the
   * row loop. Only the exceptions a bad value actually produces are caught at the call sites, so an
   * unrelated bug inside a custom {@link RecordReader} still surfaces as itself.
   */
  private static IllegalArgumentException badValue(final PropDef pd, final String declaredAs, final String expected,
                                                   final Exception cause) {
    return new IllegalArgumentException(
        "Property '" + pd.name + "' is declared as " + declaredAs + " but attribute '" + pd.attribute
            + "' does not hold " + expected + " (" + cause.getMessage() + ")", cause);
  }

  private long countEdgeRefs() {
    long n = 0;
    for (final EdgeCollector ec : edgeCollectors.values())
      n += ec.srcIdx.size;
    return n;
  }

  static long packRID(final RID rid) {
    final int bucketId = rid.getBucketId();
    final long position = rid.getPosition();
    if (bucketId < 0 || bucketId > MAX_PACKED_BUCKET_ID || position < 0 || position > RID_POSITION_MASK)
      throw new IllegalStateException("Vertex " + rid + " is beyond what the import can address: the bucket id must be within 0.."
          + MAX_PACKED_BUCKET_ID + " and the position within 0.." + RID_POSITION_MASK);
    return ((long) bucketId << RID_POSITION_BITS) | position;
  }

  /**
   * The share of {@code elapsedMs} that {@code gcMs} of collection pauses took, in percent, capped at 100: a
   * collector running on several threads can report more pause time than wall clock went by.
   */
  static int gcSharePercent(final long gcMs, final long elapsedMs) {
    if (elapsedMs <= 0 || gcMs <= 0)
      return 0;
    return (int) Math.min(100, gcMs * 100 / elapsedMs);
  }

  /**
   * Milliseconds the JVM has spent in collection pauses since it started. A concurrent collector's own bean ("G1
   * Concurrent GC", "ZGC Cycles", ...) is left out: its time runs alongside the application rather than stopping it.
   */
  static long gcPauseMillis() {
    long total = 0;
    for (final GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
      final String name = gc.getName();
      if (name.contains("Concurrent") || name.contains("Cycles"))
        continue;
      final long time = gc.getCollectionTime();
      if (time > 0)
        total += time;
    }
    return total;
  }

  /**
   * Says how far a pass has got every {@link #PROGRESS_INTERVAL_MS}, and warns when the JVM spends most of that time
   * collecting garbage. A pass over a source of hundreds of millions of rows takes hours, and used to say nothing
   * between its first line and its last: a load running fine and one stuck in a heap too small for it looked the same
   * (issue #9575).
   */
  final class ProgressLog {
    private final String label;
    private final String unit;
    private       long   lastMs;
    private       long   lastCount;
    private       long   lastGcMs;

    ProgressLog(final String label, final String unit) {
      this.label = label;
      this.unit = unit;
      this.lastMs = System.currentTimeMillis();
      this.lastGcMs = gcPauseMillis();
    }

    /** Logs {@code count}, the rows done so far, if the interval has gone by since the last line. */
    void report(final long count) {
      final long now = System.currentTimeMillis();
      final long elapsed = now - lastMs;
      if (elapsed < PROGRESS_INTERVAL_MS)
        return;

      final long gcMs = gcPauseMillis();
      final int gcShare = gcSharePercent(gcMs - lastGcMs, elapsed);
      final Runtime runtime = Runtime.getRuntime();
      final String used = FileUtils.getSizeAsString(runtime.totalMemory() - runtime.freeMemory());
      final String max = FileUtils.getSizeAsString(runtime.maxMemory());

      LogManager.instance().log(GraphImporter.this, Level.INFO, "  %-12s %,d %s so far (%,d/s, heap %s of %s, %d%% of the time in GC)",
          label, count, unit, (count - lastCount) * 1000 / elapsed, used, max, gcShare);
      if (gcShare >= GC_PRESSURE_PERCENT)
        LogManager.instance().log(GraphImporter.this, Level.WARNING,
            "  %-12s the JVM spent %d%% of the last %,d s collecting garbage with %s of %s heap in use: the import is short of "
                + "heap and slows down to a crawl. Restart it with a larger -Xmx, or with a smaller page cache "
                + "(arcadedb.maxPageRAM, %,d MB now)",
            label, gcShare, elapsed / 1000, used, max, database.getConfiguration().getValueAsLong(GlobalConfiguration.MAX_PAGE_RAM));

      lastMs = now;
      lastCount = count;
      lastGcMs = gcMs;
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Internal data structures
  // ═══════════════════════════════════════════════════════════════════

  /**
   * Two places dispatch on this: {@link #readProperty} materializes a value for a vertex, and
   * {@code processEdgeSource} reads INTEGER, LONG and DOUBLE through the typed accessors and
   * everything else through {@code readProperty}. A new type added here needs a case in the first
   * and nothing in the second - its default branch already carries it.
   */
  enum PropType {STRING, INTEGER, LONG, DOUBLE, BOOLEAN, DATETIME, FLOAT_ARRAY, LIST}

  static class PropDef {
    final String   name, attribute;
    final PropType type;
    final String   datetimeFormat;

    PropDef(final String name, final String attr, final PropType type) {
      this(name, attr, type, null);
    }

    PropDef(final String name, final String attr, final PropType type, final String datetimeFormat) {
      this.name = name;
      this.attribute = attr;
      this.type = type;
      this.datetimeFormat = datetimeFormat;
    }
  }

  static class EdgeDef {
    final String  fkAttribute, edgeType, targetType;
    final boolean incoming, isSplit, byName;
    final String  delimiter;

    EdgeDef(final String fk, final String et, final String tt, final boolean in, final boolean split,
            final String delim) {
      this(fk, et, tt, in, split, delim, false);
    }

    EdgeDef(final String fk, final String et, final String tt, final boolean in, final boolean split,
            final String delim, final boolean byName) {
      this.fkAttribute = fk;
      this.edgeType = et;
      this.targetType = tt;
      this.incoming = in;
      this.isSplit = split;
      this.delimiter = delim;
      this.byName = byName;
    }
  }

  static class VertexSourceDef {
    final String       typeName;
    final RecordSource source;
    final VertexConfig config;

    VertexSourceDef(final String tn, final RecordSource s, final VertexConfig c) {
      this.typeName = tn;
      this.source = s;
      this.config = c;
    }
  }

  static class EdgeSourceDef {
    final String           edgeType;
    final RecordSource     source;
    final EdgeSourceConfig config;

    EdgeSourceDef(final String et, final RecordSource s, final EdgeSourceConfig c) {
      this.edgeType = et;
      this.source = s;
      this.config = c;
    }
  }

  static class TypeState {
    IdIndex idToIdx   = new IdIndex();
    IdIndex nameToIdx = new IdIndex();
    // The RID of the vertex at each index, packed by packRID(): one long a vertex instead of an int
    // bucket and a long position kept apart (issue #9575). The list's backing array, never trimmed:
    // its length is a capacity and says nothing, only the first `count` entries are vertices
    long[]  rids;
    int     count;

    // Issue #9575: the vertices already handed to an edge batch, one bit each per direction, allocated by the first edge.
    // Read and written only by the importer's thread, which hands every edge over (a batch's parallel flush, if any, runs
    // after the hints are taken). Sized with an unsigned shift, so a count up to Integer.MAX_VALUE cannot overflow it
    long[]  outEdgesGiven;
    long[]  inEdgesGiven;

    RID rid(final int idx) {
      final long packed = rids[idx];
      return new RID((int) (packed >>> RID_POSITION_BITS), packed & RID_POSITION_MASK);
    }

    /** Whether this is the first outgoing edge of the vertex at {@code idx} handed to an edge batch, marking it handed. */
    boolean firstOutEdge(final int idx) {
      if (outEdgesGiven == null)
        outEdgesGiven = new long[(count + 63) >>> 6];
      return claim(outEdgesGiven, idx);
    }

    /** Whether this is the first incoming edge of the vertex at {@code idx} handed to an edge batch, marking it handed. */
    boolean firstInEdge(final int idx) {
      if (inEdgesGiven == null)
        inEdgesGiven = new long[(count + 63) >>> 6];
      return claim(inEdgesGiven, idx);
    }

    private static boolean claim(final long[] bits, final int idx) {
      final int word = idx >>> 6;
      if (word >= bits.length)
        // not a vertex this import counted: nothing is known about it
        return false;
      final long mask = 1L << idx;
      if ((bits[word] & mask) != 0)
        return false;
      bits[word] |= mask;
      return true;
    }
  }

  /**
   * The edges a vertex source declares (a foreign key or a split field of its rows), as pairs of
   * vertex indexes, held until every vertex they can point at exists.
   */
  static class EdgeCollector {
    final String edgeTypeName, srcType, dstType;
    final IntList srcIdx = new IntList(BUFFER_INITIAL_CAPACITY);
    final IntList dstIdx = new IntList(BUFFER_INITIAL_CAPACITY);

    EdgeCollector(final String edgeTypeName, final String src, final String dst) {
      this.edgeTypeName = edgeTypeName;
      this.srcType = src;
      this.dstType = dst;
    }
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Primitive collections (zero boxing, minimal GC)
  // ═══════════════════════════════════════════════════════════════════

  /**
   * Reads {@code text} as the canonical decimal form of a {@code long}, returning {@link #NOT_CANONICAL_LONG} when it
   * is not one: {@code "007"} and {@code "7"} are two different identities, so only the form {@code Long.toString}
   * would produce becomes a number. The grammar is {@link CanonicalNumber}'s, shared with the schema analysis of the
   * other importers.
   */
  static long canonicalLong(final String text) {
    return CanonicalNumber.parseLong(text);
  }

  /**
   * Maps a vertex identity, as the source spelled it, to the vertex's index within its type.
   * <p>
   * Behaves exactly like a {@code Map<String, Integer>} - two keys are the same identity when their
   * text is the same - but stores a key that is the canonical decimal form of a {@code long}
   * unboxed, which is what almost every real import consists of. The numeric side starts as an
   * {@code int} map and widens to a {@code long} one only when a key that does not fit arrives, so
   * an import whose keys fit in an {@code int} pays exactly what it paid before; a textual key
   * lands in a {@link HashMap} that is not allocated at all until one appears.
   */
  static final class IdIndex {
    /**
     * {@link IntIntMap} reserves {@code Integer.MIN_VALUE} to mark an empty slot, so that one value
     * goes to the {@code long} map instead of being stored as an {@code int}.
     */
    private static final int INT_KEY_MIN = Integer.MIN_VALUE + 1;

    private IntIntMap            intKeys;
    private LongIntMap           longKeys;
    private Map<String, Integer> textKeys;

    void put(final String key, final int idx) {
      if (key == null || key.isEmpty())
        return;
      final long numeric = canonicalLong(key);
      if (numeric == NOT_CANONICAL_LONG) {
        if (textKeys == null)
          textKeys = new HashMap<>();
        textKeys.put(key, idx);
      } else
        putNumeric(numeric, idx);
    }

    /**
     * @return the vertex index, or -1 when the key is null or empty (the row carries no such
     * reference) or no vertex was registered under it
     */
    int get(final String key) {
      if (key == null || key.isEmpty())
        return -1;
      final long numeric = canonicalLong(key);
      if (numeric != NOT_CANONICAL_LONG)
        return getNumeric(numeric);
      return textKeys == null ? -1 : textKeys.getOrDefault(key, -1);
    }

    int getNumeric(final long key) {
      if (longKeys != null)
        return longKeys.get(key, -1);
      if (intKeys == null || key < INT_KEY_MIN || key > Integer.MAX_VALUE)
        return -1;
      return intKeys.get((int) key, -1);
    }

    private void putNumeric(final long key, final int idx) {
      if (longKeys == null && key >= INT_KEY_MIN && key <= Integer.MAX_VALUE) {
        if (intKeys == null)
          // Sized like the edge buffers rather than for a large import: the map grows by half,
          // so a big source reaches its size in a handful of rehashes, while a schema with many
          // small types no longer pays a multi-megabyte table per type for a few hundred keys
          intKeys = new IntIntMap(BUFFER_INITIAL_CAPACITY);
        intKeys.put((int) key, idx);
        return;
      }
      if (longKeys == null)
        widenToLongKeys();
      longKeys.put(key, idx);
    }

    /** One-shot, on the first key outside the {@code int} range: rehashes what is already there. */
    private void widenToLongKeys() {
      longKeys = new LongIntMap(intKeys == null ? BUFFER_INITIAL_CAPACITY : intKeys.size());
      if (intKeys != null) {
        intKeys.copyInto(longKeys);
        intKeys = null;
      }
    }
  }

  /**
   * Target keys of self-referencing edges, held until the source has been read to the end because
   * the row they point at may still be ahead. The source index is already final and stays an
   * {@code int}; only the key has to survive the pass.
   */
  static final class DeferredSelfEdges {
    final IntList srcIdx     = new IntList(BUFFER_INITIAL_CAPACITY);
    final KeyList targetKeys = new KeyList(BUFFER_INITIAL_CAPACITY);

    /**
     * Resolves every buffered key against {@code index} and appends the edges to {@code ec}.
     *
     * @return how many keys matched no vertex
     */
    int resolveInto(final IdIndex index, final EdgeCollector ec, final boolean incoming) {
      int unresolved = 0;
      int textPos = 0;
      for (int i = 0; i < srcIdx.size; i++) {
        final long numeric = targetKeys.keys.data[i];
        final int di = numeric == NOT_CANONICAL_LONG ?
            index.get(targetKeys.text.get(textPos++)) :
            index.getNumeric(numeric);
        if (di < 0) {
          unresolved++;
          continue;
        }
        if (incoming) {
          ec.srcIdx.add(di);
          ec.dstIdx.add(srcIdx.data[i]);
        } else {
          ec.srcIdx.add(srcIdx.data[i]);
          ec.dstIdx.add(di);
        }
      }
      return unresolved;
    }
  }

  /**
   * An append-only list of identity keys that keeps the canonical numeric ones in a primitive
   * array and boxes only the rest. A textual key is marked in place with
   * {@link #NOT_CANONICAL_LONG} and appended to {@link #text}, which stays null while there is
   * none: replaying the list is a single forward walk, so the two run in step without a per-entry
   * back-reference.
   */
  static final class KeyList {
    final LongList     keys;
    List<String>       text;

    KeyList(final int cap) {
      keys = new LongList(cap);
    }

    void add(final String key) {
      final long numeric = canonicalLong(key);
      if (numeric == NOT_CANONICAL_LONG) {
        if (text == null)
          text = new ArrayList<>();
        text.add(key);
      }
      keys.add(numeric);
    }
  }

  /**
   * Open-addressing long→int hash map, the widened twin of {@link IntIntMap}.
   * <p>
   * The table can be any size and grows by half (issue #9575). A power-of-two table doubles, so a
   * load that lands just above a power of two pays for almost twice the slots it needs: 209M keys
   * took 2^29 slots, 6.4 GB, and 9.6 GB while the old table was being copied.
   */
  static final class LongIntMap {
    private static final long   EMPTY = Long.MIN_VALUE;
    private              long[] keys;
    private              int[]  values;
    private int capacity;
    private int size;
    private int threshold;

    LongIntMap(final int expected) {
      allocate(initialCapacity(expected));
    }

    private void allocate(final int cap) {
      capacity = cap;
      threshold = thresholdOf(cap);
      keys = new long[cap];
      values = new int[cap];
      Arrays.fill(keys, EMPTY);
    }

    void put(final long key, final int value) {
      if (size >= threshold)
        resize();
      int i = hash(key);
      while (keys[i] != EMPTY && keys[i] != key)
        if (++i == capacity)
          i = 0;
      if (keys[i] == EMPTY)
        size++;
      keys[i] = key;
      values[i] = value;
    }

    int get(final long key, final int def) {
      int i = hash(key);
      while (keys[i] != EMPTY) {
        if (keys[i] == key)
          return values[i];
        if (++i == capacity)
          i = 0;
      }
      return def;
    }

    int capacity() {
      return capacity;
    }

    /**
     * Fibonacci hashing: the high 32 bits of the product, which every bit of the key influences,
     * scaled onto the table by a multiply-shift. Any lower window is a trap, because a key can zero
     * it. Masking the low bits of {@code key * odd} makes the slot a function of the key's low bits
     * alone, and a key with 45 trailing zeros zeroes bits 32 through 44 of the product, sending every
     * such key to slot 0. Ids allocated in blocks or carrying a fixed stride are ordinary, and either
     * way the map degrades to a linear scan.
     */
    int hash(final long key) {
      return (int) ((((key * 0x9E3779B97F4A7C15L) >>> 32) * capacity) >>> 32);
    }

    private void resize() {
      final long[] ok = keys;
      final int[] ov = values;
      allocate(grownTableCapacity(capacity));
      for (int i = 0; i < ok.length; i++)
        if (ok[i] != EMPTY) {
          int j = hash(ok[i]);
          while (keys[j] != EMPTY)
            if (++j == capacity)
              j = 0;
          keys[j] = ok[i];
          values[j] = ov[i];
        }
    }
  }

  /**
   * Open-addressing int→int hash map with Fibonacci hashing, on a table of any size that grows by
   * half, like {@link LongIntMap}.
   */
  static final class IntIntMap {
    // see LongIntMap.hash(): the same scramble, and the same reason for taking the high bits
    private static final int   EMPTY = Integer.MIN_VALUE;
    private              int[] keys;
    private              int[] values;
    private int capacity;
    private int size;
    private int threshold;

    IntIntMap(final int expected) {
      allocate(initialCapacity(expected));
    }

    private void allocate(final int cap) {
      capacity = cap;
      threshold = thresholdOf(cap);
      keys = new int[cap];
      values = new int[cap];
      Arrays.fill(keys, EMPTY);
    }

    int hash(final int key) {
      return (int) ((((key * 0x9E3779B97F4A7C15L) >>> 32) * capacity) >>> 32);
    }

    int size() {
      return size;
    }

    int capacity() {
      return capacity;
    }

    /** Rehashes every entry into {@code target}, for {@link IdIndex}'s one-shot widening. */
    void copyInto(final LongIntMap target) {
      for (int i = 0; i < keys.length; i++)
        if (keys[i] != EMPTY)
          target.put(keys[i], values[i]);
    }

    void put(final int key, final int value) {
      if (size >= threshold)
        resize();
      int i = hash(key);
      while (keys[i] != EMPTY && keys[i] != key)
        if (++i == capacity)
          i = 0;
      if (keys[i] == EMPTY)
        size++;
      keys[i] = key;
      values[i] = value;
    }

    int get(final int key, final int def) {
      int i = hash(key);
      while (keys[i] != EMPTY) {
        if (keys[i] == key)
          return values[i];
        if (++i == capacity)
          i = 0;
      }
      return def;
    }

    private void resize() {
      final int[] ok = keys, ov = values;
      allocate(grownTableCapacity(capacity));
      for (int i = 0; i < ok.length; i++)
        if (ok[i] != EMPTY) {
          int j = hash(ok[i]);
          while (keys[j] != EMPTY)
            if (++j == capacity)
              j = 0;
          keys[j] = ok[i];
          values[j] = ov[i];
        }
    }
  }

  private static int initialCapacity(final int expected) {
    return (int) Math.min(MAX_ARRAY_LENGTH, Math.max(16L, (long) (expected / MAX_TABLE_LOAD) + 1));
  }

  private static int thresholdOf(final int capacity) {
    return (int) (capacity * MAX_TABLE_LOAD);
  }

  /** Half as much again, which brings the load down to just under 0.47 after a resize. */
  static int grownTableCapacity(final int capacity) {
    if (capacity >= MAX_ARRAY_LENGTH)
      throw new IllegalStateException("The import cannot map more than " + thresholdOf(MAX_ARRAY_LENGTH) + " identities of one vertex type");
    return (int) Math.min(MAX_ARRAY_LENGTH, (long) capacity + (capacity >> 1) + 1);
  }

  /**
   * Initial capacity of an {@link EdgeCollector}'s buffers, and of the identity maps. A schema with
   * many small types holds several sets of these. Every list here grows by half: a large source
   * reaches its size in a few dozen copies, and a small one no longer sits on a buffer it will never
   * fill.
   */
  static final int BUFFER_INITIAL_CAPACITY = 4_096;

  /**
   * The capacity a full list grows to: half as much again, not twice as much. On the lists that grow
   * with the vertex count that is the difference between 1.6 GB and 3.2 GB of capacity for 200M
   * vertices, most of it never used (issue #9575). Past {@link #MAX_ARRAY_LENGTH} there is nowhere to
   * grow, and saying so beats the {@code NegativeArraySizeException} that doubling a length past
   * {@code 2^30} used to end the import with.
   */
  static int grownCapacity(final int length) {
    if (length >= MAX_ARRAY_LENGTH)
      throw new IllegalStateException("The import cannot hold more than " + MAX_ARRAY_LENGTH
          + " vertices of one type, or edges of one type declared by vertex sources: declare that many edges in an edge source, "
          + "which is streamed rather than held");
    return (int) Math.min(MAX_ARRAY_LENGTH, (long) length + (length >> 1) + 16);
  }

  /**
   * Growable int array.
   */
  static final class IntList {
    int[] data;
    int   size;

    IntList(final int cap) {
      data = new int[cap];
    }

    void add(final int v) {
      if (size == data.length)
        data = Arrays.copyOf(data, grownCapacity(size));
      data[size++] = v;
    }
  }

  /**
   * Growable long array.
   */
  static final class LongList {
    long[] data;
    int    size;

    LongList(final int cap) {
      data = new long[cap];
    }

    void add(final long v) {
      if (size == data.length)
        data = Arrays.copyOf(data, grownCapacity(size));
      data[size++] = v;
    }
  }
}
