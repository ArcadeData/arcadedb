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
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.DocumentValidator.ReadonlyDeferral;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.EmbeddedModifierProperty;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.CompressedRID2RIDIndex;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.query.StatementLengthLimit;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.parser.BaseExpression;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalEdgeType;
import com.arcadedb.schema.LocalProperty;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;

import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPInputStream;

import static com.arcadedb.schema.Property.RID_PROPERTY;
import static com.google.gson.stream.JsonToken.BEGIN_OBJECT;
import static com.google.gson.stream.JsonToken.END_ARRAY;
import static com.google.gson.stream.JsonToken.END_OBJECT;
import static com.google.gson.stream.JsonToken.NULL;
import static com.google.gson.stream.JsonToken.NUMBER;

/**
 * Importer from OrientDB. OrientDB is a registered mark of SAP.
 *
 * @author Luca Garulli
 */
public class OrientDBImporter {
  /**
   * Per-record attribute the OrientDB exporter uses to carry the field types that cannot be inferred from the JSON
   * literal alone (e.g. `salary=f,total=l`). The exporter emits it last, which is why the numbers cannot be typed as
   * they are read; the resolution below runs once the object is closed, so it does not depend on that position.
   */
  private static final String                     FIELD_TYPES_ATTRIBUTE           = "@fieldTypes";
  private static final int                        CONCURRENT_MAX_RETRY            = 3;
  /**
   * The most entries the RID map is sized for. The expected counts are a sizing hint (the map grows past it), and the map allocates
   * ten bytes for each expected vertex and each expected edge in one int-sized buffer: the two together must stay below 2^31.
   */
  static final int                                MAX_EXPECTED_INDEX_ENTRIES      = Integer.MAX_VALUE / 20;
  private final        File                       file;
  private final        Map<String, OrientDBClass> classes                         = new LinkedHashMap<>();
  private final        Map<String, Long>          totalRecordByType               = new HashMap<>();
  private final        Set<String>                excludeClasses                  = Set.of("OUser", "ORole",
      "OSchedule",
      "OSequence", "OTriggered", "OSecurityPolicy",
      "ORestricted", "OIdentity", "OFunction", "_studio");
  private final        Set<String>                edgeClasses                     = new HashSet<>();
  // ORIENTDB BUCKETS OF THE EDGE CLASSES, AND THE EDGES OF THE EXPORT A LINK POINTS TO: ONLY THESE EDGES GET THEIR NEW RID MAPPED
  private final        BitSet                     edgeBuckets                     = new BitSet();
  private final        Set<RID>                   linkedEdges                     = new HashSet<>();
  private final        List<Map<String, Object>>  parsedUsers                     = new ArrayList<>();
  private              CompressedRID2RIDIndex     compressedRecordsRidMap;
  private final        Set<RID>                   documentsWithLinksToUpdate      = new HashSet<>();
  private final        Map<String, AtomicLong>    totalEdgesByVertexType          = new HashMap<>();
  private final        ImporterSettings           settings;
  private              List<Map<String, Object>>  parsedIndexes;
  private final        ConsoleLogger              logger;
  private              String                     databasePath;
  // WHETHER createDatabase() OPENED OR CREATED THE DATABASE, AS OPPOSED TO THE CALLER HAVING PASSED ONE IN
  private              boolean                    ownsDatabase = false;
  private              String                     inputFile;
  private              String                     databaseName;
  private              boolean                    createSecurityFiles             = false;
  private              boolean                    overwriteDatabase               = false;
  private              long                       totalAttributesParsed           = 0L;
  private              long                       errors                          = 0L;
  private              long                       warnings                        = 0L;
  private              DatabaseFactory            factory;
  private              Database                   database;
  private              int                        batchSize                       = 10_000;
  private              Phase                      phase                           = Phase.OFF; // phase1 = create DB
  // and cache edges in RAM, phase2 = create vertices and edges
  private              long                       skippedRecordBecauseNullKey     = 0L;
  private              long                       skippedEdgeBecauseMissingVertex = 0l;
  private              long                       beginTime;
  private              long                       beginTimeRecordsCreation;
  private              long                       beginTimeEdgeCreation;
  private              JsonReader                 reader;
  private              boolean                    error                           = false;
  private              ImporterContext            context                         = new ImporterContext();
  /**
   * Whether this run owns the transaction it writes records and edges into, as opposed to a caller-owned one
   * predating the import - and so whether {@link #parseRecords()} may commit its batches piecemeal and
   * {@link #updateDocumentLinks()} may commit and roll back its own transaction. Computed once, at the top of
   * {@link #run()}, the same way every row loop elsewhere in the importer tree reads
   * {@link ImporterContext#importOwnsTransaction} - before either method might begin a transaction of its own
   * (issue #8073).
   * <p>
   * Defaults to {@code true} - own the transaction, today's behaviour - rather than to the {@code boolean} default
   * of {@code false}: a caller that invokes {@link #parseRecords()} or {@link #updateDocumentLinks()} directly,
   * without going through {@link #run()}, gets the same "I own this" behaviour {@link ImporterContext#importOwnsTransaction}
   * would answer for a fresh {@link ImporterContext} in any case, since {@link ImporterContext#callerTransactionActiveOnEntry}
   * itself defaults to {@code false}.
   * <p>
   * On the caller-owned path, {@link #parseRecords()} calls {@code executeBatch()} directly rather than through
   * {@code database.transaction(..., false, CONCURRENT_MAX_RETRY)} (issue #8073, {@code #8116} review round 2):
   * joining via that wrapper would let its generic-exception handler roll back the caller's transaction on a batch
   * failure. The trade-off is that {@code CONCURRENT_MAX_RETRY}'s automatic retry on
   * {@code NeedRetryException}/{@code DuplicatedKeyException} is lost on this path - a transient conflict that the
   * default path retries transparently instead propagates straight to the caller.
   */
  private              boolean                    ownsTransaction                 = true;

  private enum Phase {OFF, ANALYZE, CREATE_SCHEMA, CREATE_RECORDS, CREATE_EDGES}

  private static class OrientDBProperty {
    String              type;
    String              ofType;
    Boolean             readOnly;
    Boolean             mandatory;
    Boolean             notNull;
    Object              defaultValue;
    Object              min;
    Object              max;
    String              regexp;
    Map<String, Object> customFields;
  }

  private static class OrientDBClass {
    String                        name;
    List<String>                  superClasses = new ArrayList<>();
    List<Integer>                 clusterIds   = new ArrayList<>();
    Map<String, OrientDBProperty> properties   = new LinkedHashMap<>();
  }

  public OrientDBImporter(final String[] args) {
    this.settings = new ImporterSettings();

    String state = null;
    for (final String arg : args) {
      if ("-?".equals(arg))
        printHelp();
      else if ("-d".equals(arg))
        state = "databasePath";
      else if ("-i".equals(arg))
        state = "inputFile";
      else if ("-s".equals(arg))
        createSecurityFiles = true;
      else if ("-o".equals(arg))
        overwriteDatabase = true;
      else if ("-b".equals(arg))
        state = "batchSize";
      else if ("-v".equals(arg))
        state = "verboseLevel";
      else if (state != null) {
        switch (state) {
          case "databasePath" -> databasePath = arg;
          case "inputFile" -> inputFile = arg;
          case "batchSize" -> batchSize = Integer.parseInt(arg);
          case "verboseLevel" -> settings.verboseLevel = Integer.parseInt(arg);
        }
      }
    }

    logger = new ConsoleLogger(settings.verboseLevel);

    printHeader();

    if (inputFile == null)
      syntaxError("Missing input file. Use -f <file-path>");

    file = new File(inputFile);
  }

  public OrientDBImporter(final DatabaseInternal database, final ImporterSettings settings) throws ClassNotFoundException {
    this.settings = settings;
    this.database = database;
    this.databasePath = database.getDatabasePath();
    this.batchSize = settings.commitEvery;
    this.file = null;
    this.logger = new ConsoleLogger(settings.verboseLevel);
  }

  public static void main(final String[] args) throws Exception {
    new OrientDBImporter(args).run();
  }

  public InputStream openInputStream() throws IOException {
    return new GZIPInputStream(new FileInputStream(file));
  }

  /**
   * An expected count as the size the RID map takes. A plain {@code (int)} cast wrapped a count past 2^31 into a wrong, possibly
   * negative, size (issue #15123).
   */
  static int expectedIndexEntries(final long expected) {
    return (int) Math.min(expected, MAX_EXPECTED_INDEX_ENTRIES);
  }

  public Database run() throws IOException, ClassNotFoundException {
    try {
      return runImport();
    } catch (final Throwable failure) {
      // THE DATABASE THIS IMPORTER CREATED (createDatabase()) IS HANDED TO THE CALLER ONLY BY A RUN THAT RETURNS: AFTER A FAILURE THE
      // CALLER HAS NO REFERENCE TO IT, SO IT STAYED OPEN AND THE SAME PATH COULD NOT BE OPENED AGAIN IN THIS JVM ("Found active
      // instance of database ... already in use"). A DATABASE THE CALLER PASSED IN IS THE CALLER'S TO CLOSE
      if (ownsDatabase && database != null && database.isOpen()) {
        // EACH STEP ON ITS OWN, SO A ROLLBACK THAT FAILS (IT RELOADS THE SCHEMA) STILL LEAVES THE DATABASE CLOSED
        try {
          if (database.isTransactionActive())
            database.rollback();
        } catch (final Exception rollbackFailure) {
          failure.addSuppressed(rollbackFailure);
        }
        try {
          database.close();
        } catch (final Exception closeFailure) {
          failure.addSuppressed(closeFailure);
        }
      }
      throw failure;
    }
  }

  private Database runImport() throws IOException, ClassNotFoundException {
    if (file != null && !file.exists()) {
      error = true;
      throw new IllegalArgumentException("File '" + inputFile + "' not found");
    }

    final String from = inputFile != null ? "'" + inputFile + "'" : "stream";

    if (databasePath == null)
      logger.logLine(1, "Checking OrientDB database from %s...", from);
    else {
      logger.logLine(1, "Importing OrientDB database from %s to '%s'", from, databasePath);

      if (!createDatabase())
        return null;
    }

    beginTime = System.currentTimeMillis();

    ownsTransaction = context.importOwnsTransaction(database);

    if (settings.expectedVertices < 1) {
      // COUNT RECORDS FIRST
      phase = Phase.ANALYZE;

      // PARSE THE FILE THE 1ST TIME TO CREATE THE SCHEMA AND CACHE EDGES IN RAM
      logger.logLine(1, """
          No `expectedVertex` setting specified: parsing the file to count the total documents and \
          vertex""");
      parseInputFile();
      settings.expectedVertices = context.parsedDocumentAndVertices.get();

      if (settings.expectedVertices < 1) {
        // USE THE DEFAULT
        settings.expectedVertices = 500_000;
        logger.logLine(1, "Cannot find any documents or vertices");
      }
    }

    this.compressedRecordsRidMap = new CompressedRID2RIDIndex(database, expectedIndexEntries(settings.expectedVertices),
        expectedIndexEntries(settings.expectedEdges));

    phase = Phase.CREATE_SCHEMA;
    totalAttributesParsed = 0L;

    // PARSE THE FILE THE 1ST TIME TO CREATE THE SCHEMA AND CACHE EDGES IN RAM
    logger.logLine(1, "Creation of the schema: types, properties and indexes");
    parseInputFile();

    phase = Phase.CREATE_EDGES;

    // PARSE THE FILE AGAIN TO CREATE RECORDS AND EDGES
    logger.logLine(1, "Creation of edges started: creating edges between vertices");
    beginTimeEdgeCreation = System.currentTimeMillis();
    parseInputFile();

    createIndexes();

    if (database.getSchema().existsType("V") && database.countType("V", false) == 0) {
      logger.logLine(2, "Dropping empty 'V' base vertex type (in OrientDB all the vertices have their own class");
      database.getSchema().dropType("V");
    }

    if (database.getSchema().existsType("E") && database.countType("E", false) == 0) {
      logger.logLine(2, "Dropping empty 'E' base edge type (in OrientDB all the edges have their own class");
      database.getSchema().dropType("E");
    }

    final long elapsed = (System.currentTimeMillis() - beginTime) / 1000;

    long totalRecords = 0L;
    for (Long t : totalRecordByType.values())
      totalRecords += t;

    logger.logLine(1,
        "***************************************************************************************************");
    logger.logLine(1, "Import of OrientDB database completed %s in %,d secs with %,d errors and %,d warnings.",
        errors == 0 ? "SUCCESSFULLY" : "WITH ERRORS", elapsed, errors, warnings);
    logger.logLine(1, "\nSUMMARY\n");
    logger.logLine(1, "- Records..................................: %,d", totalRecords);
    for (final Map.Entry<String, OrientDBClass> entry : classes.entrySet()) {
      final String className = entry.getKey();
      final Long recordsByClass = totalRecordByType.get(className);
      final long entries = recordsByClass != null ? recordsByClass : 0L;
      String additional = "";

      if (excludeClasses.contains(className))
        additional = " (excluded)";

      logger.logLine(1, "-- %-40s: %,d %s", className, entries, additional);
    }
    logger.logLine(1, "- Total attributes.........................: %,d", totalAttributesParsed);
    logger.logLine(1,
        "***************************************************************************************************");
    logger.logLine(1, "");
    logger.logLine(1, "NOTES:");

    if (createSecurityFiles) {
      writeSecurityFiles();
      logger.logLine(1,
          """
          - generated file server-users.jsonl to copy under ArcadeDB server 'config' directory. If the server \
          already contains users, instead of replacing it, you can append the content""");
    } else
      logger.logLine(1,
          """
          - users stored in OUser class will not be imported because ArcadeDB has users only at server level. If you\
           want to import such users into ArcadeDB server configuration, please run the importer with the option\
           -s <securityFileDirectory>""");

    if (database != null)
      logger.logLine(1, "- you can find your new ArcadeDB database in '" + database.getDatabasePath() + "'");

    return database;
  }

  private boolean createDatabase() {
    if (database == null) {
      // EVERY DATABASE THIS BRANCH OPENS OR CREATES IS THE IMPORTER'S, INCLUDING THE ONE IT OPENS TO DROP: A FAILED drop() LEFT IT OPEN
      ownsDatabase = true;
      factory = new DatabaseFactory(databasePath);
      if (factory.exists()) {
        if (!overwriteDatabase) {
          logger.errorLine("Database already exists on path '%s'", databasePath);
          ++errors;
          return false;
        } else {
          database = factory.open();
          logger.errorLine("Found existent database at '%s', dropping it and recreate a new one", databasePath);
          database.drop();
        }
      }

      // CREATE THE DATABASE
      database = factory.create();
    }
    return true;
  }

  public boolean isError() {
    return error;
  }

  public ImporterContext getContext() {
    return context;
  }

  public OrientDBImporter setContext(final ImporterContext context) {
    this.context = context;
    return this;
  }

  private void parseInputFile() throws IOException {
    // EACH PASS CLOSES THE STREAM IT OPENED: THE FILE IS READ UP TO THREE TIMES IN ONE RUN, AND EVERY PASS LEFT ITS OWN OPEN
    // (ISSUE #10772)
    try (final JsonReader passReader = new JsonReader(new InputStreamReader(openInputStream(), DatabaseFactory.getDefaultCharset()))) {
      reader = passReader;
      reader.setLenient(true);
      reader.beginObject();

      while (reader.hasNext()) {
        switch (reader.nextName()) {
          case "info":
            parseDatabaseInfo();
            break;

          case "clusters":
            parseClusters();
            break;

          case "schema":
            parseSchema();
            break;

          case "records":
            parseRecords();
            break;

          default:
            try {
              reader.skipValue();
            } catch (final EOFException e) {
              return;
            }
        }
      }
      reader.endObject();
    }
  }

  private void writeSecurityFiles() throws IOException {
    final File securityFile = new File("./server-users.jsonl");

    final StringBuilder buffer = new StringBuilder();

    for (final Map<String, Object> u : parsedUsers) {
      final JSONObject user = new JSONObject();

      user.put("name", u.get("name"));
      user.put("password", u.get("password"));
      user.put("databases", new JSONArray(new String[]{databaseName}));

      buffer.append(user).append("\n");
    }

    FileUtils.writeFile(securityFile, buffer.toString());
  }

  private void parseRecords() throws IOException {
    reader.beginArray();

    final AtomicLong processedItems = new AtomicLong();
    // THE COUNTER MEANS TWO THINGS: THE RECORD PASS COUNTS THE EDGE RECORDS IT LEAVES FOR THE EDGE PASS (createRecords()), THE
    // EDGE PASS COUNTS THE EDGES IT DROPS FOR A MISSING VERTEX (createEdges()). THE RESET HERE IS WHAT MAKES THE REPORT CARRY
    // THE SECOND ONLY (ISSUE #12047)
    context.skippedEdges.set(0);
    // Kept even though Importer.loadFromSource() now zeroes this counter on entry to every phase (issue #7342):
    // this importer is also a standalone CLI of its own (see main()), and that entry point never goes through
    // loadFromSource(). Redundant on the OrientDBImporterFormat route, load-bearing on the other one.
    context.parsed.set(0);

    final List<Map<String, Object>> batch = new ArrayList<>(batchSize);

    // Whether this call pushed a transaction of its own because none was active despite ownsTransaction answering
    // false - the same invariant-violation fallback Neo4jImporter.parseVertices()/
    // OrientDBImporter.updateDocumentLinks()/RDFImporterFormat.load() all have. Checked per batch rather than
    // once up front: ownsTransaction is read once at the top of run(), before ANALYZE/CREATE_SCHEMA/CREATE_EDGES
    // all run, leaving a real window for a caller's transaction to be resolved out from under this call before
    // parseRecords() itself gets here. Once pushed, every later batch in this call reuses the same transaction
    // (no periodic commit - this path exists only to keep the rare, invariant-violation case correct, not fast).
    // Resolved through ImporterTransactions, the protocol every importer row loop shares (issue #11271).
    final boolean[] pushedTransaction = { false };
    final TransactionContext[] ownTx = { null };

    try {
      while (reader.peek() == BEGIN_OBJECT) {
        // Fewer records than the batch size when they are large: the batch is one transaction
        final long maxBytes = ImporterTransactions.maxCollectedBytes();
        long bytes = 0L;
        for (int i = 0; i < batchSize && bytes < maxBytes && reader.peek() == BEGIN_OBJECT; i++) {
          final Map<String, Object> attributes = parseRecord(reader, false);
          batch.add(attributes);
          bytes += HeapEstimator.estimate(attributes);
          context.parsed.incrementAndGet();

          if (reader.peek() == NULL)
            // FIX A BUG ON ORIENTDB EXPORTER WHEN GENERATE AN EMPTY RECORD
            reader.skipValue();
        }

        // Only wrapped in database.transaction() when this run owns the transaction: a fresh nested transaction per
        // batch, committed as soon as the batch is written, retried on a retryable failure. When a caller-owned
        // transaction predates the import, executeBatch() is called directly instead of joining it through
        // database.transaction(joinCurrentTx=true): that wrapper's generic-Throwable handler rolls back whatever
        // transaction is active without checking which one it is, so joining would let a batch failure roll back
        // work the caller did before the import ever started. Calling it directly leaves the caller's transaction
        // exactly as the caller left it - to commit, retry or roll back on their own terms (issue #8073).
        if (ownsTransaction) {
          database.transaction(() -> {
            try {
              executeBatch(processedItems, batch);
            } catch (IOException e) {
              throw new ImportException("Error on importing batch of records", e);
            }
          }, false, CONCURRENT_MAX_RETRY);
        } else {
          if (!pushedTransaction[0] && !database.isTransactionActive()) {
            logger.errorLine(
                "- WARNING: importOwnsTransaction() answered false but no transaction was active on entry to "
                    + "parseRecords(): the invariant it documents did not hold. Proceeding as if this import owns "
                    + "the transaction it is about to push.");
            ImporterTransactions.beginOwnTransaction(database, pushedTransaction, ownTx);
          }
          try {
            executeBatch(processedItems, batch);
          } catch (IOException e) {
            throw new ImportException("Error on importing batch of records", e);
          }
        }

        batch.clear();
      }

      // A refusal reaches the catch below with the flag restored, which rolls the transaction back instead of stranding it
      ImporterTransactions.commitOwnTransaction(database, pushedTransaction, ownTx[0]);
      // Also catches IOException, not just RuntimeException/Error: this loop reads directly off reader (a Gson
      // JsonReader) via peek()/parseRecord()/skipValue(), whose malformed-input or truncated-source failures
      // (MalformedJsonException, EOFException) are IOException subtypes, not wrapped the way executeBatch()'s own
      // IOException is - and a truncated/corrupted export is a real-world way to reach this catch, not just the
      // batch-execution failures the RuntimeException/Error branch already covered.
    } catch (final IOException | RuntimeException | Error e) {
      try {
        ImporterTransactions.rollbackOwnTransaction(database, pushedTransaction, ownTx);
      } catch (final Exception rollbackFailure) {
        logger.errorLine("- Could not roll back after the record import failed: the transaction it opened may "
            + "still be on the stack: %s", rollbackFailure.getMessage());
      }
      throw e;
    }

    final long elapsedInSecs = (System.currentTimeMillis() - beginTime) / 1000;

    switch (phase) {
      case ANALYZE:
        break;

      case CREATE_RECORDS:
        logger.logLine(1,
            """
            Creation of records completed: created %,d vertices and %,d documents, skipped %,d edges (%,d \
            records/sec elapsed=%,d secs)""",
            context.createdVertices.get(), context.createdDocuments.get(), context.skippedEdges.get(),
            elapsedInSecs > 0 ? ((context.createdDocuments.get() + context.createdVertices.get()) / elapsedInSecs) : 0,
            elapsedInSecs);
        break;
      case CREATE_EDGES:
        logger.logLine(1, "Creation of edges completed: created %,d edges %s (%,d edges/sec elapsed=%,d secs)",
            context.createdEdges.get(), totalEdgesByVertexType, elapsedInSecs > 0 ?
                (context.createdEdges.get() / elapsedInSecs) : 0,
            elapsedInSecs);

        // AFTER THE EDGES, SO A LINK TO AN EDGE AND A LINK HELD BY AN EDGE ARE REMAPPED TOO
        updateDocumentLinks();
        break;
      default:
        ++errors;
        error = true;
        throw new IllegalArgumentException("Invalid phase " + phase);
    }
    reader.endArray();
  }

  private void executeBatch(final AtomicLong processedItems, final List<Map<String, Object>> batch) throws IOException {
    for (int i = 0; i < batch.size(); i++) {
      final Map<String, Object> attributes = batch.get(i);

      final String className = (String) attributes.get("@class");

      if (phase == Phase.CREATE_SCHEMA || phase == Phase.CREATE_RECORDS)
        createRecords(processedItems, attributes, className);
      else if (phase == Phase.CREATE_EDGES)
        createEdges(processedItems, attributes, className);
      else if (phase == Phase.ANALYZE) {
        if (!edgeClasses.contains(className))
          context.parsedDocumentAndVertices.incrementAndGet();
      }

      processedItems.incrementAndGet();
    }
  }

  private void updateDocumentLinks() {
    if (!documentsWithLinksToUpdate.isEmpty()) {
      logger.logLine(1, "Updating LINKs in %,d documents...", documentsWithLinksToUpdate.size());

      // Owning the transaction ALWAYS begins a fresh one, unconditionally, exactly as before this method gained
      // the ownsTransaction distinction - identity isolation from whatever might already be active. Only a
      // caller-owned transaction joins whatever is already active rather than nesting a new one: begin() nests,
      // and a nested commit below is independently durable, so a caller who wrapped this import in a transaction
      // to commit or discard it as a unit used to find the links already updated on disk and a later rollback()
      // taking nothing back (issue #8073). The `else if` is defensive - importOwnsTransaction() already
      // guarantees a transaction is active whenever it answers false, for a caller that resolved its own
      // transaction between that check and this call - so txOpen below is set from whether THIS call actually
      // pushed a transaction, not from ownsTransaction directly: were the defensive branch ever taken,
      // ownsTransaction would stay false while this call is nonetheless the only one that pushed a transaction
      // and can resolve it, and initialising txOpen from ownsTransaction there would leak it - never committed,
      // never rolled back.
      final boolean pushedTransaction;
      if (ownsTransaction) {
        database.begin();
        pushedTransaction = true;
      } else if (!database.isTransactionActive()) {
        logger.errorLine(
            "- WARNING: importOwnsTransaction() answered false but no transaction was active on entry to "
                + "updateDocumentLinks(): the invariant it documents did not hold. Proceeding as if this import "
                + "owns the transaction it is about to push.");
        database.begin();
        pushedTransaction = true;
      } else
        pushedTransaction = false;
      // Whether the transaction just opened (or the one begun after a periodic commit below) is still the current
      // one. Cleared right before every commit - which pops it in a finally even if it throws - so a rollback below
      // can never pop a transaction this method has already committed away (issue #7272). Initialised to
      // pushedTransaction rather than ownsTransaction, so a caller-owned transaction is never the one this
      // method's commit/rollback resolves, while a transaction this call pushed always is (issue #8073). Resolved
      // through ImporterTransactions, the protocol every importer row loop shares (issue #11208).
      final boolean[] txOpen = { pushedTransaction };
      // The transaction this call pushed, which tells a refused commit from one that popped it
      final TransactionContext[] ownTx = { ImporterTransactions.currentTransaction(database) };

      // Documents an intermediate commit already made durable. context.updatedDocuments counts every document
      // touched, the ones still inside the transaction a failure rolls back included.
      long committedDocuments = context.updatedDocuments.get();

      // Whether the loop ran to its own trailing commit. Distinct from txOpen: a commit() that throws pops the
      // transaction in its own finally, so txOpen is already false there, yet the batch it failed to make
      // durable still has to come back off the counter.
      boolean completed = false;

      final long danglingBefore = context.danglingLinks.get();

      try {
        for (RID rid : documentsWithLinksToUpdate) {
          final MutableDocument record = database.lookupByRID(rid, true).asDocument().modify();
          // The links are rewritten from this very record's reloaded content: no stale-read refusal (#8610)
          record.clearBasedOnStaleRead();
          final DocumentType type = record.getType();
          // The READONLY properties this pass rewrites, created only for a record that has one
          Set<String> rewrittenReadonly = null;
          // getPropertyNames() answers a copy, so a property left out below does not change the loop
          for (String pName : record.getPropertyNames()) {
            final Object pValue = record.get(pName);
            final Property property = type.getPolymorphicPropertyIfExists(pName);
            final boolean rewritten;
            if (RID.is(pValue))
              rewritten = rewriteSingleLink(rid, record, pName, pValue, property);
            else if (pValue instanceof EmbeddedDocument) {
              // AN EMBEDDED DOCUMENT IS IMMUTABLE: THE PROPERTY GETS A CONVERTED COPY (issue #14896)
              final Object converted = convertRIDs(record, pName, pValue);
              rewritten = converted != pValue; // NOPMD: by identity, convertRIDs answers a value without links itself
              if (rewritten)
                record.set(pName, converted);
            } else
              rewritten = convertLinksInContainer(record, pName, pValue);

            if (rewritten && property != null && property.isReadonly()) {
              if (rewrittenReadonly == null)
                rewrittenReadonly = new HashSet<>();
              rewrittenReadonly.add(pName);
            }
          }

          if (rewrittenReadonly != null) {
            // Rewriting a READONLY link to the RID the import gave its target is the second half of creating the record, not an
            // alteration of it, as for the JSONL restore (#12722): the refusal is suspended for this one save, for these properties only
            try (final ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(record, rewrittenReadonly)) {
              record.save();
            }
          } else
            record.save();

          context.updatedDocuments.incrementAndGet();

          if (pushedTransaction && context.updatedDocuments.get() > 0 && (context.updatedDocuments.get() % batchSize == 0
              || ImporterTransactions.isBatchLarge(ownTx[0]))) {
            // Restored on failure: DatabaseContext#popIfNotLastTransaction() does not pop the outermost
            // transaction, so a commit() that fails here can leave it still active rather than popped, and the
            // finally block below needs txOpen true again to roll it back instead of leaking it (issue #8116)
            ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
            committedDocuments = context.updatedDocuments.get();
            database.begin();
            txOpen[0] = true;
            ownTx[0] = ImporterTransactions.currentTransaction(database);
          }
        }
        // Same protocol as the periodic commit above
        if (pushedTransaction)
          ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
        completed = true;
        logger.logLine(1, "- Updated LINKs in %,d records", context.updatedDocuments.get());

        final long dangling = context.danglingLinks.get() - danglingBefore;
        if (dangling > 0) {
          ++warnings;
          logger.logLine(1, "- %,d LINK(s) point to records that are not in the export (deleted before it was taken, or of an excluded "
              + "class): they are imported as null, or left out of a NOT NULL property", dangling);
        }
      } finally {
        // In the finally rather than in a catch so that an Error - an OutOfMemoryError is the one a large import
        // can realistically raise - resolves the transaction too.
        if (ImporterTransactions.isOwnTransactionLive(database, txOpen[0], ownTx[0])) {
          txOpen[0] = false;
          try {
            database.rollback();
          } catch (final Exception rollbackFailure) {
            // Swallowed: a throw here would replace the failure the caller can actually act on with one about the
            // cleanup, and would skip the counter correction below.
            logger.errorLine("- Could not roll back after the LINK update failed: the transaction it opened may still "
                + "be on the stack: %s", rollbackFailure.getMessage());
          }
        }

        // Outside the txOpen branch above, because a commit() that threw has already popped its own transaction
        // and would otherwise leave the batch it failed to write counted as if it had survived. Gated on
        // pushedTransaction for the same reason the rollback above is: the documents touched inside a caller's own
        // transaction are the caller's to commit or discard, so their fate is not this method's to report on.
        if (!completed && pushedTransaction) {
          // What the report calls "updated" has to be what survived: leaving the counter at the number of documents
          // touched would credit the import with the ones the rollback just took away.
          final long readDocuments = context.updatedDocuments.get();
          context.updatedDocuments.set(committedDocuments);

          if (committedDocuments > 0)
            logger.logLine(1,
                "- LINK update failed after %,d documents: the update is PARTIAL - %,d of them an earlier batch commit "
                    + "made durable and they stay on the disk, the other %,d were rolled back", readDocuments,
                committedDocuments, readDocuments - committedDocuments);
        }
      }
    }
  }

  private RID convertRID(final Object value) {
    final RID rid = value instanceof RID rid1 ? rid1 : new RID(value.toString());
    return compressedRecordsRidMap.get(rid);
  }

  /**
   * Returns the value with its links pointing to the new RIDs: a link becomes the new RID (null when its record is not in the
   * export), and a list, a map or an embedded document holding a link becomes a converted copy. Anything else, and a value
   * without links, comes back as the same instance, so the caller tells a change by identity.
   *
   * @param owner        the record the value belongs to, owner of the embedded documents this creates
   * @param propertyName the property of the owner that holds the value
   */
  private Object convertRIDs(final Document owner, final String propertyName, final Object value) {
    if (RID.is(value)) {
      final RID converted = convertRID(value);
      // A STRING THAT ONLY LOOKS LIKE A RID IS TEXT: IT IS NOT A DANGLING LINK
      if (converted == null && value instanceof RID)
        context.danglingLinks.incrementAndGet();
      return converted;
    }

    if (value instanceof List<?> list) {
      List<Object> converted = null;
      for (int i = 0; i < list.size(); i++) {
        final Object item = list.get(i);
        final Object convertedItem = convertRIDs(owner, propertyName, item);
        if (convertedItem != item) { // NOPMD: by identity, an item without links is answered itself
          if (converted == null)
            converted = new ArrayList<>(list);
          converted.set(i, convertedItem);
        }
      }
      return converted != null ? converted : list;
    }

    if (value instanceof Map<?, ?> map)
      return convertMapRIDs(owner, propertyName, map);

    if (value instanceof EmbeddedDocument embedded) {
      final Map<String, Object> properties = embedded.propertiesAsMap();
      Map<String, Object> converted = null;
      for (final Map.Entry<String, Object> entry : properties.entrySet()) {
        final Object item = entry.getValue();
        final Object convertedItem = convertRIDs(owner, propertyName, item);
        // A STRING THAT ONLY LOOKS LIKE A RID AND MATCHES NO RECORD OF THE EXPORT STAYS A STRING. A LINK TO A RECORD THAT IS NOT
        // IN THE EXPORT BECOMES null, AS IN A LINK LIST
        if (convertedItem != item && (convertedItem != null || item instanceof RID)) { // NOPMD: by identity, as above
          if (converted == null)
            converted = new LinkedHashMap<>(properties);
          converted.put(entry.getKey(), convertedItem);
        }
      }
      if (converted == null)
        return embedded;

      final MutableEmbeddedDocument copy = ((DatabaseInternal) database).newEmbeddedDocument(
          new EmbeddedModifierProperty(owner, propertyName), embedded.getTypeName());
      copy.set(converted);
      return copy;
    }

    return value;
  }

  private Map<?, ?> convertMapRIDs(final Document owner, final String propertyName, final Map<?, ?> map) {
    Map<Object, Object> converted = null;
    for (final Map.Entry<?, ?> entry : map.entrySet()) {
      final Object item = entry.getValue();
      final Object convertedItem = convertRIDs(owner, propertyName, item);
      if (convertedItem != item) { // NOPMD: by identity, an item without links is answered itself
        if (converted == null)
          converted = new LinkedHashMap<>(map);
        converted.put(entry.getKey(), convertedItem);
      }
    }
    return converted != null ? converted : map;
  }

  /**
   * Rewrites a property that holds one link to the RID the import gave its target. A link to a record that is not in the export
   * (deleted without cleaning the link, or of an excluded class such as OUser) used to keep the RID of the source database, which in
   * this one names a bucket that does not exist or an unrelated record (#14236). It now becomes null, as the elements of a LINKLIST
   * or a LINKMAP already did, and is left out of a NOT NULL property, which refuses the null. A string that only looks like a RID is
   * text and stays as it is.
   *
   * @return whether the property changed
   */
  private boolean rewriteSingleLink(final RID record, final MutableDocument document, final String name, final Object link,
      final Property property) {
    final RID converted = convertRID(link);
    if (converted != null) {
      document.set(name, converted);
      return true;
    }

    if (!(link instanceof RID))
      return false;

    if (property != null && property.isNotNull() && property.isMandatory()) {
      // Neither a null nor an absent value is valid, so no value can replace the link. Failing the validation would roll back the
      // whole LINK update pass: the source RID stays, and the import reports it as an error that names the record to fix
      logger.errorLine("- ERROR: record %s: the LINK '%s' points to %s, a record that is not in the export, and the property is "
          + "MANDATORY and NOT NULL: the RID of the source database is kept and has to be fixed after the import", record, name, link);
      ++errors;
      return false;
    }

    context.danglingLinks.incrementAndGet();
    logger.logLine(2, "- Record %s: the LINK '%s' points to %s, a record that is not in the export", record, name, link);
    if (property != null && property.isNotNull())
      document.remove(name);
    else
      document.set(name, null);
    return true;
  }

  /**
   * Converts in place the links inside a list or a map, at any depth. A link to a record that is not in the export becomes null and
   * is counted in the dangling links.
   *
   * @param owner        the record the container belongs to, owner of the embedded documents this replaces
   * @param propertyName the property of the owner that holds the container
   * @return whether any link was rewritten
   */
  private boolean convertLinksInContainer(final Document owner, final String propertyName, final Object container) {
    boolean changed = false;
    if (container instanceof List list) {
      for (int i = 0; i < list.size(); i++) {
        final Object item = list.get(i);
        if (RID.is(item)) {
          list.set(i, convertContainerLink(item));
          changed = true;
        } else if (item instanceof List || item instanceof Map)
          changed |= convertLinksInContainer(owner, propertyName, item);
        else if (item instanceof EmbeddedDocument) {
          final Object converted = convertRIDs(owner, propertyName, item);
          if (converted != item) { // NOPMD: by identity, an embedded document without links is answered itself
            list.set(i, converted);
            changed = true;
          }
        }
      }
    } else if (container instanceof Map map) {
      final List keys = new ArrayList(map.keySet());
      for (int i = 0; i < keys.size(); i++) {
        final Object key = keys.get(i);
        final Object value = map.get(key);
        if (RID.is(value)) {
          map.put(key, convertContainerLink(value));
          changed = true;
        } else if (value instanceof List || value instanceof Map)
          changed |= convertLinksInContainer(owner, propertyName, value);
        else if (value instanceof EmbeddedDocument) {
          final Object converted = convertRIDs(owner, propertyName, value);
          if (converted != value) { // NOPMD: by identity, an embedded document without links is answered itself
            map.put(key, converted);
            changed = true;
          }
        }
      }
    }
    return changed;
  }

  private RID convertContainerLink(final Object link) {
    final RID converted = convertRID(link);
    if (converted == null)
      context.danglingLinks.incrementAndGet();
    return converted;
  }

  private void createEdges(final AtomicLong processedItems, final Map<String, Object> attributes,
                           final String className) {
    if (edgeClasses.contains(className)) {
      createEdges(attributes);
      if (processedItems.get() > 0 && processedItems.get() % 1_000_000 == 0) {
        final long elapsed = System.currentTimeMillis() - beginTimeEdgeCreation;
        logger.logLine(2, "- Status update: created %,d edges %s (%,d edges/sec)", context.createdEdges.get(),
            totalEdgesByVertexType, context.createdEdges.get() / elapsed * 1000);
      }
    }
  }

  private void createRecords(final AtomicLong processedItems, final Map<String, Object> attributes,
                             final String className)
      throws IOException {
    if (!edgeClasses.contains(className)) {
      createRecord(attributes);
    } else {
      context.skippedEdges.incrementAndGet();
      // ONLY TO KNOW THE EDGES ANOTHER EDGE LINKS TO BEFORE THE EDGE PASS CREATES THEM
      containsLinks(attributes, false, true);
    }

    if (processedItems.get() > 0 && processedItems.get() % 1_000_000 == 0) {
      final long elapsed = System.currentTimeMillis() - beginTimeRecordsCreation;
      logger.logLine(2, "- Status update: created %,d vertices and %,d documents, skipped %,d edges (%,d records/sec)",
          context.createdVertices.get(), context.createdDocuments.get(), context.skippedEdges.get(),
          (context.createdDocuments.get() + context.createdVertices.get()) / elapsed * 1000);
    }
  }

  private MutableDocument createRecord(final Map<String, Object> attributes) throws IOException {
    MutableDocument record = null;

    final String rid = (String) attributes.get(RID_PROPERTY);
    if (rid == null)
      // EMBEDDED RECORD?
      return null;

    final RID recordRid = new RID(rid);
    final String recordType = (String) attributes.get(Property.TYPE_PROPERTY);
    if (recordType != null) {
      switch (recordType) {
        case "b":
          // BINARY
          if (recordRid.getBucketId() == 0 && recordRid.getPosition() == 0) {
            // INTERNAL ORIENTDB RECORD, IGNORE THEM
          } else {
            logger.errorLine("- Unsupported binary record. Ignoring record: %s", attributes);
            ++warnings;
          }
          break;
        case "d":
          // DOCUMENT, VERTEX, EDGE
          final String className = (String) attributes.get("@class");
          if (className == null) {
            if (recordRid.getBucketId() == 0 && recordRid.getPosition() == 1) {
              // INTERNAL ORIENTDB RECORD SCHEMA, IGNORE THEM
            } else if (recordRid.getBucketId() == 0 && recordRid.getPosition() == 2) {
              // INTERNAL ORIENTDB RECORD INDEX MGR, EXTRACT INDEXES
              parsedIndexes = (List<Map<String, Object>>) attributes.get("indexes");

              if (phase == Phase.CREATE_SCHEMA) {
                logger.logLine(1, """
                    Creation of records started: creating vertices and documents records (edges on the\
                     next phase)""");
                phase = Phase.CREATE_RECORDS;
                beginTimeRecordsCreation = System.currentTimeMillis();
              }
            } else {
              logger.errorLine("- Unsupported record without class. Ignoring record: %s", attributes);
              ++warnings;
            }
          } else {
            if ("OUser".equals(className))
              parsedUsers.add(attributes);

            incrementRecordByClass(className);

            if (!excludeClasses.contains(className)) {
              final DocumentType type = database.getSchema().getType(className);

              if (!checkForNullIndexes(attributes, type))
                return null;

              if (type instanceof LocalVertexType)
                record = database.newVertex(className);
              else if (type instanceof LocalEdgeType)
                // SKIP IT. EDGES ARE CREATED FROM VERTICES
                return null;
              else
                record = database.newDocument(className);

              final boolean rememberToUpdateThisDocumentBecauseContainsLinks = containsLinks(attributes, record instanceof Vertex,
                  false);

              for (final Map.Entry<String, Object> entry : attributes.entrySet()) {
                final String attrName = entry.getKey();
                if (attrName.startsWith("@"))
                  continue;

                Object attrValue = entry.getValue();

                if (attrValue instanceof Map<?, ?> attrValueMap && attrValueMap.containsKey("@class")
                    && attrValueMap.containsKey(RID_PROPERTY))
                  // CHECK IF IS POSSIBLE TO HAVE AN EMBEDDED RECORD WITH RID
                  attrValue = createRecord((Map<String, Object>) attrValueMap);
                else if (attrValue instanceof List && record instanceof Vertex && (attrName.startsWith("out_")
                    || attrName.startsWith("in_")))
                  // EDGES WILL BE CREATE BELOW IN THE 2ND PHASE
                  attrValue = null;
                else
                  attrValue = toEmbedded(record, attrName, attrValue);

                if (attrValue != null)
                  record.set(attrName, attrValue);
              }

              record.save();

              final RID recordRID = record.getIdentity();

              if (type instanceof LocalVertexType)
                context.createdVertices.incrementAndGet();
              else
                context.createdDocuments.incrementAndGet();

              // REMEMBER THE DOCUMENT FOR LINKS AND VERTEX TO ATTACH EDGES ON 2ND PHASE
              compressedRecordsRidMap.put(recordRid, recordRID);

              if (rememberToUpdateThisDocumentBecauseContainsLinks) {
                documentsWithLinksToUpdate.add(recordRID);
                context.documentsWithLinksToUpdate.set(documentsWithLinksToUpdate.size());
              }
            }
          }
          break;
        default:
          ++errors;
          logger.errorLine("- Unsupported record type '%s'", recordType);
      }
    }

    return record;
  }

  /**
   * Whether the attributes of a record hold a link anywhere, inside lists, maps and embedded documents too. The metadata of the
   * export (`@rid`, `@class`, ...) and the edge lists of a vertex or the vertices of an edge are not links. Every link to a
   * bucket of an edge class is remembered in {@link #linkedEdges}, so the edge pass maps only those edges to their new RID.
   */
  private boolean containsLinks(final Map<String, Object> attributes, final boolean vertex, final boolean edge) {
    boolean found = false;
    for (final Map.Entry<String, Object> entry : attributes.entrySet()) {
      final String name = entry.getKey();
      final Object value = entry.getValue();
      // WHAT createRecord() AND createEdges() DO NOT STORE AS A PROPERTY
      if (name.startsWith("@") || vertex && value instanceof List && (name.startsWith("out_") || name.startsWith("in_"))
          || edge && ("out".equals(name) || "in".equals(name)))
        continue;
      if (containsLinks(value))
        found = true;
    }
    return found;
  }

  private boolean containsLinks(final Object value) {
    if (RID.is(value)) {
      final RID rid = value instanceof RID r ? r : new RID(value.toString());
      if (rid.getBucketId() >= 0 && edgeBuckets.get(rid.getBucketId()))
        linkedEdges.add(rid);
      return true;
    }

    boolean found = false;
    if (value instanceof Map<?, ?> map) {
      for (final Map.Entry<?, ?> entry : map.entrySet())
        if (!(entry.getKey() instanceof String name && name.startsWith("@")) && containsLinks(entry.getValue()))
          found = true;
    } else if (value instanceof List<?> list) {
      for (final Object item : list)
        if (containsLinks(item))
          found = true;
    } else if (value instanceof EmbeddedDocument embedded)
      // A BATCH THAT IS RETRIED FINDS THE EMBEDDED DOCUMENTS ITS FIRST ATTEMPT PUT IN THE PARSER'S LISTS AND MAPS (toEmbedded())
      found = containsLinks(embedded.propertiesAsMap());
    return found;
  }

  /**
   * Turns an embedded document of the export (an object with `@class` and no `@rid`) into an embedded document of that type,
   * wherever it is: in a property, a list, a map or another embedded document. An object with `@type` but no `@class` is an
   * embedded document without a class, which becomes a map without the metadata of the export. Lists and maps are converted in
   * place: they are the parser's own, and a batch is written by the one thread that parsed it. The owner is the vertex, the document
   * or the edge being created.
   */
  private Object toEmbedded(final Document owner, final String propertyName, final Object value) {
    if (value instanceof Map<?, ?> map) {
      if (map.containsKey("@class") && !map.containsKey(RID_PROPERTY))
        return createEmbeddedDocument(owner, propertyName, (Map<String, Object>) map);

      final Map<Object, Object> entries = (Map<Object, Object>) map;
      if (entries.containsKey(Property.TYPE_PROPERTY) && !entries.containsKey(RID_PROPERTY))
        entries.keySet().removeIf(key -> key instanceof String name && name.startsWith("@"));
      entries.replaceAll((key, entry) -> toEmbedded(owner, propertyName, entry));
    } else if (value instanceof List<?> list)
      ((List<Object>) list).replaceAll(item -> toEmbedded(owner, propertyName, item));
    return value;
  }

  private MutableEmbeddedDocument createEmbeddedDocument(final Document owner, final String propertyName,
                                                         final Map<String, Object> attributes) {
    final String className = (String) attributes.get("@class");

    incrementRecordByClass(className);
    context.parsed.incrementAndGet();

    if (excludeClasses.contains(className))
      return null;

    final MutableEmbeddedDocument embedded = ((DatabaseInternal) database).newEmbeddedDocument(
        new EmbeddedModifierProperty(owner, propertyName), className);

    for (final Map.Entry<String, Object> entry : attributes.entrySet()) {
      final String attrName = entry.getKey();
      if (attrName.startsWith("@"))
        continue;

      final Object attrValue = toEmbedded(embedded, attrName, entry.getValue());
      if (attrValue != null)
        embedded.set(attrName, attrValue);
    }

    context.createdEmbeddedDocuments.incrementAndGet();
    return embedded;
  }

  private void createEdges(final Map<String, Object> attributes) {
    final String recordType = (String) attributes.get(Property.TYPE_PROPERTY);
    if (recordType == null || !"d".equals(recordType))
      return;

    // DOCUMENT, VERTEX, EDGE
    final String className = (String) attributes.get("@class");
    if (className == null)
      return;

    if (excludeClasses.contains(className))
      return;

    final DocumentType type = database.getSchema().getType(className);
    if (!(type instanceof LocalEdgeType))
      return;

    if (!checkForNullIndexes(attributes, type))
      return;

    final Map<String, Object> properties = new LinkedHashMap<>();
    for (final Map.Entry<String, Object> attr : attributes.entrySet())
      if (!attr.getKey().startsWith("@") && !"out".equals(attr.getKey()) && !"in".equals(attr.getKey())) {
        properties.put(attr.getKey(), attr.getValue());
      }

    final RID out = new RID((String) attributes.get("out"));
    final RID newOut = compressedRecordsRidMap.get(out);
    if (newOut == null) {
      ++skippedEdgeBecauseMissingVertex;
      // IN THE REPORT TOO, NOT ONLY IN THE LOG (ISSUE #12047)
      context.skippedEdges.incrementAndGet();
      ++warnings;

      if (settings.verboseLevel < 3 && skippedEdgeBecauseMissingVertex == 100)
        logger.logLine(2,
            """
            - Skipped 100 edges because one vertex is not in the database. Not reporting further case to reduce the \
            output""");
      else if (settings.verboseLevel > 2 || skippedEdgeBecauseMissingVertex < 100)
        logger.logLine(2, "- Skip edge %s because source vertex (out) was not imported", attributes);

      return;
    }

    final RID in = new RID((String) attributes.get("in"));
    final RID newIn = compressedRecordsRidMap.get(in);
    if (newIn == null) {
      ++skippedEdgeBecauseMissingVertex;
      // IN THE REPORT TOO, NOT ONLY IN THE LOG (ISSUE #12047)
      context.skippedEdges.incrementAndGet();
      ++warnings;

      if (settings.verboseLevel < 3 && skippedEdgeBecauseMissingVertex == 100)
        logger.logLine(2,
            """
            - Skipped 100 edges because one vertex is not in the database. Not reporting further case to reduce the \
            output""");
      else if (settings.verboseLevel > 2 || skippedEdgeBecauseMissingVertex < 100)
        logger.logLine(2, "- Skip edge %s because destination vertex (in) was not imported", attributes);

      return;
    }

    final Vertex sourceVertex = (Vertex) database.lookupByRID(newOut, false);

    // BEFORE THE PROPERTIES ARE CONVERTED: THE CONVERSION REPLACES THE EMBEDDED DOCUMENTS OF THE PARSER'S LISTS AND MAPS IN PLACE
    final boolean edgeContainsLinks = containsLinks(properties, false, false);

    // THE PROPERTIES ARE SET ON THE EDGE BEFORE ITS ONE SAVE, BECAUSE AN EMBEDDED DOCUMENT OF THE EXPORT IS BUILT ON ITS OWNER: PASSED
    // AS VALUES, THE OBJECT OF THE EXPORT WAS READ AS AN EMBEDDED DOCUMENT OF TYPE 'd' AND FAILED THE IMPORT (issue #14896). THIS IS
    // THE ENGINE'S OWN ENTRY POINT FOR PROPERTIES THAT NEED THE EDGE TO BE BUILT, AND THE SAME GraphEngine.createEdge() Vertex.newEdge()
    // ENDS IN: SAME LISTENERS, SAME INDEX UPDATES, BOTH SIDES OF A BIDIRECTIONAL TYPE WIRED
    final MutableEdge edge = ((DatabaseInternal) database).getGraphEngine().newEdgeInitializedReportingVeto(sourceVertex, className,
        newIn, newEdge -> {
          for (final Map.Entry<String, Object> property : properties.entrySet()) {
            final Object value = property.getValue();
            final Object converted = toEmbedded(newEdge, property.getKey(), value);
            // AN EMBEDDED DOCUMENT OF AN EXCLUDED CLASS IS LEFT OUT, AS IN A VERTEX OR A DOCUMENT
            if (converted != null || value == null)
              newEdge.set(property.getKey(), converted);
          }
        });
    if (edge == null)
      // WHAT Vertex.newEdge() RAISES FOR AN EDGE A LISTENER REFUSED
      throw RecordVetoedException.ofCreateEdge(className, sourceVertex, newIn);

    final RID edgeRID = edge.getIdentity();

    // A LINK TO THIS EDGE NEEDS ITS NEW RID. ONLY THE EDGES SOMETHING LINKS TO ARE MAPPED: MAPPING THEM ALL WOULD GROW THE MAP OF
    // THE VERTICES, WHICH EVERY EDGE OF THIS PASS LOOKS UP TWICE
    if (!linkedEdges.isEmpty() && attributes.get(RID_PROPERTY) instanceof String rid) {
      final RID originalRID = new RID(rid);
      if (linkedEdges.contains(originalRID))
        compressedRecordsRidMap.put(originalRID, edgeRID);
    }

    if (edgeContainsLinks) {
      documentsWithLinksToUpdate.add(edgeRID);
      context.documentsWithLinksToUpdate.set(documentsWithLinksToUpdate.size());
    }

    context.createdEdges.incrementAndGet();

    final AtomicLong edgesByVertexType = totalEdgesByVertexType.computeIfAbsent(className, k -> new AtomicLong());
    edgesByVertexType.incrementAndGet();

    incrementRecordByClass(className);
  }

  private Map<String, Object> parseRecord(final JsonReader reader, final boolean ignore) throws IOException {
    final Map<String, Object> attributes = ignore ? null : new LinkedHashMap<>();

    // NUMBERS ARE KEPT AS RAW JSON LITERALS UNTIL THE WHOLE RECORD HAS BEEN READ: THE ORIENTDB EXPORTER EMITS THE
    // PER-FIELD TYPE HINTS (`@fieldTypes`) AFTER THE FIELDS THEY DESCRIBE, SO THE DECLARED TYPE IS NOT KNOWN WHILE
    // THE FIELD IS BEING READ (ISSUE #6749). RESOLVING AFTER endObject() WORKS WHEREVER THE HINT SITS.
    Map<String, String> rawNumbers = null;

    reader.beginObject();
    while (reader.peek() != END_OBJECT) {
      final String attributeName = reader.nextName();

      if (reader.peek() == NUMBER) {
        final String rawNumber = reader.nextString();
        if (!ignore) {
          if (rawNumbers == null)
            rawNumbers = new LinkedHashMap<>();
          rawNumbers.put(attributeName, rawNumber);
          // PLACEHOLDER: REPLACED BELOW ONCE THE TYPE HINTS ARE KNOWN. KEEPS THE ATTRIBUTE ORDER OF THE EXPORT.
          attributes.put(attributeName, null);
          ++totalAttributesParsed;
        }
        continue;
      }

      final Object attributeValue = parseAttributeValue(reader, attributeName, ignore);

      if (!ignore) {
        attributes.put(attributeName, attributeValue);
        ++totalAttributesParsed;
      }
    }

    reader.endObject();

    if (rawNumbers != null) {
      final Object fieldTypesHint = attributes.get(FIELD_TYPES_ATTRIBUTE);
      final Map<String, Character> fieldTypes = parseFieldTypes(
          fieldTypesHint instanceof String hint ? hint : null);
      for (final Map.Entry<String, String> rawNumber : rawNumbers.entrySet())
        attributes.put(rawNumber.getKey(), convertNumber(rawNumber.getValue(), fieldTypes.get(rawNumber.getKey())));
    }

    return attributes;
  }

  /**
   * Parses the OrientDB `@fieldTypes` hint, a comma separated list of `&lt;fieldName&gt;=&lt;typeChar&gt;` pairs
   * (e.g. `salary=f,total=l`). The exporter only emits an entry for the types that cannot be inferred from the JSON
   * literal itself, so a missing entry means the default inference applies.
   * <p>
   * The separator is not escaped by the exporter, so the hint cannot express a field name containing a comma in the
   * first place: such a name is already ambiguous on the way out. A pair that does not parse is dropped rather than
   * rejected, which lands that one field on the default inference - the same place it would be with no hint at all.
   */
  private static Map<String, Character> parseFieldTypes(final String fieldTypes) {
    if (fieldTypes == null || fieldTypes.isEmpty())
      return Collections.emptyMap();

    final Map<String, Character> result = new HashMap<>();
    for (final String pair : fieldTypes.split(",")) {
      final int sep = pair.lastIndexOf('=');
      if (sep > 0 && sep == pair.length() - 2)
        result.put(pair.substring(0, sep), pair.charAt(sep + 1));
    }
    return result;
  }

  /**
   * Converts a raw JSON number literal into the closest Java type, honouring the OrientDB `@fieldTypes` hint when
   * present. Reading everything as a double (the previous behaviour) silently corrupted longs beyond 2^53 and turned
   * every schemaless integer into a DOUBLE (issue #6749).
   * <p>
   * When no hint is available the inference mirrors the one OrientDB itself applies when it re-imports the JSON: an
   * integral literal is an INTEGER (a LONG when it does not fit an int) and a fractional one is a DOUBLE. Integral
   * literals wider than a long are kept as {@link BigDecimal} so no digit is lost before
   * {@link Type#convert(Database, Object, Class, Property)} narrows them against the declared
   * property type.
   */
  private static Object convertNumber(final String raw, final Character fieldType) {
    if (fieldType != null) {
      try {
        switch (fieldType) {
        case 'b':
          return Byte.parseByte(raw);
        case 's':
          return Short.parseShort(raw);
        case 'l':
          return Long.parseLong(raw);
        case 'f':
          return Float.parseFloat(raw);
        case 'd':
          return Double.parseDouble(raw);
        case 'c':
          return new BigDecimal(raw);
        default:
          // NOT A NUMERIC HINT (COLLECTIONS, LINKS, DATES, ...): FALL BACK TO THE DEFAULT INFERENCE
          break;
        }
      } catch (final NumberFormatException e) {
        // THE HINT DOES NOT MATCH THE LITERAL: BE LENIENT AND FALL BACK TO THE DEFAULT INFERENCE
      }
    }

    if (raw.indexOf('.') < 0 && raw.indexOf('e') < 0 && raw.indexOf('E') < 0) {
      try {
        final long value = Long.parseLong(raw);
        return value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE ? (Object) (int) value : (Object) value;
      } catch (final NumberFormatException e) {
        // WIDER THAN A LONG: KEEP EVERY DIGIT
        return new BigDecimal(raw);
      }
    }

    return Double.parseDouble(raw);
  }

  private Object parseAttributeValue(final JsonReader reader, final String attributeName, final boolean ignore) throws IOException {
    Object attributeValue = null;

    final JsonToken propertyType = reader.peek();
    switch (propertyType) {
      case STRING:
        attributeValue = reader.nextString();
        break;
      case NUMBER:
        attributeValue = convertNumber(reader.nextString(), null);
        break;
      case BOOLEAN:
        attributeValue = reader.nextBoolean();
        break;
      case NULL:
        reader.nextNull();
        attributeValue = null;
        break;
      case BEGIN_OBJECT:
        attributeValue = parseRecord(reader, ignore);
        break;
      case BEGIN_ARRAY:
        attributeValue = parseArray(reader, ignore);
        break;
      default:
        logger.logLine(2, "Skipping property '%s' of type '%s'", attributeName, propertyType);
        ++errors;
    }
    return attributeValue;
  }

  private List<Object> parseArray(final JsonReader reader, final boolean ignore) throws IOException {
    final List<Object> list = ignore ? null : new ArrayList<>();
    reader.beginArray();
    while (reader.peek() != END_ARRAY) {
      final Object entryValue;

      final JsonToken entryType = reader.peek();
      switch (entryType) {
        case STRING:
          entryValue = reader.nextString();
          break;
        case NUMBER:
          // COLLECTION ENTRIES CARRY NO PER-ELEMENT TYPE HINT IN THE ORIENTDB EXPORT: USE THE DEFAULT INFERENCE
          entryValue = convertNumber(reader.nextString(), null);
          break;
        case BOOLEAN:
          entryValue = reader.nextBoolean();
          break;
        case NULL:
          reader.nextNull();
          entryValue = null;
          break;
        case BEGIN_OBJECT:
          entryValue = parseRecord(reader, ignore);
          break;
        case BEGIN_ARRAY:
          entryValue = parseArray(reader, ignore);
          break;
        default:
          ++errors;
          logger.logLine(2, "Skipping entry of type '%s'", entryType);
          continue;
      }

      if (!ignore)
        list.add(entryValue);
    }
    reader.endArray();
    return list;
  }

  private void parseSchema() throws IOException {
    reader.beginObject();

    while (reader.peek() != END_OBJECT) {
      final String name = reader.nextName();

      switch (name) {
        case "classes":
          reader.beginArray();

          while (reader.peek() != END_ARRAY) {
            reader.beginObject();

            final OrientDBClass cls = new OrientDBClass();

            while (reader.peek() != END_OBJECT) {
              final String attrName = reader.nextName();
              switch (attrName) {
                case "name":
                  cls.name = reader.nextString();
                  break;

                case "cluster-ids":
                  reader.beginArray();
                  while (reader.peek() != END_ARRAY)
                    cls.clusterIds.add(reader.nextInt());
                  reader.endArray();
                  break;

                case "super-classes":
                  reader.beginArray();
                  while (reader.peek() != END_ARRAY)
                    cls.superClasses.add(reader.nextString());
                  reader.endArray();
                  break;

                case "properties":
                  String propertyName = null;
                  reader.beginArray();
                  while (reader.peek() != END_ARRAY) {
                    reader.beginObject();

                    final OrientDBProperty propertyType = new OrientDBProperty();

                    while (reader.peek() != END_OBJECT) {
                      final String pName = reader.nextName();
                      switch (pName) {
                        case "name":
                          propertyName = reader.nextString();
                          break;
                        case "type":
                          propertyType.type = reader.nextString();
                          break;
                        case "linkedType":
                        case "linkedClass":
                          propertyType.ofType = reader.nextString();
                          break;
                        case "customFields":
                          propertyType.customFields = parseRecord(reader, false);
                          if (propertyType.customFields.isEmpty())
                            propertyType.customFields = null;
                          break;
                        case "mandatory":
                          propertyType.mandatory = reader.nextBoolean();
                          break;
                        case "readonly":
                          propertyType.readOnly = reader.nextBoolean();
                          break;
                        case "not-null":
                          propertyType.notNull = reader.nextBoolean();
                          break;
                        case "min":
                          propertyType.min = parseAttributeValue(reader, propertyName + ".max", false);
                          break;
                        case "max":
                          propertyType.max = parseAttributeValue(reader, propertyName + ".max", false);
                          break;
                        case "regexp":
                          propertyType.regexp = reader.nextString();
                          break;
                        case "default-value":
                          propertyType.defaultValue = parseAttributeValue(reader, propertyName + ".defaultValue",
                              false);
                          break;
                        default:
                          reader.skipValue();
                      }
                    }

                    cls.properties.put(propertyName, propertyType);
                    reader.endObject();
                  }
                  reader.endArray();
                  break;

                default:
                  reader.skipValue();
              }
            }
            reader.endObject();

            classes.put(cls.name, cls);
          }
          reader.endArray();
          break;

        default:
          reader.skipValue();
      }
    }

    reader.endObject();

    for (final String className : classes.keySet())

      createType(className);

  }

  private void createIndexes() {
    for (final Map<String, Object> parsedIndex : parsedIndexes) {
      final boolean unique = parsedIndex.get("type").toString().startsWith("UNIQUE");

      final Map<String, Object> indexDefinition = (Map<String, Object>) parsedIndex.get("indexDefinition");
      if (indexDefinition == null)
        continue;

      final String className = (String) indexDefinition.get("className");
      if (className == null || !classes.containsKey(className))
        continue;

      if (excludeClasses.contains(className))
        continue;

      // A COMPOSITE (MULTI-FIELD) INDEX NESTS ONE DEFINITION PER FIELD AND CARRIES NO TOP-LEVEL `field`/`keyType`.
      // BEFORE ISSUE #6750 ONLY THE SINGLE-FIELD SHAPE WAS UNDERSTOOD, SO A MULTI-COLUMN UNIQUE CONSTRAINT WAS
      // SILENTLY DROPPED AND DUPLICATES BECAME INSERTABLE AFTER THE MIGRATION.
      final List<Map<String, Object>> fieldDefinitions = getIndexFieldDefinitions(indexDefinition);

      final DocumentType type = database.getSchema().getType(className);

      // THE FIELD NAMES UNDERSTOOD SO FAR. COLLECTED RATHER THAN WRITTEN INTO A PRE-SIZED ARRAY SO THAT THE WARNING
      // BELOW NAMES THE FIELDS ACTUALLY READ INSTEAD OF PADDING THE LIST WITH THE NULLS OF THE ONES NEVER REACHED.
      final List<String> propertyNames = new ArrayList<>(fieldDefinitions.size());

      // THE PROPERTIES THIS INDEX NEEDS AND THE SCHEMA DOES NOT DECLARE YET. THEY ARE CREATED ONLY ONCE EVERY FIELD
      // OF THE COMPOSITE HAS BEEN VALIDATED: DECLARING THEM WHILE WALKING THE LIST WOULD LEAVE A PROPERTY BEHIND ON
      // THE TYPE WHEN A LATER FIELD TURNS OUT TO BE UNMAPPABLE AND THE WHOLE INDEX IS THEN SKIPPED.
      final Map<String, Type> propertiesToDeclare = new LinkedHashMap<>();
      boolean valid = !fieldDefinitions.isEmpty();
      String unusableField = null;

      for (final Map<String, Object> fieldDefinition : fieldDefinitions) {
        final String fieldName = (String) fieldDefinition.get("field");
        if (fieldName == null) {
          valid = false;
          break;
        }

        propertyNames.add(fieldName);

        if (!type.existsPolymorphicProperty(fieldName) && !propertiesToDeclare.containsKey(fieldName)) {
          final Type keyType = parseKeyType((String) fieldDefinition.get("keyType"));
          if (keyType == null) {
            unusableField = fieldName;
            valid = false;
            break;
          }

          propertiesToDeclare.put(fieldName, keyType);
        }
      }

      if (!valid) {
        logger.logLine(2, "- Skipped %s index creation on %s%s because %s", unique ? "UNIQUE" : "NOTUNIQUE",
            className, propertyNames,
            unusableField != null ?
                "the property '" + unusableField + "' is not defined and its key type is unknown" :
                "the definition does not name every field it indexes");
        ++warnings;
        continue;
      }

      for (final Map.Entry<String, Type> property : propertiesToDeclare.entrySet())
        type.createProperty(property.getKey(), property.getValue());

      final String[] properties = propertyNames.toArray(new String[0]);

      // PATCH TO ALWAYS USE SKIP BECAUSE IN ORIENTDB AN INDEX WITHOUT THE IGNORE SETTINGS CAN STILL HAVE NULL
      // PROPERTIES INDEXES. THE EXPORTED `nullValuesIgnored` FLAG IS THEREFORE DELIBERATELY NOT READ: IT IS
      // OPTIONAL IN THE EXPORT AND UNBOXING IT WOULD NPE ON A DEFINITION THAT OMITS IT (ISSUE #6750).
      final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy = LSMTreeIndexAbstract.NULL_STRATEGY.SKIP;

      database.getSchema()
          .getOrCreateTypeIndex(Schema.INDEX_TYPE.LSM_TREE, unique, className, properties,
              LSMTreeIndexAbstract.DEF_PAGE_SIZE,
              nullStrategy, null);

      logger.logLine(2, "- Created index %s on %s%s", unique ? "UNIQUE" : "NOTUNIQUE", className,
          Arrays.toString(properties));
    }
  }

  /**
   * Returns the per-field definitions of an OrientDB index, in key order. An `OCompositeIndexDefinition` nests one
   * definition per field under `indexDefinitions`; every other shape (`OPropertyIndexDefinition` and its
   * list/set/map/ridbag subclasses) carries the single `field`/`keyType` pair inline.
   */
  private static List<Map<String, Object>> getIndexFieldDefinitions(final Map<String, Object> indexDefinition) {
    final Object nested = indexDefinition.get("indexDefinitions");
    if (nested instanceof List<?> nestedList) {
      final List<Map<String, Object>> result = new ArrayList<>(nestedList.size());
      for (final Object entry : nestedList)
        if (entry instanceof Map)
          result.add((Map<String, Object>) entry);
        else
          // AN ENTRY THAT IS NOT A DEFINITION MAKES THE KEY ORDER UNRELIABLE: REFUSE THE WHOLE INDEX
          return Collections.emptyList();

      return result;
    }

    return List.of(indexDefinition);
  }

  /**
   * Maps an OrientDB key type name onto the ArcadeDB {@link Type}, returning {@code null} when there is no
   * equivalent. Returning {@code null} lets the caller skip that one index with a warning instead of letting an
   * {@link IllegalArgumentException} abort the creation of every remaining index.
   */
  private static Type parseKeyType(final String keyType) {
    if (keyType == null)
      return null;

    try {
      return Type.valueOf(keyType);
    } catch (final IllegalArgumentException e) {
      // ORIENTDB-ONLY TYPE (EMBEDDEDLIST, LINKBAG, ANY, ...): NO ARCADEDB EQUIVALENT TO DECLARE THE PROPERTY WITH
      return null;
    }
  }

  private void createType(final String className) {
    final OrientDBClass classInfo = classes.get(className);

    int type;
    if ("V".equals(className)) {
      type = 1;
    } else if ("E".equals(className)) {
      type = 2;
    } else
      type = 0;

    if (!classInfo.superClasses.isEmpty()) {
      for (final String c : classInfo.superClasses)
        createType(c);

      type = getClassType(classInfo.superClasses);
    }

    if (database.getSchema().existsType(className))
      // ALREADY CREATED
      return;

    if (excludeClasses.contains(className))
      // SPECIAL ORIENTDB CLASSES, NO NEED IN ARCADEDB
      return;

    final DocumentType t;

    final int bucketsPerType = settings.getIntValue(GlobalConfiguration.TYPE_DEFAULT_BUCKETS.getKey(),
        GlobalConfiguration.TYPE_DEFAULT_BUCKETS.getValueAsInteger());

    switch (type) {
      case 1:
        t = database.getSchema().buildVertexType().withName(className).withTotalBuckets(bucketsPerType).create();
        break;

      case 2:
        t = database.getSchema().buildEdgeType().withName(className).withTotalBuckets(bucketsPerType).create();
        edgeClasses.add(className);
        for (final int bucketId : classInfo.clusterIds)
          if (bucketId >= 0)
            edgeBuckets.set(bucketId);
        break;

      default:
        t = database.getSchema().buildDocumentType().withName(className).withTotalBuckets(bucketsPerType).create();
        break;
    }

    for (final String c : classInfo.superClasses) {
      if (!excludeClasses.contains(c))
        t.addSuperType(c);
    }

    // CREATE PROPERTIES
    for (final Map.Entry<String, OrientDBProperty> entry : classInfo.properties.entrySet()) {
      final OrientDBProperty orientdbProperty = entry.getValue();

      String orientdbType = orientdbProperty.type;
      switch (orientdbType) {
        case "EMBEDDEDLIST":
        case "EMBEDDEDSET":
        case "LINKLIST":
        case "LINKSET":
          orientdbType = "LIST";
          break;
        case "EMBEDDEDMAP":
        case "LINKMAP":
          orientdbType = "MAP";
          break;
      }

      try {
        // Use getOrCreateProperty to handle properties that already exist in a supertype.
        // In OrientDB exports, subtypes may redefine properties (with their own custom fields)
        // that are already defined in a supertype.
        final Property property = t.getOrCreateProperty(entry.getKey(), Type.valueOf(orientdbType), orientdbProperty.ofType);

        if (orientdbProperty.customFields != null) {
          // All of them in one schema change: set one by one, each is a copy of the map and a save of the schema (#14831)
          if (property instanceof LocalProperty local) {
            // A refused value does not take the accepted ones with it: they are set, and the first refusal is thrown after them, so
            // the property keeps what it kept when each value was set on its own
            final RuntimeException[] refusal = new RuntimeException[1];
            local.setCustomValues(orientdbProperty.customFields, (key, e) -> {
              if (refusal[0] == null)
                refusal[0] = e;
            });
            if (refusal[0] != null)
              throw refusal[0];
          } else
            for (Map.Entry<String, Object> customEntry : orientdbProperty.customFields.entrySet())
              property.setCustomValue(customEntry.getKey(), customEntry.getValue());
        }

        if (orientdbProperty.mandatory != null)
          property.setMandatory(orientdbProperty.mandatory);

        if (orientdbProperty.readOnly != null)
          property.setReadonly(orientdbProperty.readOnly);

        if (orientdbProperty.notNull != null)
          property.setNotNull(orientdbProperty.notNull);

        // A bound ArcadeDB cannot use on this type is refused (#9172); skipping it keeps the rest of the property, where
        // accepting it would have refused every imported value
        if (orientdbProperty.min != null)
          try {
            property.setMin(orientdbProperty.min.toString());
          } catch (final IllegalArgumentException e) {
            logger.logLine(1, "- Ignoring the MIN of '%s.%s': %s", t.getName(), entry.getKey(), e.getMessage());
          }

        if (orientdbProperty.max != null)
          try {
            property.setMax(orientdbProperty.max.toString());
          } catch (final IllegalArgumentException e) {
            logger.logLine(1, "- Ignoring the MAX of '%s.%s': %s", t.getName(), entry.getKey(), e.getMessage());
          }

        // ...and so is a pattern this type has no text for (#9808)
        if (orientdbProperty.regexp != null)
          try {
            property.setRegexp(orientdbProperty.regexp);
          } catch (final IllegalArgumentException e) {
            logger.logLine(1, "- Ignoring the REGEXP of '%s.%s': %s", t.getName(), entry.getKey(), e.getMessage());
          }

        // ...and so is a default the property's type cannot hold (#12040): the property stays, without the default that would
        // have failed every record of the type
        if (orientdbProperty.defaultValue != null)
          try {
            if (setImportedDefaultValue(property, orientdbProperty.defaultValue))
              logger.logLine(2,
                  "- Imported the default value '%s' of '%s.%s' as a string literal, because OrientDB stores a default as a"
                      + " plain value while ArcadeDB evaluates it as an SQL expression", orientdbProperty.defaultValue,
                  t.getName(), entry.getKey());
          } catch (final SchemaException e) {
            logger.logLine(1, "- Ignoring the DEFAULT of '%s.%s': %s", t.getName(), entry.getKey(), e.getMessage());
          }

      } catch (final Exception e) {
        logger.logLine(1, "- Unknown type '%s', ignoring creation of property in the schema for '%s.%s'",
            orientdbType, t.getName(),
            entry.getKey());
        ++warnings;
      }
    }

    logger.logLine(2, "- Created type '%s' which extends from %s with the following properties %s", className,
        classInfo.superClasses, classInfo.properties);
  }

  /**
   * OrientDB stores a property default as a plain value, so a bare {@code active} means the literal string "active".
   * ArcadeDB evaluates a String default as an SQL expression, where a bare token is a field reference and is rejected
   * (issue #6134). Import it as written first, so {@code sysdate()}, numbers and already-quoted strings keep their
   * meaning, and fall back to quoting it as a string literal, which is what OrientDB means by a bare token. Before
   * #6134 such a default was accepted and then silently evaluated to null on every record of the imported type.
   *
   * @return true if the value had to be quoted as a string literal to be accepted
   */
  static boolean setImportedDefaultValue(final Property property, final Object defaultValue) {
    // A default of the imported database is not refused for its length
    final long outerLength = StatementLengthLimit.allow(Long.MAX_VALUE);
    try {
      property.setDefaultValue(defaultValue);
      return false;
    } catch (final SchemaException e) {
      property.setDefaultValue("\"" + BaseExpression.encode(defaultValue.toString()) + "\"");
      return true;
    } finally {
      StatementLengthLimit.restore(outerLength);
    }
  }

  private int getClassType(final List<String> list) {
    int type = 0;
    for (int i = 0; type == 0 && i < list.size(); ++i) {
      final String su = list.get(i);
      if ("V".equals(su)) {
        type = 1;
        break;
      } else if ("E".equals(su)) {
        type = 2;
        break;
      }

      final OrientDBClass c = classes.get(su);
      if (c != null && !c.superClasses.isEmpty())
        type = getClassType(c.superClasses);
    }
    return type;
  }

  private void parseClusters() throws IOException {
    reader.beginArray();
    while (reader.hasNext()) {
      reader.beginObject();

      String clusterName = null;
      int clusterId = -1;

      while (reader.hasNext()) {
        switch (reader.nextName()) {
          case "name":
            clusterName = reader.nextString();
            break;

          case "id":
            clusterId = reader.nextInt();
            break;

          default:
            reader.skipValue();
        }

        if (clusterName != null && clusterId > -1) {
          clusterName = null;
          clusterId = -1;
          skipUntilEndOfObject(reader, END_OBJECT);

          if (reader.peek() != BEGIN_OBJECT)
            break;
          reader.beginObject();
        }
      }
      reader.endObject();
    }
    reader.endArray();
  }

  private void parseDatabaseInfo() throws IOException {
    reader.beginObject();

    switch (reader.nextName()) {
      case "name":
        databaseName = reader.nextString();
        break;

      default:
        reader.skipValue();
    }

    skipUntilEndOfObject(reader, END_OBJECT);
    reader.endObject();
  }

  private void skipUntilEndOfObject(final JsonReader reader, final JsonToken token) throws IOException {
    while (reader.hasNext()) {
      final JsonToken t = reader.peek();
      reader.skipValue();

      if (t == token)
        return;
    }
  }

//  private void skipUntilPropertyName(final JsonReader reader, final String propertyName) throws IOException {
//    while (reader.hasNext()) {
//      final JsonToken t = reader.peek();
//
//      if (t == NAME) {
//        if (reader.nextName().equals(propertyName))
//          return;
//      } else
//        reader.skipValue();
//    }
//  }

  private void syntaxError(final String s) {
    logger.errorLine("Syntax error: " + s);
    error = true;
    printHelp();
  }

  private void printHeader() {
    logger.logLine(1, Constants.PRODUCT + " " + Constants.getVersion() + " - OrientDB Importer");
  }

  private void printHelp() {
    logger.errorLine("Use:");
    logger.errorLine("-d <database-path>: create a database from the OrientDB export");
    logger.errorLine("-i <input-file>: path to the OrientDB export file. The default name is export.json.gz");
    logger.errorLine("""
        -s <security-file>: path to the security file generated from OrientDB users to use in ArcadeDB \
        server""");
    logger.errorLine("-v <verbose-level>: 0 = error only, 1 = main steps, 2 = detailed steps, 3 = everything");
  }

  private boolean checkForNullIndexes(final Map<String, Object> properties, final DocumentType type) {
    boolean valid = true;
    final Collection<TypeIndex> indexes = type.getAllIndexes(true);
    for (final Index index : indexes) {
      if (index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.ERROR) {
        final String indexedPropName = index.getPropertyNames().getFirst();
        final Object value = properties.get(indexedPropName);
        if (value == null) {
          ++skippedRecordBecauseNullKey;
          ++errors;

          if (settings.verboseLevel < 3 && skippedRecordBecauseNullKey == 100)
            logger.logLine(2,
                """
                - Skipped 100 records where indexed field is null and the index is not accepting NULLs. Not \
                reporting further case to reduce the output""");
          else if (settings.verboseLevel > 2 || skippedRecordBecauseNullKey < 100)
            logger.logLine(2, """
                    - Skipped record %s because indexed field '%s' is null and the index is not accepting \
                    NULLs""",
                properties, indexedPropName);

          valid = false;
        }
      }
    }

    return valid;
  }

  private void incrementRecordByClass(final String className) {
    final Long recordsByClass = totalRecordByType.computeIfAbsent(className, k -> 0L);
    totalRecordByType.put(className, recordsByClass + 1);
  }
}
