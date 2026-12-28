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
package com.arcadedb.integration.importer.format;

import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.DocumentValidator.LinkTargetTypeDeferral;
import com.arcadedb.database.DocumentValidator.ReadonlyDeferral;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.ImmutableEmbeddedDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.database.Record;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.bucketselectionstrategy.PartitionedBucketSelectionStrategy;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.timeseries.ColumnDefinition;
import com.arcadedb.engine.timeseries.DownsamplingTier;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.engine.timeseries.TimeSeriesGateway;
import com.arcadedb.engine.timeseries.TimeSeriesStorableRows;
import com.arcadedb.engine.timeseries.codec.TimeSeriesCodec;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TypeAlreadyExistsException;
import com.arcadedb.index.CompressedRID2RIDIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract.NULL_STRATEGY;
import com.arcadedb.integration.exporter.format.JsonlExporterFormat;
import com.arcadedb.integration.importer.AnalyzedEntity.EntityType;
import com.arcadedb.integration.importer.AnalyzedSchema;
import com.arcadedb.integration.importer.ConsoleLogger;
import com.arcadedb.integration.importer.ImportException;
import com.arcadedb.integration.importer.ImporterContext;
import com.arcadedb.integration.importer.ImporterSettings;
import com.arcadedb.integration.importer.ImporterTransactions;
import com.arcadedb.integration.importer.Parser;
import com.arcadedb.integration.importer.SourceSchema;
import com.arcadedb.integration.misc.ValueTypeHints;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.LocalEdgeType;
import com.arcadedb.schema.LocalProperty;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.TimeSeriesType;
import com.arcadedb.schema.TimeSeriesTypeBuilder;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeBuilder;
import com.arcadedb.schema.TypeColumnarIndexBuilder;
import com.arcadedb.schema.TypeFullTextIndexBuilder;
import com.arcadedb.schema.TypeLSMSparseVectorIndexBuilder;
import com.arcadedb.schema.TypeLSMVectorIndexBuilder;
import com.arcadedb.schema.TypeModifier;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.serializer.json.NonFiniteNumbers;
import com.arcadedb.utility.FileUtils;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

/**
 * Reads a logical (JSONL) export back into a database: the schema line, then the documents, vertices, edges and
 * TIMESERIES sample chunks {@code JsonlExporterFormat} wrote.
 * <p>
 * <b>Embedded only, like every other importer format</b> (issue #7701). The target is a {@code DatabaseInternal}
 * from {@link #load} down, and {@code AbstractImporter} opens it with a local {@code DatabaseFactory}, so this
 * class cannot drive a {@code RemoteDatabase} for a TIMESERIES sample - {@link #loadTimeSeriesSamples} writes
 * through {@code LocalTimeSeriesType.getEngine()} - nor for a document, a vertex or an edge.
 * <p>
 * That is not a gap in what a remote CLIENT can do, because the restore it needs is a statement rather than a
 * library: {@code IMPORT DATABASE '<url>'} is ordinary SQL, so a {@code RemoteDatabase} issues it like any other
 * command and the server runs this importer against its own embedded database. {@code CREATE TIMESERIES TYPE}
 * carries the per-column codecs (issue #7689) and the column ORDER (issue #7702) that a TIMESERIES restore needs,
 * so the type it rebuilds on that path is the one the export recorded.
 * {@code RemoteTimeSeriesIT.LogicalRestore} drives the whole round trip through remote handles only.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class JsonlImporterFormat extends AbstractImporterFormat {

  private ConsoleLogger          logger;
  private CompressedRID2RIDIndex ridIndex;

  // Rows written before ALTER PROPERTY can exceed the current length or have more fractional digits.
  private final List<DeferredModifier> deferredModifiers = new ArrayList<>();

  // Issue #6460: LINK / LIST-of-LINK / MAP-of-LINK property values are remapped through ridIndex as soon as they are
  // loaded (loadProperties() below). A value that cannot be resolved yet - it references a record appearing LATER in
  // the source stream - is a forward reference: the referenced record's old-to-new RID mapping does not exist yet.
  // Rather than leaving it silently wrong (the original bug) or failing the whole record, the record's own new RID
  // and, per still-unresolved property, the OLD/source RID value(s) that failed to resolve are remembered here and
  // revisited in a reconciliation pass once the entire file has been read and every RID mapping is known (see
  // reconcileUnresolvedLinks()).
  //
  // Issue #6795: the value used to be just the set of unresolved PROPERTY NAMES, so reconciliation re-applied
  // ridIndex to every RID element of a LIST/MAP property, including ones pass 1 already resolved. On a normal
  // same-schema restore the source and target RID spaces overlap, so an already-correct element (now holding its
  // NEW target RID) could equal another record's OLD source RID and get silently re-pointed a second time.
  // Recording the specific old-source RIDs left unresolved lets reconciliation touch only those elements.
  //
  // Issue #10201: each unresolved link is recorded with its exact PATH inside the property (a list position, a map key, an
  // embedded document's property, at any depth), so reconciliation rewrites that element and nothing else, and a link whose
  // target never arrives - deleted before the export, or left out of it - is set to null instead of being left on its old
  // RID, which after the import names another record.
  //
  // Issue #15981: until then the record holds a stand-in for the link (see standInOf), never the source RID: that one can be the
  // identity another record of this database has by now, and a UNIQUE index over the property then met the same key twice.
  private final Map<RID, List<PendingLink>> pendingLinkReconciliation = new HashMap<>();

  // The mappings of the record being loaded, published once it landed (see stageRecord)
  private RID               stagedOldRid;
  private RID               stagedNewRid;
  private List<PendingLink> stagedUnresolvedLinks;

  /** A link that pass 1 could not resolve: where it is in the record, and the source RID the record holds the stand-in of. */
  private record PendingLink(String property, Object[] path, RID oldRid) {
  }

  // Issue #16009: a record whose type is partitioned on a link goes to the bucket the link hashes to, so the stand-in of a link that
  // waits for its target would choose the wrong one, and the engine refuses to change the link afterwards. Such a record is not
  // created until the targets of its partition key have their new identity: its line is kept here, and so is the one of an edge with a
  // vertex that is kept. They are created as soon as what they wait for lands (see importReadyRecords), the ones still waiting at the
  // end of the file by importWaitingRecords. The other links of the record go through pendingLinkReconciliation as usual.
  /** Every record that waits, in the order of the file. */
  private final Set<WaitingRecord>             waitingRecords      = new LinkedHashSet<>();
  /** The records that wait, by source RID. */
  private final Map<RID, WaitingRecord>        waitingRecordsByRid = new HashMap<>();
  /** By the source RID of a record that has not landed, the records that wait for it. */
  private final Map<RID, List<WaitingRecord>>  waitersByRid        = new LinkedHashMap<>();
  /** The records that wait for nothing any more, still among {@link #waitingRecords} until their turn comes. */
  private final ArrayDeque<WaitingRecord>      readyRecords        = new ArrayDeque<>();

  /** A record of the file that is not created yet. Compared by identity. */
  private static final class WaitingRecord {
    private final String       recordType;
    /** The line of the file, parsed again when the record is created: the text takes less memory than the parsed object. */
    private final String       line;
    /** Null for a lightweight edge, which no link can name. */
    private final RID          sourceRid;
    private final String       typeName;
    /** The partition key with a link the record waits for, null for an edge that waits for its vertices only. */
    private final List<String> partitionKey;
    /** The source RIDs of the records it waits for. */
    private final Set<RID>     waitsFor;

    private WaitingRecord(final String recordType, final String line, final RID sourceRid, final String typeName,
        final List<String> partitionKey, final Set<RID> waitsFor) {
      this.recordType = recordType;
      this.line = line;
      this.sourceRid = sourceRid;
      this.typeName = typeName;
      this.partitionKey = partitionKey;
      this.waitsFor = waitsFor;
    }
  }

  /** What every record of one {@link #load} is imported with; the last two are the arguments of {@link ImporterTransactions}. */
  private record LoadScope(DatabaseInternal database, ImporterContext context, ImporterSettings settings, boolean skipOnRowError,
                           boolean ownsTransaction, boolean[] txOpen, TransactionContext[] ownTx) {
  }

  /** Stands in a copy of a list for an element to take out of it, until the list's links are all resolved. */
  private static final Object MISSING_ELEMENT = new Object();

  /**
   * The batch when no {@code -commitEvery} is given. Smaller than {@link ImporterSettings#commitEvery}'s 5,000 on purpose: under HA
   * one transaction is one replicated entry, with a size limit, so a larger default could refuse an import of large records that
   * works today, and a caller that builds the importer without settings has no way to lower it.
   */
  private static final int DEFAULT_COMMIT_EVERY = 1_000;

  /** The most buckets one type creation takes: the rest of an exported type's buckets are added after it exists. */
  private static final int MAX_BUCKETS_PER_CREATION = 32;

  /** How the first line of an ArcadeDB export opens after its <code>{</code>, see {@link #opensExportHeader}. */
  private static final String EXPORT_HEADER_HEAD =
      "\"t\":\"info\",\"c\":{\"description\":\"" + JsonlExporterFormat.EXPORT_DESCRIPTION + "\"";

  /**
   * The records - or TIMESERIES samples - of one transaction in "abort" mode: {@code -commitEvery} when the caller gives it, or 1
   * when that is zero or less, which leaves no batch to fill, as for CSV and JSON. Otherwise {@link #DEFAULT_COMMIT_EVERY}.
   * For TIMESERIES samples the count only decides when the importer's outer transaction commits:
   * {@code TimeSeriesEngine.appendSamples} commits each {@code ts} line on its own.
   */
  private int commitEvery;

  /**
   * TIMESERIES samples appended since the last commit. One {@code "ts"} line carries a whole chunk of samples
   * (up to {@code JsonlExporterFormat}'s own chunk size), so counting LINES the way {@code context.parsed} does
   * would let a thousand such lines - a million samples - pile into a single transaction's WAL and dirty pages
   * before it commits. Counted apart, so a chunk weighs what it actually costs.
   */
  private int timeSeriesSamplesSinceCommit;

  /**
   * The exported schema object, kept from the {@code "schema"} line so the schema-level members - triggers,
   * materialized views, continuous aggregates, function libraries and extensions - can be restored once the RECORDS
   * are in (issue #7886).
   * <p>
   * After the records, not with the types, and that ordering is the point. A trigger restored first fires on every
   * record the import then loads, re-applying by hand what the source database had already applied and written into
   * the very export being restored. A materialized view or continuous aggregate restored first is maintained
   * incrementally against rows that are arriving for the second time, on top of the backing type the export
   * restores as an ordinary type with its own rows. Both members are definitions the restore reinstates, not work
   * it repeats.
   */
  private JSONObject importedSchema;

  /** The property defaults of the schema line, set after the records by {@link #restoreDeferredDefaults} (issue #14642). */
  private final List<DeferredDefault> deferredDefaults = new ArrayList<>();

  private record DeferredDefault(String type, String property, Object value) {
  }

  private record DeferredModifier(String type, String property, Object value) {
  }

  @Override
  public void load(SourceSchema sourceSchema,
      EntityType entityType,
      Parser parser,
      DatabaseInternal database,
      ImporterContext context,
      ImporterSettings settings) throws IOException {

    logger = new ConsoleLogger(settings.verboseLevel);

    logger.logLine(2, "Start importing... ");

    // Governs the commit granularity below (see the loop): skip mode needs one record per transaction so a
    // failed record's rollback can never discard an earlier, already-successful one riding in the same batch.
    final boolean skipOnRowError = settings.isSkipOnRowError();

    // "skip" mode commits/rolls back per record, so it must own the transaction outright - exactly like
    // CSVImporterFormat/JSONImporterFormat (see ImporterSettings#isSkipOnRowError() and
    // ImporterSettings#newExclusiveTransactionRequiredException()). Checked eagerly, before touching the database
    // at all, so a caller-managed transaction's pending work is never at risk (issue #6561).
    if (skipOnRowError && context.callerTransactionActiveOnEntry)
      throw ImporterSettings.newExclusiveTransactionRequiredException();

    // Whether the transaction the loop below will use belongs to the import, as opposed to predating it, and so
    // whether the periodic commit, the rollback and the trailing commit may resolve it. Resolved once, here, rather
    // than by re-reading callerTransactionActiveOnEntry at each of the three gates: the answer also depends on the
    // transaction still being live, and after the begin() below one always is. Nothing between this line and that
    // begin() touches the database, so this reading is the state that begin() will see (issue #7328).
    final boolean ownsTransaction = context.importOwnsTransaction(database);

    // The transaction this loop pushed, resolved only through ImporterTransactions, the protocol every importer row loop shares
    // (issue #11271): a commit refused before it starts - a rollback-only transaction, a terminated statement, a server that
    // stopped accepting writes - leaves it active, and only the handler that proves it is still the loop's own may roll it back.
    // It used to be committed in a finally with no handler after it, so the refusal stranded it on the caller's thread, where it
    // swallowed the caller's next begin()/commit() pair, and the finally then committed it a second time. Never set when the
    // caller owns the transaction: every commit and rollback below is then a no-op, and the caller decides.
    final boolean[] txOpen = { false };
    final TransactionContext[] ownTx = { null };
    final LoadScope scope = new LoadScope(database, context, settings, skipOnRowError, ownsTransaction, txOpen, ownTx);
    final long danglingLinksBefore = context.danglingLinks.get();

    try (final InputStreamReader inputFileReader = new InputStreamReader(parser.getInputStream(),
        DatabaseFactory.getDefaultCharset())) {
      context.startedOn = System.currentTimeMillis();
      final BufferedReader reader = new BufferedReader(inputFileReader);

      ridIndex = new CompressedRID2RIDIndex(database, 1000, 1000);
      pendingLinkReconciliation.clear();
      discardStagedRecord();
      waitingRecords.clear();
      waitingRecordsByRid.clear();
      waitersByRid.clear();
      readyRecords.clear();
      timeSeriesSamplesSinceCommit = 0;
      commitEvery = settings.options.containsKey("commitEvery") ? Math.max(1, settings.commitEvery) : DEFAULT_COMMIT_EVERY;
      importedSchema = null;
      deferredDefaults.clear();
      deferredModifiers.clear();

      // A transaction already active although the import owns it is the importer's own ambient one, not the caller's: adopted
      // as the loop's, as it always was, rather than nested under (a TIMESERIES type's creation nests transactions of its own,
      // and one more level reaches the nesting limit)
      if (ownsTransaction) {
        if (database.isTransactionActive()) {
          txOpen[0] = true;
          ownTx[0] = ImporterTransactions.currentTransaction(database);
        } else
          ImporterTransactions.beginOwnTransaction(database, txOpen, ownTx);
      }

      String line;
      while ((line = reader.readLine()) != null) {

        // CHECKED BEFORE ANYTHING ELSE IN THE LOOP BODY, NOT ONLY AT THE BOTTOM: THE -onRowError skip 'continue'
        // BELOW BYPASSES A CHECK PLACED AFTER IT, SO A RUN OF MALFORMED LINES BEING SKIPPED COULD KEEP READING
        // PAST parsingLimitBytes'S BUDGET FOR AS LONG AS THE BAD LINES KEEP COMING. parser.getPosition() (NOT
        // xmlReader.getLocation().getCharacterOffset()-STYLE PRECISION, WHICH HAS NO EQUIVALENT HERE): THE
        // UNDERLYING BufferedReader DOES ITS OWN READ-AHEAD, SO THE SAME "BUDGET AS COARSE AS ONE BUFFER FULL"
        // CAVEAT XML's ANALYZE()/LOAD() COMMENTS DESCRIBE APPLIES TO THIS CHECK TOO.
        if (settings.parsingLimitBytes > 0 && parser.getPosition() > settings.parsingLimitBytes)
          break;

        final JSONObject jsonLine = new JSONObject(line);
        importRecord(scope, jsonLine.getString("t"), line, jsonLine, false);
        importReadyRecords(scope);

        // SAME CAP AND SAME '>=' AS XMLImporterFormat.load() (ISSUE #7341): context.parsed IS INCREMENTED ONCE PER
        // RECORD, SO STOPPING ONCE IT REACHES THE LIMIT IMPORTS EXACTLY -parsingLimitEntries RECORDS, NOT ONE MORE
        // (#7482). KEPT AS A POST-PROCESSING CHECK, UNLIKE parsingLimitBytes ABOVE: THE RECORD THAT TRIPS THIS CAP
        // IS MEANT TO STILL LAND, THE SAME WAY XML's DOES. A RECORD THAT WAITS HAS BEEN READ TOO, AND IS COUNTED AS PARSED ONCE IT LANDS.
        if (settings.parsingLimitEntries > 0 && context.parsed.get() + waitingRecords.size() >= settings.parsingLimitEntries) {
          // Skip mode can refuse some of the records that wait: the reading goes on for as many
          importWaitingRecords(scope);
          if (context.parsed.get() >= settings.parsingLimitEntries)
            break;
        }
      }

      // Before the links are resolved: a link to a record that still waits is a forward reference like any other
      importWaitingRecords(scope);

      // Issue #6460: resolve any LINK / LIST-of-LINK / MAP-of-LINK property values that were still forward
      // references when their owning record was loaded (see the field comment on pendingLinkReconciliation).
      // Every RID mapping is known by now, so this is the only point where they can be reliably fixed up.
      reconcileUnresolvedLinks(database, context, skipOnRowError, ownsTransaction, txOpen, ownTx);
      warnAboutDanglingLinks(context, danglingLinksBefore);

      // After every record, as the members below: a default is a rule for the records written from now on, not a value of the
      // records the export holds (issue #14642)
      restoreDeferredDefaults(database, context);
      restoreDeferredModifiers(database);

      // LAST, after every record has landed and every forward link has been reconciled - see the field comment on
      // importedSchema for why these five members cannot be restored alongside the types (issue #7886).
      restoreSchemaMembers(database, context);

      // Inside the try, not in a finally (issue #11271): a refusal reaches the catch below, which finds the flag restored and
      // rolls back. A transaction that predates this import is never ours to commit, on success or on failure (issue #6561):
      // the flag was never set for it, so this is then a no-op
      ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
    } catch (final IOException | RuntimeException e) {
      // Any failure in default "abort" mode fails the whole import loudly (issue #6468), the ones raised outside a record's
      // handler (a malformed line, a refused commit) included: rolling back the in-flight batch, rather than committing it, is
      // what keeps a partial import from masquerading as a successful one, and a transaction that is not the loop's own - the
      // caller's - is left alone
      ImporterTransactions.rollbackOwnTransaction(database, txOpen, ownTx);
      restoreDeferredDefaultsAfterFailure(database, context, e);
      restoreDeferredModifiersAfterFailure(database, e);
      throw e;
    } catch (final ClassNotFoundException e) {
      ImporterTransactions.rollbackOwnTransaction(database, txOpen, ownTx);
      restoreDeferredDefaultsAfterFailure(database, context, e);
      restoreDeferredModifiersAfterFailure(database, e);
      throw new RuntimeException(e);
    }
    context.lastLapOn = System.currentTimeMillis();
  }

  /**
   * Imports one line of the file, or sets it aside when the bucket of its record depends on records that have not landed yet.
   *
   * @param waited whether the record was set aside before: what it waited for and did not land never will
   */
  private void importRecord(final LoadScope scope, final String recordType, final String line, final JSONObject jsonLine,
      final boolean waited) {
    final DatabaseInternal database = scope.database();
    final ImporterContext context = scope.context();

    // The counters a record bumps before its commit, which a skipped record must not leave bumped
    final long createdDocumentsBefore = context.createdDocuments.get();
    final long createdVerticesBefore = context.createdVertices.get();
    final long createdEdgesBefore = context.createdEdges.get();
    final long createdSamplesBefore = context.createdTimeSeriesSamples.get();
    final long danglingLinksBefore = context.danglingLinks.get();

    try {
      if (!waited && setAside(database, recordType, line, jsonLine))
        return;

      switch (recordType) {
      case "schema" -> loadSchema(database, context, scope.settings(), jsonLine.getJSONObject("c"));
      case "d" -> loadDocument(database, context, jsonLine.getJSONObject("c"));
      case "v" -> loadVertex(database, context, jsonLine.getJSONObject("c"));
      case "e" -> loadEdge(database, context, jsonLine.getJSONObject("c"));
      case "ts" -> loadTimeSeriesSamples(database, context, jsonLine.getJSONObject("c"), scope.skipOnRowError());
      }

      // Skip mode commits every record on its own, INSIDE the record's handler: a commit refused for this record (a
      // duplicate key is only found at commit time) is a row error like any other, skipped and counted, where it used to
      // abort the whole import from outside the handler
      if (scope.skipOnRowError()) {
        ImporterTransactions.commitOwnTransaction(database, scope.txOpen(), scope.ownTx()[0]);
        ImporterTransactions.beginOwnTransaction(database, scope.txOpen(), scope.ownTx());
        timeSeriesSamplesSinceCommit = 0;
      }

      // The record is in: its mappings become visible to the records after it (see stageRecord)
      publishStagedRecord();
    } catch (final Exception e) {
      discardStagedRecord();
      reportRecordError(scope, recordType, line, e);

      // -onRowError skip: a failed record must leave no partial write behind for a later periodic commit to
      // durably persist - e.g. a vertex whose save() succeeded but whose RID-map bookkeeping then failed would
      // otherwise sit in the database uncounted and unreachable by ridIndex, silently cascading into every edge
      // that references it (the exact mechanism issue #6468 describes). Rolling back only this record's own
      // uncommitted work - never the batch - is what makes that guarantee hold. Skip mode always owns the
      // transaction (see the guard in load()), so the loop's own is the one there is to roll back.
      ImporterTransactions.rollbackOwnTransaction(database, scope.txOpen(), scope.ownTx());
      ImporterTransactions.beginOwnTransaction(database, scope.txOpen(), scope.ownTx());
      timeSeriesSamplesSinceCommit = 0;
      context.createdDocuments.set(createdDocumentsBefore);
      context.createdVertices.set(createdVerticesBefore);
      context.createdEdges.set(createdEdgesBefore);
      context.createdTimeSeriesSamples.set(createdSamplesBefore);
      context.danglingLinks.set(danglingLinksBefore);
      return;
    }

    context.parsed.incrementAndGet();

    // The default "abort" mode keeps the coarser periodic commit for throughput, since any failure there aborts
    // and rolls back the whole in-flight batch anyway (see the catch in load()); skip mode committed above. Neither
    // runs at all when the caller already owns the active transaction (skip mode never reaches here - see the
    // guard in load()): a caller-managed transaction is never ours to commit piecemeal, only to accumulate into and
    // hand back to whoever owns it (issue #6561). ownsTransaction is that question, answered once in load().
    if (scope.ownsTransaction() && !scope.skipOnRowError() && (context.parsed.get() % commitEvery == 0
        || timeSeriesSamplesSinceCommit >= commitEvery)) {
      ImporterTransactions.commitOwnTransaction(database, scope.txOpen(), scope.ownTx()[0]);
      ImporterTransactions.beginOwnTransaction(database, scope.txOpen(), scope.ownTx());
      timeSeriesSamplesSinceCommit = 0;
    }
  }

  /**
   * Every per-record failure (document/vertex/edge, and a broken schema entry too) funnels through here, issue #6468: logging, error
   * counting and the abort/skip decision live in ONE place instead of being duplicated at each call site, which is also what keeps
   * them from drifting out of sync with each other. Returns only under {@code -onRowError skip}.
   */
  private void reportRecordError(final LoadScope scope, final String recordType, final String line, final Exception e) {
    LogManager.instance().log(this, Level.SEVERE, "Error on importing '%s' record: %s", e, recordType, line);
    scope.context().errors.incrementAndGet();
    if (!scope.skipOnRowError())
      throw new ImportException("Error on importing '" + recordType + "' record", e);
  }

  /**
   * Sets a record aside when it cannot be created yet: a link of its partition key names a record that has not landed, or it is an
   * edge of a vertex that is set aside itself (issue #16009).
   *
   * @return false when the record can be created now
   */
  private boolean setAside(final DatabaseInternal database, final String recordType, final String line, final JSONObject jsonLine) {
    final boolean isEdge = "e".equals(recordType);
    if (!isEdge && !"v".equals(recordType) && !"d".equals(recordType))
      return false;

    final JSONObject record = jsonLine.getJSONObject("c");
    final DocumentType type = database.getSchema().getType(record.getString("t"));
    final Set<RID> waitsFor = new LinkedHashSet<>(0);

    List<String> partitionKey = null;
    if (type.getBucketSelectionStrategy() instanceof PartitionedBucketSelectionStrategy partitioned) {
      for (final PendingLink link : unresolvedLinksOf(database, type, record, partitioned.getProperties()))
        waitsFor.add(link.oldRid());
      if (!waitsFor.isEmpty())
        partitionKey = partitioned.getProperties();
    }

    if (isEdge && !waitingRecordsByRid.isEmpty())
      for (final String endpoint : new String[] { "o", "i" }) {
        final RID vertex = new RID(record.getString(endpoint));
        if (waitingRecordsByRid.containsKey(vertex))
          waitsFor.add(vertex);
      }

    if (waitsFor.isEmpty())
      return false;

    final String sourceRid = type instanceof EdgeType edgeType ?
        edgeType.isLightweight() ? null : record.getString("r", null) :
        record.getString("r");
    final WaitingRecord waiting = new WaitingRecord(recordType, line, sourceRid != null ? new RID(sourceRid) : null, type.getName(),
        partitionKey, waitsFor);
    waitingRecords.add(waiting);
    if (waiting.sourceRid != null)
      waitingRecordsByRid.put(waiting.sourceRid, waiting);
    for (final RID target : waitsFor)
      waitersByRid.computeIfAbsent(target, rid -> new ArrayList<>(1)).add(waiting);
    return true;
  }

  /** The links in the properties {@code names} of a record of the file whose targets have not landed. */
  private List<PendingLink> unresolvedLinksOf(final DatabaseInternal database, final DocumentType type, final JSONObject record,
      final List<String> names) {
    final JSONObject properties = record.getJSONObject("p");
    final JSONObject selected = new JSONObject();
    for (final String name : names)
      if (!properties.isNull(name))
        selected.put(name, properties.get(name));
    if (selected.isEmpty())
      return List.of();

    final JSONObject hints = record.getJSONObject(ValueTypeHints.KEY, null);
    return remapLinkProperties(type, json2map(database, selected, hints), hints);
  }

  /** Tells the records that wait for {@code sourceRid} that they do not any more: it landed, or it never will. */
  private void stopWaitingFor(final RID sourceRid) {
    final List<WaitingRecord> waiters = waitersByRid.remove(sourceRid);
    if (waiters == null)
      return;
    for (final WaitingRecord waiter : waiters) {
      waiter.waitsFor.remove(sourceRid);
      // One that waited for itself was refused, and is not among the waiting ones any more
      if (waiter.waitsFor.isEmpty() && waitingRecords.contains(waiter))
        readyRecords.add(waiter);
    }
  }

  private void removeWaitingRecord(final WaitingRecord record) {
    waitingRecords.remove(record);
    if (record.sourceRid != null)
      waitingRecordsByRid.remove(record.sourceRid, record);
  }

  /**
   * Creates the records that waited for the one that has just landed, then the ones that waited for these. Done after every line
   * rather than at the end of the file, so that the edges, the last records of an export, find the vertices that waited for a
   * document and are created in the order of the file.
   */
  private void importReadyRecords(final LoadScope scope) {
    WaitingRecord record;
    while ((record = readyRecords.poll()) != null) {
      removeWaitingRecord(record);
      importRecord(scope, record.recordType, record.line, new JSONObject(record.line), true);
      // Nothing to do when it landed, see publishStagedRecord. Skipped or vetoed, it never will
      stopWaitingFor(record.sourceRid);
    }
  }

  /**
   * Creates the records that still wait when the file has been read, or its limit reached. The ones that wait for a record that is not in the file are
   * created without that link (see {@link #clearMissingPartitionLinks}). What is left then waits, directly or not, for a record that
   * waits for itself: no bucket is right for that one, whose identity depends on its bucket and the other way round, so it is a row
   * error, and the records that wait for it are created as if it was not in the file.
   */
  private void importWaitingRecords(final LoadScope scope) {
    for (final RID target : new ArrayList<>(waitersByRid.keySet()))
      if (!waitingRecordsByRid.containsKey(target))
        stopWaitingFor(target);
    importReadyRecords(scope);

    // Every record left waits for another one that waits, so following them from any record ends on one of the path already. The path
    // is kept from one refusal to the next: a record of it that landed had the ones after it land before
    final List<WaitingRecord> path = new ArrayList<>();
    final Map<WaitingRecord, Integer> positions = new HashMap<>();
    while (!waitingRecords.isEmpty()) {
      while (!path.isEmpty() && !waitingRecords.contains(path.getLast()))
        positions.remove(path.removeLast());

      WaitingRecord record = path.isEmpty() ? waitingRecords.iterator().next() : firstAwaitedBy(path.getLast());
      while (positions.putIfAbsent(record, path.size()) == null) {
        path.add(record);
        record = firstAwaitedBy(record);
      }
      // The error is about a partition key: an edge that waits for a vertex only is followed by that vertex, which has one
      while (record.partitionKey == null)
        record = firstAwaitedBy(record);
      for (final int position = positions.get(record); path.size() > position; )
        positions.remove(path.removeLast());

      removeWaitingRecord(record);
      reportRecordError(scope, record.recordType, record.line, new ImportException(
          "Cannot import the record " + record.sourceRid + " of type '" + record.typeName + "': its partition key " + record.partitionKey
              + " links to the record itself, directly or through the partition keys of other records. The bucket of the record "
              + "depends on the identity of the linked one, which is not known before the record has a bucket"));
      stopWaitingFor(record.sourceRid);
      importReadyRecords(scope);
    }
  }

  private WaitingRecord firstAwaitedBy(final WaitingRecord record) {
    return waitingRecordsByRid.get(record.waitsFor.iterator().next());
  }

  /**
   * Creates the type on the buckets of the export: as many (issue #10201) and under the same names (issue #14643). An export
   * that lists no bucket at all (written before #10201) leaves the count to the builder; a type exported with no bucket still
   * gets none.
   * <p>
   * Buckets named as a creation names them, {@code <type>_<n>}, are left to the builder, which makes them with the type in one
   * schema change and takes them back when the type is refused. Only a type on buckets of other names is built on bucket
   * instances, see {@link #createTypeOnNamedBuckets}.
   * <p>
   * A bucket a type of the database owns is not found out here: {@link #checkExportedBucketsAreFree} refused it before the first
   * type of the schema line was made.
   */
  private static <T extends DocumentType> T createTypeOnExportedBuckets(final Schema schema, final TypeBuilder<T> builder,
      final String typeName, final JSONArray bucketNames) {
    if (bucketNames == null)
      return builder.create();

    final int exportedBuckets = bucketNames.length();
    final String autoNamePrefix = FileUtils.encode(typeName, schema.getEncoding()) + "_";
    for (int i = 0; i < exportedBuckets; ++i)
      if (!(autoNamePrefix + i).equals(bucketNames.getString(i)))
        return createTypeOnNamedBuckets(schema, builder, typeName, bucketNames);

    // At most what one creation takes: the buckets past it are added after the type exists
    final T created = builder.withTotalBuckets(Math.min(exportedBuckets, MAX_BUCKETS_PER_CREATION)).create();
    for (int i = created.getBuckets(false).size(); i < exportedBuckets; ++i)
      created.addBucket(exportedBucket(schema, typeName, bucketNames.getString(i), null));
    return created;
  }

  /**
   * Creates the type on buckets found or made by the names of the export. ONE schema change for the buckets and the type, as
   * the builder gives a type that makes its own buckets (issue #10537): each bucket made on its own would be a schema
   * publication of its own, and under HA a Raft entry of its own. Nothing in the frame waits for the async workers: the type
   * is created with no super type and no UNIQUE constraint, which the passes after this one add.
   * <p>
   * The builder is given EVERY bucket, however many: the limit of one creation is on the buckets the builder makes itself, not on
   * the ones it is handed. It then asks whether each of them is free before it registers the type, and takes the type back when
   * something refuses after that, so a refusal never leaves a type on some of its buckets. What it does not take back is the
   * buckets it was given, so the ones made here are dropped here.
   */
  private static <T extends DocumentType> T createTypeOnNamedBuckets(final Schema schema, final TypeBuilder<T> builder,
      final String typeName, final JSONArray bucketNames) {
    final int exportedBuckets = bucketNames.length();
    final List<String> madeHere = new ArrayList<>(exportedBuckets);
    final List<T> created = new ArrayList<>(1);

    schema.bulkChange(() -> {
      try {
        final List<Bucket> buckets = new ArrayList<>(exportedBuckets);
        for (int i = 0; i < exportedBuckets; ++i)
          buckets.add(exportedBucket(schema, typeName, bucketNames.getString(i), madeHere));

        created.add(builder.withBuckets(buckets).create());
      } catch (final RuntimeException e) {
        dropBucketsMadeForARefusedType(schema, madeHere, e);
        throw e;
      }
    });
    return created.getFirst();
  }

  /**
   * The bucket the export names: found when the database has it, made otherwise and then recorded in {@code madeHere}, when the
   * caller wants to know. A found one is logged as the builder logs the {@code <type>_<n>} bucket it finds: the records already
   * in it become records of the imported type.
   */
  private static Bucket exportedBucket(final Schema schema, final String typeName, final String name, final List<String> madeHere) {
    final Bucket found = schema.getBucketByNameIfExists(name);
    if (found != null) {
      LogManager.instance().log(JsonlImporterFormat.class, Level.WARNING, "Reusing found bucket '%s' for type '%s'", null, name, typeName);
      return found;
    }
    final Bucket made = schema.createBucket(name);
    if (madeHere != null)
      madeHere.add(name);
    return made;
  }

  /**
   * Drops the buckets made for a type whose creation was refused: the builder has taken the type back and left the buckets it was
   * given where they were. A failure of the drop is added to the refusal as suppressed, which stays the exception the caller sees.
   */
  private static void dropBucketsMadeForARefusedType(final Schema schema, final List<String> madeHere, final RuntimeException refusal) {
    for (final String name : madeHere.reversed())
      try {
        if (schema.existsBucket(name))
          schema.dropBucket(name);
      } catch (final RuntimeException dropFailure) {
        refusal.addSuppressed(dropFailure);
        LogManager.instance().log(JsonlImporterFormat.class, Level.WARNING,
            "Cannot drop the bucket '%s' after the creation of its type was refused (%s): %s", dropFailure, name,
            refusal.getMessage(), dropFailure.getMessage());
      }
  }

  /**
   * Refuses, before the schema line changes anything, a bucket of an exported type that the database cannot give it (issue
   * #14643): one a type of the database owns or uses internally, and a name no bucket can have. Found while the types are
   * created, the refusal would leave the settings and the types listed before this one behind (issue #14644).
   */
  private static void checkExportedBucketsAreFree(final Schema schema, final String typeName, final JSONArray bucketNames) {
    for (int i = 0; i < bucketNames.length(); ++i) {
      final String name = bucketNames.getString(i);
      final Bucket found = schema.getBucketByNameIfExists(name);
      if (found == null) {
        LocalSchema.checkValidBucketName(name);
        continue;
      }

      DocumentType taker = schema.getTypeByBucketId(found.getFileId());
      if (taker == null)
        taker = schema.getInvolvedTypeByBucketId(found.getFileId());
      if (taker != null)
        throw new SchemaException(
            "Cannot import the type '" + typeName + "' on its bucket '" + name + "', because the bucket belongs to the type '"
                + taker.getName() + "' of the database");
    }
  }

  /** Whether loadSchema() creates a type of this exported kind: a case added to its creation switch is added here too. */
  private static boolean isTypeKind(final String typeType) {
    return switch (typeType) {
      case "v", "e", "d", "t" -> true;
      default -> false;
    };
  }

  private void loadSchema(DatabaseInternal database,
      ImporterContext context,
      ImporterSettings settings,
      JSONObject importedSchema) {

    logger.logLine(2, "Loading schema... ");
    final var databaseSchema = database.getSchema();
    final var importedSettings = importedSchema.getJSONObject("settings");
    final var types = importedSchema.getJSONObject("types");

    // Everything that can refuse the schema line without changing anything is checked before its first change (issue #14644): a
    // schema change is not part of the transaction the refusal rolls back, so the settings and the types made before a refusal
    // stayed behind. A type the database already has is refused with the error its creation gives
    final ZoneId zoneId = ZoneId.of(importedSettings.getString("zoneId"));
    for (final String typeName : types.keySet()) {
      if (databaseSchema.existsType(typeName))
        throw new TypeAlreadyExistsException(typeName);
      final String typeType = types.getJSONObject(typeName).getString("type");
      if (!isTypeKind(typeType))
        throw new IllegalStateException("Unexpected value: " + typeType);
      // Check limits before creating even the first type. An invalid export must be retryable after correction.
      final JSONObject properties = types.getJSONObject(typeName).getJSONObject("properties");
      for (final String propertyName : properties.keySet()) {
        final JSONObject property = properties.getJSONObject(propertyName);
        final JSONObject custom = property.getJSONObject("custom", null);
        final Object modifier = custom != null ? custom.get(TypeModifier.CUSTOM_KEY, null) : null;
        if (modifier == null)
          continue;
        if ("t".equals(typeType)) {
          // A legacy key had no effect on a time series sample. Like a custom role, it cannot be set on the new column.
          custom.remove(TypeModifier.CUSTOM_KEY);
          context.warnings.incrementAndGet();
          LogManager.instance().log(this, Level.WARNING, "Ignored the inactive type modifier of TIMESERIES property '%s.%s'",
              typeName, propertyName);
          continue;
        }
        if (TypeModifier.parse(Type.getTypeByName(property.getString("type")), modifier) == null)
          throw new SchemaException("Invalid type modifier on " + typeName + "." + propertyName);
        database.getWrappedDatabaseInstance().checkTypeModifierCanBeDeclared();
      }
      // The buckets of a TIMESERIES type are its engine's own, never the names of the export
      if (!"t".equals(typeType) && types.getJSONObject(typeName).has("buckets"))
        checkExportedBucketsAreFree(databaseSchema, typeName, types.getJSONObject(typeName).getJSONArray("buckets"));
    }

    databaseSchema.setDateFormat(importedSettings.getString("dateFormat"));
    databaseSchema.setDateTimeFormat(importedSettings.getString("dateTimeFormat"));
    databaseSchema.setZoneId(zoneId);

    //create types
    types.keySet()
        .forEach(typeName -> {

          var type = types.getJSONObject(typeName);
          var typeType = type.getString("type");

          // The bucket count is the export's too (issue #10201): recreated with the default, a type spread over several
          // buckets to take concurrent writers came back on one. And so are the bucket names (issue #14643): a query or an
          // insert that names a bucket of the type fails on a bucket renamed <type>_<n>
          final JSONArray exportedBucketNames = type.has("buckets") ? type.getJSONArray("buckets") : null;

          switch (typeType) {
            case "v" -> createTypeOnExportedBuckets(databaseSchema, databaseSchema.buildVertexType().withName(typeName), typeName,
                exportedBucketNames);
            // An edge type's declarations are part of the schema, not decoration: recreating it with
            // createEdgeType() alone silently turned a unidirectional type bidirectional, and would turn a
            // LIGHTWEIGHT type into a record-backed one, changing the storage shape of every imported edge.
            // UNIQUE is deliberately NOT set here - see the pass after the indexes below.
            case "e" -> createTypeOnExportedBuckets(databaseSchema, databaseSchema.buildEdgeType().withName(typeName)
                .withBidirectional(!type.has("bidirectional") || type.getBoolean("bidirectional"))
                .withLightweight(type.getBoolean("lightweight", false)), typeName, exportedBucketNames);
            case "d" -> createTypeOnExportedBuckets(databaseSchema, databaseSchema.buildDocumentType().withName(typeName), typeName,
                exportedBucketNames);
            // A TIMESERIES type is exported as "t" and had no case here at all, so the switch's default threw and
            // the whole import aborted at the schema line - not a partial restore, no restore (issue #7032).
            case "t" -> createTimeSeriesType(databaseSchema, typeName, type);
            // Not reached: the check before the first change refused it (see isTypeKind, which lists the same cases)
            default -> throw new IllegalStateException("Unexpected value: " + typeType);
          }
        });
    // add properties
    types.keySet()
        .forEach(typeName -> {

          var type = types.getJSONObject(typeName);
          var docType = databaseSchema.getType(typeName);

          var properties = type.getJSONObject("properties");
          properties.keySet()
              .forEach(propertyName -> {
                var property = properties.getJSONObject(propertyName);
                if (docType.existsProperty(propertyName)) {
                  // A TIMESERIES type's columns are registered as properties by its own builder, so they already
                  // exist by the time this pass runs and createProperty() would throw. Their CUSTOM metadata is
                  // still the export's to restore - it is not something the builder can know.
                  if (property.has("custom")) {
                    final JSONObject custom = property.getJSONObject("custom");
                    // All of them in one schema change: set one by one, each is a copy of the map and a save of the schema (#14831)
                    final Property existing = docType.getProperty(propertyName);
                    final Map<String, Object> values = new LinkedHashMap<>();
                    for (final String key : custom.keySet()) {
                      if (docType instanceof LocalTimeSeriesType && "role".equalsIgnoreCase(key)) {
                        // Exported from a database written before issue #7567, where ALTER PROPERTY ... CUSTOM role
                        // was accepted and did nothing. Setting it now throws, and a restore that refuses turns a
                        // usable backup into an unusable one, so the key is dropped with a warning instead - the
                        // column's real role travels in the type definition, which is already restored.
                        LogManager.instance().log(this, Level.WARNING,
                            "Ignored the CUSTOM 'role' recorded on TIMESERIES property '%s.%s': a column's role comes "
                                + "from the type definition, not from property metadata", typeName, propertyName);
                        continue;
                      }
                      values.put(key, custom.get(key));
                    }
                    if (existing instanceof LocalProperty local)
                      local.setCustomValues(values, null);
                    else
                      for (final Map.Entry<String, Object> value : values.entrySet())
                        existing.setCustomValue(value.getKey(), value.getValue());
                  }
                  if (docType instanceof LocalTimeSeriesType)
                    restoreTimeSeriesColumnConstraints(typeName, propertyName, docType.getProperty(propertyName), property);
                  return;
                }
                if (docType instanceof LocalTimeSeriesType tsType && !tsType.isDeclaredColumn(propertyName)) {
                  // Same provenance: a property added to a TIMESERIES type with CREATE PROPERTY before issue #7567
                  // was fixed. No sample in this export carries a value for it - the exporter writes the declared
                  // columns - so skipping it loses nothing and keeps the restore from failing.
                  LogManager.instance().log(this, Level.WARNING,
                      "Skipped property '%s.%s' from the export: it is not a declared column of the TIMESERIES type "
                          + "and no write could ever populate it", typeName, propertyName);
                  return;
                }
                if (MutableDocument.isReservedName(propertyName) && !(docType instanceof EdgeType && (
                    Property.IN_PROPERTY.equals(propertyName) || Property.OUT_PROPERTY.equals(propertyName)))) {
                  // Declared by a release before issue #14467 under a record metadata name, which CREATE PROPERTY now refuses.
                  // No record can hold a value under it, so skipping it loses nothing and keeps the restore from failing.
                  LogManager.instance().log(this, Level.WARNING,
                      "Skipped property '%s.%s' from the export: '%s' is a name of the record metadata and no record can hold a "
                          + "property under it", typeName, propertyName, propertyName);
                  return;
                }
                // A DEFAULT is set after the records (issue #14642): set now, each record save applies it to a record the export holds
                // without the property, and a sysdate() default stores the time of the import. A MANDATORY property keeps it now: a
                // record without the property is not valid, and the default lets the import take it as it did before
                final boolean deferDefault = property.has("default") && !property.getBoolean("mandatory", false);
                final Object deferredDefault = deferDefault ? property.remove("default") : null;
                // Import records exactly as written. Declarations and cluster support were checked before the first change.
                final JSONObject custom = property.getJSONObject("custom", null);
                final Object modifier = custom != null ? custom.remove(TypeModifier.CUSTOM_KEY) : null;
                docType.createProperty(propertyName, property);
                if (modifier != null)
                  deferredModifiers.add(new DeferredModifier(typeName, propertyName, modifier));
                // Collected once the property exists, so the list names only properties this import created
                if (deferDefault)
                  deferredDefaults.add(new DeferredDefault(typeName, propertyName, deferredDefault));
              });

        });

    // Add super types
    types.keySet()
        .forEach(typeName -> {
          var type = types.getJSONObject(typeName);
          var docType = databaseSchema.getType(typeName);

          var parents = type.getJSONArray("parents");
          parents
              .toList()
              .stream()
              .map(Object::toString)
              .forEach(docType::addSuperType);
        });

    // Add indexes
    types.keySet()
        .forEach(typeName -> {
          var type = types.getJSONObject(typeName);
          var docType = databaseSchema.getType(typeName);

          var indexes = type.getJSONObject("indexes");
          indexes.keySet()
              .forEach(index -> {
                var idx = indexes.getJSONObject(index);
                var idxType = Schema.INDEX_TYPE.valueOf(idx.getString("type"));
                var idxFields = idx.getJSONArray("properties").toList().stream().map(Object::toString).toArray(String[]::new);

                // LSM_VECTOR indexes carry their own metadata (dimensions, similarity, ...) and, unlike the other
                // index types, do not serialise the "unique"/"nullStrategy" fields (issue #5069). Rebuild them
                // through the dedicated vector builder so the exported metadata is restored instead of crashing.
                if (idxType == Schema.INDEX_TYPE.LSM_VECTOR) {
                  loadVectorIndex(databaseSchema, typeName, idxFields, idx);
                  return;
                }

                // FULL_TEXT (analyzer, BM25 tuning, per-field boosts) and LSM_SPARSE_VECTOR (dimensions, modifier,
                // weightQuantization) keep their real configuration entirely in their metadata, same as LSM_VECTOR
                // above. getOrCreateTypeIndex() carries no metadata, so routing them through it silently dropped
                // every one of those settings on restore even though the export carries them (issue #5650).
                if (idxType == Schema.INDEX_TYPE.FULL_TEXT) {
                  loadFullTextIndex(databaseSchema, typeName, idxFields, idx);
                  return;
                }
                if (idxType == Schema.INDEX_TYPE.LSM_SPARSE_VECTOR) {
                  loadSparseVectorIndex(databaseSchema, typeName, idxFields, idx);
                  return;
                }
                // COLUMNAR keeps its hierarchy and cardinality limit in its metadata too
                if (idxType == Schema.INDEX_TYPE.COLUMNAR) {
                  loadColumnarIndex(databaseSchema, typeName, idxFields, idx);
                  return;
                }

                var typeIndex = docType.getOrCreateTypeIndex(idxType, idx.getBoolean("unique"), idxFields);
                typeIndex.setNullStrategy(NULL_STRATEGY.valueOf(idx.getString("nullStrategy")));
              });

        });

    // Restore the UNIQUE declaration on edge types, last.
    //
    // On a regular edge type the constraint is materialised as the (@out, @in) index, which the export already
    // carries and the loop above has just recreated. Declaring UNIQUE at type-creation time would have built a
    // second one and collided with it - and would also have created the two endpoint properties before the
    // property loop tried to. On a LIGHTWEIGHT type there is no index at all and the flag is the whole constraint.
    types.keySet()
        .forEach(typeName -> {
          final JSONObject type = types.getJSONObject(typeName);
          if ("e".equals(type.getString("type")) && type.getBoolean("unique", false)
              && databaseSchema.getType(typeName) instanceof LocalEdgeType edgeType)
            edgeType.setUnique(true);
        });

    // Type-level ALIASES and CUSTOM metadata (issue #7032). The export has always carried both, and the import
    // restored neither, while property-level CUSTOM - handled a few lines up, by the same JSON, in adjacent code -
    // was restored. A restored type silently lost every alias queries referred to it by and every custom key an
    // application read back.
    types.keySet()
        .forEach(typeName -> {
          final JSONObject type = types.getJSONObject(typeName);
          final DocumentType docType = databaseSchema.getType(typeName);

          if (!type.isNull("aliases")) {
            final Set<String> aliases = new HashSet<>(type.getJSONArray("aliases").toListOfStrings());
            if (!aliases.isEmpty())
              try {
                docType.setAliases(aliases);
              } catch (final Exception e) {
                // setAliases() refuses an alias another type already answers to, which an import into a
                // NON-EMPTY target reaches without anything being wrong with the export. Same trade-off as the
                // strategy restore below: the type keeps its own name, the import keeps going, and the log says
                // what was dropped - aborting here would discard every record the file has not reached yet.
                context.warnings.incrementAndGet();
                LogManager.instance().log(this, Level.WARNING,
                    "Cannot restore the aliases %s on type '%s': %s. The type is reachable by its own name only",
                    e, aliases, typeName, e.getMessage() != null ? e.getMessage() : e.toString());
              }
          }

          if (type.has("custom")) {
            final JSONObject custom = type.getJSONObject("custom");
            // All of them in one schema change: set one by one, each is a copy of the map and a save of the schema (#14831)
            if (docType instanceof LocalDocumentType local) {
              final Map<String, Object> values = new LinkedHashMap<>();
              for (final String key : custom.keySet())
                values.put(key, custom.get(key));
              local.setCustomValues(values);
            } else
              for (final String key : custom.keySet())
                docType.setCustomValue(key, custom.get(key));
          }
        });

    // The bucket-selection strategy goes LAST, for the reason LocalSchema's own loader puts it last: a
    // PARTITIONED strategy binds to an index, so it can only be restored once the indexes above exist. Losing it
    // is not cosmetic - the strategy is what spreads writes across buckets, and `thread` is the documented remedy
    // for the single-bucket write contention the server warns about (issue #7032).
    types.keySet()
        .forEach(typeName -> {
          final JSONObject type = types.getJSONObject(typeName);
          if (!type.has("bucketSelectionStrategy"))
            return;

          final JSONObject strategy = type.getJSONObject("bucketSelectionStrategy");
          final Object[] properties = strategy.has("properties") ?
              strategy.getJSONArray("properties").toList().toArray() :
              new Object[0];
          try {
            databaseSchema.getType(typeName).setBucketSelectionStrategy(strategy.getString("name"), properties);
          } catch (final Exception e) {
            // One type declining its strategy must not abort an import that has already recreated the schema and
            // is about to load the records - same trade-off LocalSchema makes on open. The type falls back to
            // round-robin, which costs the partition pruning and keeps the data.
            context.warnings.incrementAndGet();
            LogManager.instance().log(this, Level.WARNING,
                "Cannot restore the '%s' bucket selection strategy on type '%s': %s. The type falls back to round-robin",
                e, strategy.getString("name"), typeName, e.getMessage() != null ? e.getMessage() : e.toString());
          }
        });

    // Kept for the post-record pass that restores the schema-level members (issue #7886), and kept HERE rather
    // than on entry: every line above can throw, and under -onRowError skip the caller catches that, rolls the
    // line back and carries on. A field set on entry would then have survived a schema line that was skipped, and
    // the post-record pass would have restored triggers and views onto types this import never created.
    this.importedSchema = importedSchema;

    // final report: the types this import created, not every type of the target database (issue #11197)
    for (final String typeName : types.keySet())
      logger.logLine(2, " - Created type %s: %s", typeName, databaseSchema.getType(typeName).toJSON());
  }

  // A refusal cannot be just a warning: it would let new writes bypass the exported limit.
  private void restoreDeferredModifiers(final DatabaseInternal database) {
    final Schema schema = database.getSchema();
    for (final DeferredModifier deferred : deferredModifiers)
      schema.getType(deferred.type()).getProperty(deferred.property()).setCustomValue(TypeModifier.CUSTOM_KEY, deferred.value());
    deferredModifiers.clear();
  }

  private void restoreDeferredModifiersAfterFailure(final DatabaseInternal database, final Exception cause) {
    for (final DeferredModifier deferred : deferredModifiers)
      try {
        database.getSchema().getType(deferred.type()).getProperty(deferred.property())
            .setCustomValue(TypeModifier.CUSTOM_KEY, deferred.value());
      } catch (final RuntimeException failure) {
        cause.addSuppressed(failure);
      }
    deferredModifiers.clear();
  }

  /**
   * A refused default is a warning, as a refused schema member is in {@link #restoreSchemaMembers}: every record is in by now, and the
   * property keeps the rest of its definition.
   */
  private void restoreDeferredDefaults(final DatabaseInternal database, final ImporterContext context) {
    final Schema schema = database.getSchema();
    for (final DeferredDefault deferred : deferredDefaults)
      try {
        if (schema.existsType(deferred.type()) && schema.getType(deferred.type()).existsProperty(deferred.property()))
          schema.getType(deferred.type()).getProperty(deferred.property()).setDefaultValue(deferred.value());
      } catch (final RuntimeException e) {
        context.warnings.incrementAndGet();
        LogManager.instance().log(this, Level.WARNING, "Cannot restore the default %s of property '%s.%s': %s", e, deferred.value(),
            deferred.type(), deferred.property(), e.getMessage());
      }
    deferredDefaults.clear();
  }

  /**
   * An import that fails keeps the records of its earlier periodic commits and the properties it created: those properties get
   * their DEFAULT back as well, or the schema would silently differ from the export's (issue #14642). Best effort: a failure
   * here is attached to the one that stopped the import, which stays the one reported.
   */
  private void restoreDeferredDefaultsAfterFailure(final DatabaseInternal database, final ImporterContext context,
      final Exception cause) {
    if (deferredDefaults.isEmpty())
      return;
    try {
      restoreDeferredDefaults(database, context);
    } catch (final RuntimeException e) {
      cause.addSuppressed(e);
    } finally {
      deferredDefaults.clear();
    }
  }

  /**
   * Restores the schema members that live beside {@code "types"} in the export: triggers, materialized views,
   * continuous aggregates, {@code DEFINE FUNCTION} libraries and module extensions (issue #7886).
   * <p>
   * The exporter writes {@code LocalSchema.toJSON()} verbatim, so the file has carried all five all along. The
   * import read {@code settings} and {@code types} out of it and silently dropped the rest: a restored database
   * came back with no triggers, no views, no aggregates and no functions, reporting success and zero warnings.
   * <p>
   * The work itself is {@link LocalSchema#restoreSchemaMembersFromJSON}, the same method the schema-file loader
   * uses, so a member added there is restored here too rather than having to be remembered twice. Merging rather
   * than replacing: an import INTO a database that already has views of its own must not drop them because the
   * export carried none.
   * <p>
   * Type-level {@code externalBuckets} is deliberately NOT restored, and that is not the same omission: it maps the
   * SOURCE database's bucket names to the source's own paired {@code _ext} files, which the target does not have.
   * The target derives its own map from the property flag - {@code createProperty(name, json)} calls
   * {@code setExternal(true)}, which creates the paired bucket - so copying the source's would overwrite a correct
   * map with names from another database.
   */
  private void restoreSchemaMembers(final DatabaseInternal database, final ImporterContext context) {
    if (importedSchema == null)
      // No "schema" line in this source: nothing was exported to restore.
      return;

    final int triggers = exportedMemberCount("triggers");
    final int views = exportedMemberCount("materializedViews");
    final int aggregates = exportedMemberCount("continuousAggregates");
    final int libraries = exportedMemberCount("functions");
    final int extensions = exportedMemberCount("extensions");

    if (triggers + views + aggregates + libraries + extensions == 0)
      // The export carries none of the five, which is the common case: an exporter writes the keys whether or not
      // the database had anything under them. Returning here keeps a JSONL import that restores nothing from
      // writing the schema configuration one more time than it used to.
      return;

    final LocalSchema schema = database.getSchema().getEmbedded();

    final int failures = schema.restoreSchemaMembersFromJSON(importedSchema, LocalSchema.SchemaMemberSource.IMPORTED_FILE);
    if (failures > 0) {
      // Warnings and not errors, and counted rather than thrown: by this point every type and every record is in,
      // and refusing the whole restore over one trigger whose type the target already had under another name is
      // the trade #7032 already declined for the bucket-selection strategy.
      context.warnings.addAndGet(failures);
      LogManager.instance().log(this, Level.WARNING,
          "%d schema member(s) of the export could not be restored: see the entries logged above. The types and the "
              + "records are unaffected", null, failures);
    }

    // No saveConfiguration() here (issue #9764): the recording session the restore ran in saves the schema and, under
    // Raft HA, ships it. A bare save reached this node's schema.json only. The import runs against an open database, so
    // that session is never the pass-through of a schema still loading, which would save nothing.

    // Counted off the EXPORT rather than off the target's schema: the target's own counts include whatever predated
    // the import - a function library registered programmatically from native Java code is in every database's
    // schema and was never part of any export - so reporting them would credit the restore with members it did not
    // bring. What this line answers is "what did the file carry", with the failures the call above reported.
    logger.logLine(2, " - Restored schema members: %d trigger(s), %d materialized view(s), %d continuous "
            + "aggregate(s), %d function library(ies), %d extension(s)%s",
        triggers, views, aggregates, libraries, extensions,
        failures > 0 ? " - " + failures + " could not be restored" : "");
  }

  /**
   * How many entries the export's schema object carries under {@code member}, or zero when it carries the key with
   * nothing in it - which is what {@code LocalSchema.toJSON()} writes for a database that has none.
   */
  private int exportedMemberCount(final String member) {
    final JSONObject entries = importedSchema.getJSONObject(member, null);
    return entries != null ? entries.length() : 0;
  }

  /**
   * Restores the constraints the export recorded on a column of a TIMESERIES type, whose property the type's builder already
   * created without them. Every write path holds a sample to MANDATORY, NOTNULL, MIN, MAX and REGEXP (issue #10238), the samples of
   * this import included, so dropping them would restore a type that accepts what the source refused. DEFAULT and HIDDEN are refused
   * on such a column, having no effect on it: one exported from a database written before that rule is dropped with a warning, as
   * the CUSTOM 'role' above, so the backup still restores.
   */
  private void restoreTimeSeriesColumnConstraints(final String typeName, final String propertyName, final Property p,
      final JSONObject exported) {
    if (exported.has("readonly"))
      p.setReadonly(exported.getBoolean("readonly"));
    if (exported.has("mandatory"))
      p.setMandatory(exported.getBoolean("mandatory"));
    if (exported.has("notNull"))
      p.setNotNull(exported.getBoolean("notNull"));
    if (exported.has("min"))
      p.setMin(exported.getString("min"));
    if (exported.has("max"))
      p.setMax(exported.getString("max"));
    if (exported.has("regexp"))
      p.setRegexp(exported.getString("regexp"));
    if (exported.has("default") && Property.fillsInAValue(exported.get("default")) || exported.getBoolean("hidden", false))
      LogManager.instance().log(this, Level.WARNING,
          "Ignored the DEFAULT/HIDDEN recorded on TIMESERIES property '%s.%s': no write path of a TIMESERIES type fills in a "
              + "default and every read returns all of its columns", typeName, propertyName);
  }

  /**
   * Recreates a TIMESERIES type from its exported schema definition (issue #7032).
   * <p>
   * Everything the type's identity depends on comes out of the export: the column list WITH the per-column codec
   * (which is not re-derivable - see {@link TimeSeriesTypeBuilder#withColumn}), the shard count, the retention and
   * compaction settings, and the downsampling tiers. What is deliberately NOT carried over is the format versions:
   * this build writes its own current formats into a type it is creating now, and the exported
   * {@code sealedFormatVersion}/{@code mutableFormatVersion} describe the pages of the SOURCE database, which the
   * target does not have.
   */
  private DocumentType createTimeSeriesType(final Schema databaseSchema, final String typeName, final JSONObject type) {
    final TimeSeriesTypeBuilder builder = databaseSchema.buildTimeSeriesType().withName(typeName);

    final JSONArray columns = type.getJSONArray("tsColumns", null);
    if (columns == null || columns.length() == 0)
      throw new ImportException("TIMESERIES type '" + typeName + "' carries no column definition in the export");

    for (int i = 0; i < columns.length(); i++) {
      final JSONObject column = columns.getJSONObject(i);
      final String columnName = column.getString("name");
      // The three enums are parsed inside one try: a hand-edited or foreign-tool-generated export reaches them
      // with a value none of them knows, and the raw IllegalArgumentException they raise names the bad token and
      // nothing else - not the column it came from, not the type, not even that this was a schema line.
      try {
        final Type dataType = Type.getTypeByName(column.getString("dataType"));
        final ColumnDefinition.ColumnRole role = ColumnDefinition.ColumnRole.valueOf(column.getString("role"));
        final String compression = column.getString("compression", null);
        final TimeSeriesCodec codec = compression != null ? TimeSeriesCodec.valueOf(compression) : null;
        final ColumnDefinition definition = restoredColumn(typeName, columnName, dataType, role, codec);
        builder.withColumn(definition);
      } catch (final IllegalArgumentException | NullPointerException e) {
        throw new ImportException(
            "Column '" + columnName + "' of TIMESERIES type '" + typeName + "' declares a data type, role or "
                + "compression this build does not know: " + e.getMessage(), e);
      }
    }

    // A type exported before issue #9800 can carry a precision CREATE no longer accepts. The restore keeps it, and
    // with it the suspension of retention and downsampling that protects data whose unit was never established
    if (type.has("precision"))
      builder.withLegacyPrecision(type.getString("precision"));
    // 0 is the builder's own "use the default" (it resolves to ASYNC_WORKER_THREADS), which is the right answer
    // for an export written before the count was persisted.
    builder.withShards(type.getInt("shardCount", 0));
    builder.withRetention(type.getLong("retentionMs", 0L));
    builder.withCompactionBucketInterval(type.getLong("compactionBucketIntervalMs", 0L));

    final JSONArray tiers = type.getJSONArray("downsamplingTiers", null);
    if (tiers != null) {
      final List<DownsamplingTier> parsed = new ArrayList<>(tiers.length());
      for (int i = 0; i < tiers.length(); i++) {
        final JSONObject tier = tiers.getJSONObject(i);
        parsed.add(new DownsamplingTier(tier.getLong("afterMs"), tier.getLong("granularityMs"),
            tier.getLong("offsetMs", 0L)));
      }
      builder.withDownsamplingTiers(parsed);
    }

    final TimeSeriesType created = builder.create();

    // The order the type came back in has to be the order the export recorded, because the samples are POSITIONAL
    // arrays and loadTimeSeriesSamples maps each one onto the type's CURRENT columns (issue #7740). Both creation
    // paths preserve it: the embedded builder stores the declaration as given, and since issue #7702 the SQL a
    // REMOTE schema renders can spell an interleaved declaration too - CREATE TIMESERIES TYPE repeats its column
    // groups instead of having one TAGS slot and one FIELDS slot. So this no longer refuses anything the tree can
    // produce, and is kept as the check that PROVES it for each restore rather than as a comment claiming it:
    // importing into shifted columns - which, when the shifted pair happens to share a data type, shows up as
    // wrong readings months later rather than as an error here - must never be reachable by accident.
    final List<String> exported = new ArrayList<>(columns.length());
    for (int i = 0; i < columns.length(); i++)
      exported.add(columns.getJSONObject(i).getString("name"));
    final List<String> stored = new ArrayList<>(created.getTsColumns().size());
    for (final ColumnDefinition col : created.getTsColumns())
      stored.add(col.getName());
    if (!exported.equals(stored))
      throw new ImportException("TIMESERIES type '" + typeName + "' was created with its columns in a different "
          + "order than the export records - " + stored + " instead of " + exported + " - and its samples are "
          + "positional, so importing them would put every value in the wrong column. Every creation path in this "
          + "build preserves the declared order, so this means the export was written by a build whose column "
          + "order it cannot reproduce; re-export from a type whose columns are declared in the order this one "
          + "stores them");

    return created;
  }

  /**
   * The column a restore builds from an exported one. An export written before issue #9310 can name a codec the storage
   * layer never honoured or could not run (NONE, a numeric codec on a text column, anything but delta-of-delta on the
   * TIMESTAMP): {@link TimeSeriesTypeBuilder} now refuses those, and the samples are positional values that do not depend
   * on the codec, so the column falls back to the default codec for its type and role instead of failing a restore of
   * data that reads back correctly.
   */
  static ColumnDefinition restoredColumn(final String typeName, final String columnName, final Type dataType,
      final ColumnDefinition.ColumnRole role, final TimeSeriesCodec codec) {
    if (codec == null)
      return new ColumnDefinition(columnName, dataType, role);
    final String refusal = ColumnDefinition.codecRefusal(columnName, dataType, role, codec);
    if (refusal == null)
      return new ColumnDefinition(columnName, dataType, role, codec);
    if (role != ColumnDefinition.ColumnRole.TIMESTAMP)
      LogManager.instance().log(JsonlImporterFormat.class, Level.WARNING,
          "Restoring TIMESERIES type '%s' with the default codec for column '%s': %s", typeName, columnName, refusal);
    return new ColumnDefinition(columnName, dataType, role);
  }

  /**
   * Appends one chunk of TIMESERIES samples, as written by {@code JsonlExporterFormat.exportTimeSeries} (issue
   * #7032). A TimeSeries row has no RID, so there is nothing to remap and nothing to record in
   * {@code ridIndex}.
   * <p>
   * <b>The sample is an ENGINE ROW</b>, not a schema row: position 0 is the timestamp and positions 1..n are
   * the NON-TIMESTAMP columns in schema order, which is the layout {@code TimeSeriesEngine.forEachRow} hands
   * the exporter and the layout {@code TimeSeriesEngine.appendBatch} takes back. This used to read the array as
   * if it followed the schema, taking the timestamp from the TIMESTAMP column's SCHEMA position - the same
   * array under both readings while that position is 0, and a different one as soon as it is not. Issue #7702
   * made a later position spellable in {@code CREATE TIMESERIES TYPE}, so an export of such a type either could
   * not be restored at all (a STRING column before the timestamp raised a bare {@code ClassCastException}) or
   * was restored with the timestamp and that column's value exchanged (issue #7899).
   * <p>
   * No format-version bump comes with the correction, and none is needed: the exporter emits - and always
   * emitted - the engine layout, so an export written by an earlier build is byte-identical under both
   * readings for every type whose TIMESTAMP column is first, and no earlier build could export a type whose
   * TIMESTAMP column is not.
   * <p>
   * <b>The values are converted, not trusted</b> (issue #10107). The exporter writes the typed values of its own database, but
   * a hand-built or third-party file can carry text for an INTEGER, BOOLEAN or DATE tag, and the engine's row source casts
   * whatever it is given in the middle of the append: the whole chunk was lost and the import aborted without naming the
   * sample. Every value goes through {@link TimeSeriesStorableRows}, the conversion the line protocol, gRPC and the Prometheus
   * remote write share: text a column can store is stored as the value it names, and a sample carrying one it cannot is
   * refused BEFORE anything of its chunk reaches the engine, named as {@code <type>.<column> (tag|field): <reason>}, under the
   * importer's own row-error policy - the import fails by default, and with {@code -onRowError skip} that sample alone is
   * dropped and counted in {@code errors} while the others of its chunk are kept.
   */
  private void loadTimeSeriesSamples(final DatabaseInternal database, final ImporterContext context,
      final JSONObject chunk, final boolean skipOnRowError) throws IOException {
    final String typeName = chunk.getString("t");
    if (!(database.getSchema().getType(typeName) instanceof LocalTimeSeriesType tsType))
      throw new ImportException("Type '" + typeName + "' is not a TIMESERIES type, cannot import its samples");

    final TimeSeriesEngine engine = tsType.getEngine();
    if (engine == null)
      throw new ImportException("TimeSeries engine for type '" + typeName + "' is not initialized");

    final List<ColumnDefinition> columns = tsType.getTsColumns();

    final JSONArray samples = chunk.getJSONArray("s");
    final int rows = samples.length();

    // Arity is checked for the WHOLE chunk before a single value is decoded, so a malformed chunk is refused by
    // the caller's row-error policy (abort or skip) rather than half-applied. A sample SHORTER than the schema
    // used to fail mid-decode, and a LONGER one was silently truncated to the columns this type declares - which
    // is the worse of the two, because it discards data without saying so.
    for (int r = 0; r < rows; r++) {
      final int arity = samples.getJSONArray(r).length();
      if (arity != columns.size())
        throw new ImportException("TIMESERIES sample " + r + " of type '" + typeName + "' has " + arity
            + " value(s) but the type declares " + columns.size() + " column(s)");
    }

    // The timestamp is a column like the others (position 0 of the sample - see the engine-row note on this method): converted
    // through its column, so text of digits or a date is read as the instant it names, and a sample whose timestamp the column
    // cannot store is refused ALONE, named like any other refused value, instead of taking its chunk with it
    final ColumnDefinition timestampColumn = timestampColumnOf(columns);
    final Set<String> unreadable = new LinkedHashSet<>();
    final long[] timestamps = new long[rows];
    final int[] sampleOfRow = new int[rows];
    int kept = 0;
    for (int r = 0; r < rows; r++) {
      try {
        if (!(timestampColumn.storableValue(database, samples.getJSONArray(r).get(0)) instanceof Number timestamp))
          throw new IllegalArgumentException("The sample has no timestamp");
        timestamps[kept] = timestamp.longValue();
        sampleOfRow[kept++] = r;
      } catch (final IllegalArgumentException e) {
        if (unreadable.size() < TimeSeriesGateway.MAX_REPORTED_UNREADABLE_VALUES)
          unreadable.add(typeName + "." + timestampColumn.getName() + " (timestamp): " + e.getMessage());
      }
    }
    final int refusedTimestamps = rows - kept;

    // The values follow the timestamp in non-timestamp schema order, which is the order of the converted grid's columns: the
    // value column `valueColumn` is at position `valueColumn + 1` of the sample
    final TimeSeriesStorableRows converted = TimeSeriesStorableRows.convert(database, typeName, tsType, timestamps, kept, false,
        (row, valueColumn, column) -> decodeSampleValue(samples.getJSONArray(sampleOfRow[row]).get(valueColumn + 1),
            column.getDataType()), unreadable);

    final int refused = refusedTimestamps + converted.refused();
    if (refused > 0) {
      if (!skipOnRowError)
        throw new ImportException("TIMESERIES type '" + typeName + "': " + refused + " of " + rows + " sample(s) hold "
            + "a value their column cannot store - " + String.join("; ", unreadable) + ". Nothing of this chunk was imported; fix "
            + "the source, or import with -onRowError skip to drop those samples and keep the others");

      context.errors.addAndGet(refused);
      LogManager.instance().log(this, Level.SEVERE,
          "Skipped %d TIMESERIES sample(s) of type '%s' holding a value their column cannot store: %s", refused, typeName,
          String.join("; ", unreadable));
    }

    converted.appendTo(engine);
    context.createdTimeSeriesSamples.addAndGet(converted.size());
    timeSeriesSamplesSinceCommit += converted.size();
  }

  private static ColumnDefinition timestampColumnOf(final List<ColumnDefinition> columns) {
    for (final ColumnDefinition column : columns)
      if (column.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        return column;
    throw new ImportException("The TIMESERIES type has no TIMESTAMP column");
  }

  /**
   * Reverses the exporter's {@link NonFiniteNumbers#encode}: the non-finite doubles travel as string markers
   * because {@code JSONArray.put(Number)} would otherwise rewrite them to 0, turning "no measurement" into a
   * measurement of zero. Every other value passes through for {@link TimeSeriesStorableRows} to convert: a
   * {@link Number} that its column can hold (JSON's widening does no harm), and text a hand-written or foreign-tool
   * file quoted for a column of another type - a plain number, a boolean, a date - which the column reads as it names
   * it, or refuses by name when it cannot (issue #10107).
   */
  private static Object decodeSampleValue(final Object value, final Type dataType) {
    if (value instanceof String text && (dataType == Type.DOUBLE || dataType == Type.FLOAT)) {
      final Double marker = NonFiniteNumbers.decode(text);
      if (marker != null)
        return marker;
    }
    return value;
  }

  /**
   * Recreates an {@code LSM_VECTOR} index from its exported schema definition (issue #5069). Vector indexes need the
   * full metadata (dimensions, similarity function, HNSW parameters, ...) that {@code getOrCreateTypeIndex} cannot
   * carry, so they are rebuilt through the dedicated {@link TypeLSMVectorIndexBuilder}. Records imported afterwards
   * populate the graph incrementally through the index {@code put} hook.
   */
  private void loadVectorIndex(final Schema databaseSchema, final String typeName, final String[] fields, final JSONObject idx) {
    // withPersistedMetadata, not withMetadata: the exported definition is what LSMVectorIndex.toJSON() wrote, so it
    // carries structural keys (type, bucket, indexName, version, ...) that the METADATA-clause reader rejects as typos,
    // and it names the metric "similarityFunction" rather than the clause's "similarity" (issue #5639).
    final TypeLSMVectorIndexBuilder builder = databaseSchema.buildTypeIndex(typeName, fields)
        .withType(Schema.INDEX_TYPE.LSM_VECTOR)
        .withLSMVectorType();
    builder.withPersistedMetadata(idx);
    builder.withIgnoreIfExists(true);
    builder.create();
  }

  /**
   * Recreates a {@code FULL_TEXT} index from its exported schema definition (issue #5650), mirroring
   * {@link #loadVectorIndex}. Unlike LSM_VECTOR, the persisted definition of a FULL_TEXT index does carry
   * {@code unique}/{@code nullStrategy} (see {@code LSMTreeFullTextIndex.toJSON()}), so those are still applied
   * explicitly; everything else (analyzers, BM25 tuning, per-field boosts) comes back through the dedicated builder.
   * <p>
   * {@code withFreshCorpusCounters()} is required here and only here: this index is created empty and then
   * repopulated by replaying every document afterwards ({@link #loadDocument}/{@link #loadVertex}), so the BM25
   * corpus counters {@code withPersistedMetadata} just restored - describing the SOURCE database's already-indexed
   * corpus - must NOT carry through, or every replayed document would double-count on top of them.
   */
  private void loadFullTextIndex(final Schema databaseSchema, final String typeName, final String[] fields, final JSONObject idx) {
    final TypeFullTextIndexBuilder builder = databaseSchema.buildTypeIndex(typeName, fields)
        .withType(Schema.INDEX_TYPE.FULL_TEXT)
        .withFullTextType();
    builder.withUnique(idx.getBoolean("unique"));
    builder.withNullStrategy(NULL_STRATEGY.valueOf(idx.getString("nullStrategy")));
    builder.withPersistedMetadata(idx);
    builder.withFreshCorpusCounters();
    builder.withIgnoreIfExists(true);
    builder.create();
  }

  /**
   * Recreates an {@code LSM_SPARSE_VECTOR} index from its exported schema definition (issue #5650), mirroring
   * {@link #loadVectorIndex}. Unlike LSM_VECTOR, the persisted definition of a sparse index does carry
   * {@code unique}/{@code nullStrategy} (see {@code LSMSparseVectorIndex.toJSON()}), so those are still applied
   * explicitly; everything else (dimensions, modifier, weightQuantization) comes back through the dedicated builder.
   */
  /** Recreates a {@code COLUMNAR} index from its exported definition, with the settings its metadata carries. */
  private void loadColumnarIndex(final Schema databaseSchema, final String typeName, final String[] fields, final JSONObject idx) {
    final TypeColumnarIndexBuilder builder = databaseSchema.buildTypeIndex(typeName, fields)
        .withType(Schema.INDEX_TYPE.COLUMNAR)
        .withColumnarType();
    builder.withPersistedMetadata(idx);
    builder.withIgnoreIfExists(true);
    builder.create();
  }

  private void loadSparseVectorIndex(final Schema databaseSchema, final String typeName, final String[] fields, final JSONObject idx) {
    final TypeLSMSparseVectorIndexBuilder builder = databaseSchema.buildTypeIndex(typeName, fields)
        .withType(Schema.INDEX_TYPE.LSM_SPARSE_VECTOR)
        .withSparseVectorType();
    builder.withUnique(idx.getBoolean("unique"));
    builder.withNullStrategy(NULL_STRATEGY.valueOf(idx.getString("nullStrategy")));
    builder.withPersistedMetadata(idx);
    builder.withIgnoreIfExists(true);
    builder.create();
  }

  /**
   * Errors are intentionally NOT caught here (issue #6468): the RID is parsed and validated before {@code save()}
   * so that a malformed "r" field never leaves an orphaned, ridIndex-less record behind for the caller's per-record
   * rollback to have to clean up - and any other failure (a bad property value, a missing type, ...) is left to
   * propagate to {@link #load}'s single, centralized catch, which owns logging, error counting, and the abort/skip
   * decision for every record kind.
   */
  private void loadDocument(DatabaseInternal database,
      ImporterContext context,
      JSONObject document) {
    var properties = document.getJSONObject("p");
    var oldRid = new RID(document.getString("r"));
    var imported = database.newDocument(document.getString("t"));
    var unresolvedLinks = loadProperties(database, context, imported, properties, document.getJSONObject(ValueTypeHints.KEY, null));
    saveReadRecord(imported, unresolvedLinks);
    stageRecord(oldRid, imported.getIdentity(), unresolvedLinks.isEmpty() ? null : unresolvedLinks);
    context.createdDocuments.incrementAndGet();
  }

  /**
   * See {@link #loadDocument}: same reasoning, same RID-before-save ordering.
   */
  private void loadVertex(DatabaseInternal database,
      ImporterContext context,
      JSONObject vertex) {
    var properties = vertex.getJSONObject("p");
    var oldRid = new RID(vertex.getString("r"));
    var imported = database.newVertex(vertex.getString("t"));
    var unresolvedLinks = loadProperties(database, context, imported, properties, vertex.getJSONObject(ValueTypeHints.KEY, null));
    saveReadRecord(imported, unresolvedLinks);
    stageRecord(oldRid, imported.getIdentity(), unresolvedLinks.isEmpty() ? null : unresolvedLinks);
    context.createdVertices.incrementAndGet();
  }

  /**
   * Holds the mappings of the record being loaded - its source to new identity, and the links it waits for - until {@link #load}
   * knows the record landed: under {@code -onRowError skip} only once its own commit succeeded. Published at once, a record whose
   * commit was refused left behind the identity it had in the rolled-back transaction, which the next record of the bucket takes,
   * so a later edge or link naming the skipped record resolved to that other one (review of issue #11271).
   */
  private void stageRecord(final RID oldRid, final RID newRid, final List<PendingLink> unresolvedLinks) {
    stagedOldRid = oldRid;
    stagedNewRid = newRid;
    stagedUnresolvedLinks = unresolvedLinks;
  }

  /** Makes the staged mappings of the record that has just landed visible to the records after it. */
  private void publishStagedRecord() {
    if (stagedNewRid == null)
      return;
    if (stagedOldRid != null)
      ridIndex.put(stagedOldRid, stagedNewRid);
    stopWaitingFor(stagedOldRid);
    if (stagedUnresolvedLinks != null)
      pendingLinkReconciliation.put(stagedNewRid, stagedUnresolvedLinks);
    discardStagedRecord();
  }

  private void discardStagedRecord() {
    stagedOldRid = null;
    stagedNewRid = null;
    stagedUnresolvedLinks = null;
  }

  /**
   * Saves a record read from the file. One that holds a link to a record the file has not reached yet (a forward reference, see
   * {@link #pendingLinkReconciliation}) is saved with the checks of the link's target type and REGEXP suspended: the link still holds a
   * stand-in for the identity of the target (see {@link #standInOf}), which names no record, so the check would
   * refuse every restore of a {@code LINK OF T}, {@code LIST OF T} or {@code MAP OF T} that points at a record exported later, and
   * the exporter writes every vertex before every document. Nothing else is relaxed, and the check is not dropped:
   * {@link #reconcileUnresolvedLinks} saves the record again with the real link, and that save validates all of it (issue #10483).
   */
  private static void saveReadRecord(final MutableDocument imported, final List<PendingLink> unresolvedLinks) {
    if (unresolvedLinks.isEmpty()) {
      imported.save();
      return;
    }
    try (final LinkTargetTypeDeferral ignored = DocumentValidator.deferLinkTargetTypeChecks()) {
      imported.save();
    }
  }

  /**
   * See {@link #loadDocument}: errors, including an unresolved out/in vertex, propagate to {@link #load}'s
   * centralized catch rather than being handled here.
   */
  private void loadEdge(DatabaseInternal database, ImporterContext context, JSONObject edge) {
    var properties = edge.getJSONObject("p");
    var edgeType = edge.getString("t");

    var out = new RID(edge.getString("o"));
    var newOut = ridIndex.get(out);
    if (newOut == null)
      throw new ImportException("Out vertex not found: " + out);

    var in = new RID(edge.getString("i"));
    var newIn = ridIndex.get(in);
    if (newIn == null)
      throw new ImportException("In vertex not found: " + in);

    var sourceVertex = (Vertex) database.lookupByRID(newOut, false);

    final boolean lightweight = database.getSchema().getType(edgeType) instanceof EdgeType type && type.isLightweight();
    // Parsed before the edge is created, as loadDocument() parses its RID before save(). A file written without it maps nothing, and
    // so does a lightweight edge (see the staging below)
    final String exportedRid = lightweight ? null : edge.getString("r", null);
    final RID oldRid = exportedRid != null ? new RID(exportedRid) : null;
    final List<PendingLink> unresolvedLinks = new ArrayList<>(0);
    final boolean endpointWaitsForALink =
        !pendingLinkReconciliation.isEmpty() && (pendingLinkReconciliation.containsKey(newOut) || pendingLinkReconciliation.containsKey(newIn));
    final MutableEdge imported = createEdgeWithProperties(database, context, sourceVertex, edgeType, newIn, lightweight,
        endpointWaitsForALink, edge, unresolvedLinks);
    if (imported == null)
      throw RecordVetoedException.ofCreateEdge(edgeType, sourceVertex, newIn);

    // A record-backed edge maps its source RID like a vertex or a document does, so a link to the edge resolves (issue #14641). A
    // lightweight edge is not mapped: it has no record, its RID (#<bucket>:-1) is the same for all its siblings, and the engine stores
    // no link to one. An edge created while one of its vertices waited for a link had the check of its own links suspended too: it is
    // validated again by the reconciliation even when every one of its links resolved (an empty list), or a resolved link to the wrong
    // type is stored
    if (!lightweight)
      stageRecord(oldRid, imported.getIdentity(),
          !unresolvedLinks.isEmpty() || endpointWaitsForALink && properties.length() > 0 ? unresolvedLinks : null);

    context.createdEdges.incrementAndGet();
  }

  /**
   * Creates the edge WITH its properties, not empty and given them by a second save: the creation validates the record, so an edge type
   * with a MANDATORY property refused every edge, and a READONLY one refused the second save as an alteration (issue #10483). A
   * lightweight edge has no record: it is connected by the creation, carries no properties, and rejects fromMap()/save() by design.
   * <p>
   * The check of the target type of a link is suspended in two cases, and validated again by {@link #reconcileUnresolvedLinks}:
   * connecting the edge updates the records of its two vertices (their edge lists), and an update validates the whole record, so a
   * vertex that still waits for the target of one of its links (see {@link #saveReadRecord}) would be refused for it
   * ({@code endpointWaitsForALink}); and the edge's own links, when one waits for its target.
   *
   * @param edge            the edge as the file has it
   * @param unresolvedLinks receives the links of the edge that wait for their target
   *
   * @return the edge, or null when a before-create listener vetoed it
   */
  private MutableEdge createEdgeWithProperties(final DatabaseInternal database, final ImporterContext context,
      final Vertex sourceVertex, final String edgeType, final RID newIn, final boolean lightweight, final boolean endpointWaitsForALink,
      final JSONObject edge, final List<PendingLink> unresolvedLinks) {
    final LinkTargetTypeDeferral[] ownLinksDeferral = new LinkTargetTypeDeferral[1];
    try (final LinkTargetTypeDeferral ignored = endpointWaitsForALink ? DocumentValidator.deferLinkTargetTypeChecks() : null) {
      return database.getGraphEngine().newEdgeInitializedReportingVeto(sourceVertex, edgeType, newIn, lightweight ?
          null :
          newEdge -> {
            unresolvedLinks.addAll(loadProperties(database, context, newEdge, edge.getJSONObject("p"),
                edge.getJSONObject(ValueTypeHints.KEY, null)));
            // The creation saves the edge right after this, on this thread (the initializer runs inside the call, never later or
            // elsewhere), so the scope opened here is the one the save runs in and the finally below closes
            if (!unresolvedLinks.isEmpty())
              ownLinksDeferral[0] = DocumentValidator.deferLinkTargetTypeChecks();
          });
    } finally {
      if (ownLinksDeferral[0] != null)
        ownLinksDeferral[0].close();
    }
  }

  @Override
  public SourceSchema analyze(EntityType entityType,
      Parser parser,
      ImporterSettings settings,
      AnalyzedSchema analyzedSchema) throws IOException {

    return new SourceSchema(this, parser.getSource(), analyzedSchema);

  }

  /**
   * Whether {@code record}, a JSON object read whole, is the {@code "info"} header the first line of an ArcadeDB export carries:
   * the JSON importer, reading such a source as one top-level value, refuses it naming this format (issue #11729).
   */
  public static boolean isExportHeader(final Map<?, ?> record) {
    return "info".equals(record.get("t")) && record.get("c") instanceof Map<?, ?> content
        && JsonlExporterFormat.EXPORT_DESCRIPTION.equals(content.get("description"));
  }

  /**
   * Whether {@code firstObjectHead}, what the first line of a source holds after its opening <code>{</code>, opens the
   * {@code "info"} header of an ArcadeDB export: the description inside its {@code "c"} object, as {@link #isExportHeader} reads
   * it. The exporter writes the header compact with {@code "t"} first and the description first in {@code "c"}, so the start of
   * the line decides, as it does for the OrientDB and Neo4j exports (issue #11729).
   */
  public static boolean opensExportHeader(final CharSequence firstObjectHead) {
    return firstObjectHead.toString().startsWith(EXPORT_HEADER_HEAD);
  }

  @Override
  public String getFormat() {
    return "JSONL";
  }

  // utility methods from JsonSerializer

  /**
   * Loads a record's properties and, before they are written, remaps any LINK / LIST-of-LINK / MAP-of-LINK value
   * from the source RID the exporter emitted to the RID the referenced record was actually recreated at (issue
   * #6460). Without this, edges are healed through {@code ridIndex} on the endpoint paths ({@link #loadEdge}) but a
   * regular LINK-typed property was passed through untouched, so after import it silently pointed at the source
   * database's RID - now a different, unrelated record, or none.
   *
   * A value the type tree ({@link ValueTypeHints}) names is read through it, an undeclared link included, which is remapped
   * the same way at any depth of the value (issue #10201).
   *
   * @return every link value that could not be resolved yet because it references a record not imported so far (a forward
   * reference), with its position in the record; empty when every link resolved immediately. The caller is expected to
   * remember these against the record's own (new) identity so {@link #reconcileUnresolvedLinks} can revisit them once every
   * RID mapping is known.
   */
  private List<PendingLink> loadProperties(final DatabaseInternal database, final ImporterContext context,
      final MutableDocument imported, final JSONObject properties, final JSONObject hints) {
    final Map<String, Object> json2map = json2map(database, properties, hints);
    restoreNumberFidelity(imported.getType(), properties, json2map);
    final List<PendingLink> unresolved = remapLinkProperties(imported.getType(), json2map, hints);
    // AN '@'-PREFIXED NAME THAT IS NOT RESERVED (`@special`) IS AN ORDINARY PROPERTY, WHICH fromMap() ALONE WOULD DROP (issue #14170)
    ValueTypeHints.loadExportedProperties(imported, json2map);
    return unresolved.isEmpty() ? unresolved : clearMissingPartitionLinks(imported, unresolved, context.danglingLinks);
  }

  /**
   * Clears the links of the partition key whose target did not land, before the key chooses the bucket of the record. The record is
   * created only once nothing it waited for can land any more (see {@link #setAside}), so what is unresolved here is not in the
   * export: null and counted, as {@link #reconcileUnresolvedLinks} makes the links of the other properties.
   *
   * @return the links of the other properties, which wait for the end of the file
   */
  private List<PendingLink> clearMissingPartitionLinks(final MutableDocument imported, final List<PendingLink> unresolved,
      final AtomicLong danglingLinks) {
    if (!(imported.getType().getBucketSelectionStrategy() instanceof PartitionedBucketSelectionStrategy partitioned))
      return unresolved;

    final List<PendingLink> missing = new ArrayList<>(0);
    final List<PendingLink> others = new ArrayList<>(unresolved.size());
    for (final PendingLink link : unresolved)
      (partitioned.getProperties().contains(link.property()) ? missing : others).add(link);
    if (missing.isEmpty())
      return unresolved;

    resolveLinksOf(imported, "of type '" + imported.getTypeName() + "'", missing, false, danglingLinks);
    return others;
  }

  /**
   * Undoes what the generic JSON parse does to numbers on the record path (issue #8871), driven by the declared
   * property types: FLOAT/DOUBLE values exported as the {@link NonFiniteNumbers} markers ("PosInfinity", "NegInfinity")
   * are decoded back (scalar, LIST OF or MAP OF FLOAT/DOUBLE), and DECIMAL values (scalar, LIST OF or MAP OF DECIMAL) are
   * re-read from their JSON text instead of the double the parse produced, which dropped every digit past the 17th. A
   * property with no declared type is left as it is: there is no schema to say that a marker string is a number.
   * <p>
   * A LIST OF / MAP OF DATE or BINARY is read from the type tree when the file has one; the same pass restores the elements of
   * a file written before the tree covered them ({@link #restoreElement}).
   */
  private static void restoreNumberFidelity(final DocumentType type, final JSONObject json, final Map<String, Object> map) {
    if (type == null)
      return;

    for (final Map.Entry<String, Object> entry : map.entrySet()) {
      final Property property = type.getPolymorphicPropertyIfExists(entry.getKey());
      if (property == null || entry.getValue() == null)
        continue;

      final Type propertyType = property.getType();
      if (propertyType == Type.FLOAT || propertyType == Type.DOUBLE) {
        if (entry.getValue() instanceof String text) {
          final Double marker = NonFiniteNumbers.decode(text);
          if (marker != null)
            entry.setValue(marker);
        }
      } else if (propertyType == Type.DECIMAL) {
        if (entry.getValue() instanceof Number)
          entry.setValue(json.getBigDecimal(entry.getKey()));
      } else if (propertyType == Type.LIST && entry.getValue() instanceof List<?> list) {
        // json2map built a fresh mutable ArrayList, so the items are replaced in place and nothing is allocated
        @SuppressWarnings("unchecked") final List<Object> items = (List<Object>) list;
        final Type elementType = restoredElementType(property);
        if (elementType == Type.DECIMAL) {
          final JSONArray array = json.getJSONArray(entry.getKey());
          for (int i = 0; i < items.size(); ++i)
            if (items.get(i) instanceof Number)
              items.set(i, array.getBigDecimal(i));
        } else if (elementType != null)
          for (int i = 0; i < items.size(); ++i)
            items.set(i, restoreElement(elementType, items.get(i)));
      } else if (propertyType == Type.MAP && entry.getValue() instanceof Map<?, ?> container) {
        // the same restoration as the LIST above, for the same element types: a MAP OF is not a second-class container (issue #10391)
        @SuppressWarnings("unchecked") final Map<String, Object> values = (Map<String, Object>) container;
        final Type elementType = restoredElementType(property);
        if (elementType == Type.DECIMAL) {
          final JSONObject object = json.getJSONObject(entry.getKey());
          for (final Map.Entry<String, Object> mapEntry : values.entrySet())
            if (mapEntry.getValue() instanceof Number)
              mapEntry.setValue(object.getBigDecimal(mapEntry.getKey()));
        } else if (elementType != null)
          for (final Map.Entry<String, Object> mapEntry : values.entrySet())
            mapEntry.setValue(restoreElement(elementType, mapEntry.getValue()));
      }
    }
  }

  /**
   * The element type of a {@code LIST OF} / {@code MAP OF} property when the elements may need restoring from the JSON the
   * generic parse produced, {@code null} for the element types that never do (so a list of strings or longs is not walked).
   */
  private static Type restoredElementType(final Property property) {
    final String ofType = property.getOfType();
    if (ofType == null)
      return null;
    final Type elementType = Type.getTypeByName(ofType);
    if (elementType == null)
      return null;
    return switch (elementType) {
      case DECIMAL, DOUBLE, FLOAT, DATE, BINARY -> elementType;
      default -> null;
    };
  }

  /**
   * One element of a declared container, restored from what the generic parse made of it:
   * <ul>
   *   <li>FLOAT/DOUBLE: the {@link NonFiniteNumbers} marker string is the number it stands for;</li>
   *   <li>DATE: an export written before the type tree covered a DATE inside a container holds the serializer's epoch
   *   MILLISECONDS at UTC midnight, where the scalar the declaration reads is an epoch DAY. The tree now writes the date as text,
   *   so a number can only be one of those files (issue #10391);</li>
   *   <li>BINARY: an export of the same age holds the bytes as a JSON array, never converted back.</li>
   * </ul>
   * Returns {@code item} itself when there is nothing to restore.
   */
  private static Object restoreElement(final Type elementType, final Object item) {
    switch (elementType) {
    case FLOAT, DOUBLE -> {
      if (item instanceof String text) {
        final Double marker = NonFiniteNumbers.decode(text);
        if (marker != null)
          return marker;
      }
    }
    case DATE -> {
      if (item instanceof Number millis)
        return Instant.ofEpochMilli(millis.longValue()).atZone(ZoneOffset.UTC).toLocalDate();
    }
    case BINARY -> {
      if (item instanceof List<?> bytes) {
        final byte[] result = new byte[bytes.size()];
        for (int i = 0; i < result.length; ++i)
          if (bytes.get(i) instanceof Number number)
            result[i] = number.byteValue();
          else
            return item;
        return result;
      }
    }
    default -> {
    }
    }
    return item;
  }

  /**
   * Remaps every LINK-typed value in {@code properties} in place, consulting {@code ridIndex} for the schema-declared
   * LINK properties of {@code type} (scalar LINK, and LIST/MAP declared {@code OF LINK}). A value that {@code
   * ridIndex} does not (yet) know about is replaced by its {@link #standInOf stand-in} and returned with its position in the record.
   * <p>
   * An undeclared property is inspected only when the type tree names it: without a declared type or a type tree there is
   * no reliable way to tell a LINK string ("#12:34") apart from an ordinary string that merely looks like one, while a
   * value the tree reads as a link is a RID at any depth (issue #10201).
   */
  private List<PendingLink> remapLinkProperties(final DocumentType type, final Map<String, Object> properties,
      final JSONObject hints) {
    if (properties.isEmpty())
      return List.of();

    final List<PendingLink> unresolved = new ArrayList<>(0);
    final List<Object> path = new ArrayList<>();

    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      final Object value = entry.getValue();
      if (value == null)
        continue;

      final String name = entry.getKey();
      final Property property = type != null ? type.getPolymorphicPropertyIfExists(name) : null;
      final Type propertyType = property != null ? property.getType() : null;

      if (propertyType == Type.LINK)
        entry.setValue(remapLinkValue(value, name, new Object[0], unresolved));
      else if (propertyType == Type.LIST && "LINK".equalsIgnoreCase(property.getOfType()) && value instanceof List<?> list) {
        final List<Object> remapped = new ArrayList<>(list.size());
        for (final Object item : list)
          remapped.add(remapLinkValue(item, name, new Object[] { remapped.size() }, unresolved));
        entry.setValue(remapped);
      } else if (propertyType == Type.MAP && "LINK".equalsIgnoreCase(property.getOfType()) && value instanceof Map<?, ?> valueMap) {
        final Map<Object, Object> remapped = new HashMap<>();
        for (final Map.Entry<?, ?> mapEntry : valueMap.entrySet())
          remapped.put(mapEntry.getKey(),
              remapLinkValue(mapEntry.getValue(), name, new Object[] { mapEntry.getKey() }, unresolved));
        entry.setValue(remapped);
      } else if (hints != null && hints.has(name))
        // AN UNDECLARED LINK, AT ANY DEPTH: THE TYPE TREE MADE IT A RID, SO IT IS ONE (issue #10201)
        entry.setValue(remapRids(value, name, path, unresolved));
    }

    return unresolved.isEmpty() ? List.of() : unresolved;
  }

  /**
   * Remaps, in place, every RID inside {@code value} - a value the type tree decoded, so its lists, maps and embedded
   * documents are this import's own mutable instances - and records the ones not resolvable yet with their path.
   */
  private Object remapRids(final Object value, final String property, final List<Object> path,
      final List<PendingLink> unresolved) {
    if (value instanceof RID rid) {
      final RID newRid = ridIndex.get(rid);
      if (newRid != null)
        return newRid;
      unresolved.add(new PendingLink(property, path.toArray(), rid));
      return standInOf(rid);
    }

    if (value instanceof List<?> list) {
      @SuppressWarnings("unchecked")
      final List<Object> items = (List<Object>) list;
      for (int i = 0; i < items.size(); i++) {
        path.add(i);
        items.set(i, remapRids(items.get(i), property, path, unresolved));
        path.removeLast();
      }
    } else if (value instanceof Map<?, ?> map) {
      @SuppressWarnings("unchecked")
      final Map<Object, Object> entries = (Map<Object, Object>) map;
      for (final Map.Entry<Object, Object> entry : entries.entrySet()) {
        path.add(entry.getKey());
        entry.setValue(remapRids(entry.getValue(), property, path, unresolved));
        path.removeLast();
      }
    } else if (value instanceof MutableDocument document && document.getIdentity() == null) {
      for (final String name : new ArrayList<>(document.getPropertyNames())) {
        path.add(name);
        document.set(name, remapRids(document.get(name), property, path, unresolved));
        path.removeLast();
      }
    }
    return value;
  }

  /**
   * Resolves a single LINK value (the exported source RID, as a String) to the RID the referenced record was
   * actually recreated at. If {@code ridIndex} has no mapping yet for it - the referenced record has not been
   * imported so far - its OLD/source RID is recorded into {@code unresolved} and its {@link #standInOf stand-in} is returned, to be
   * revisited by {@link #reconcileUnresolvedLinks}.
   */
  private Object remapLinkValue(final Object value, final String property, final Object[] path,
      final List<PendingLink> unresolved) {
    final RID oldRid;
    if (value instanceof RID rid)
      // A link the type tree decoded is a RID already, whatever the declaration says: a MAP OF LINK with the key "t" is read through
      // a tree, and was left on its source RID because only a String was mapped (issue #10483)
      oldRid = rid;
    else if (value instanceof String string)
      try {
        oldRid = new RID(string);
      } catch (final Exception e) {
        // Not a RID-shaped string. Schema says this is a LINK, but the data disagrees - leave it for the normal
        // property conversion/validation path to deal with rather than silently swallowing it here.
        return value;
      }
    else
      return value;

    final RID newRid = ridIndex.get(oldRid);
    if (newRid != null)
      return value instanceof RID ? newRid : newRid.toString();

    unresolved.add(new PendingLink(property, path, oldRid));
    final RID standIn = standInOf(oldRid);
    return value instanceof RID ? standIn : standIn.toString();
  }

  /**
   * What a record holds in place of a link to a record the file has not reached yet: the source RID moved to a negative bucket id,
   * where no record is (issue #15981). The source RID itself can be the identity a record has in this database, so a UNIQUE index
   * over the link met the key of a resolved link twice. Two links share a stand-in only when they share their target, so what the
   * constraint does forbid is still refused, and unlike a null it is accepted by a property that is mandatory or not null, and by an
   * index that takes no null. The ids start from -2, -1 being the bucket of the null link. A source RID that has a negative bucket
   * already names no record: it goes to the other end of the negative ids, so it does not meet the stand-in of another link.
   */
  private static RID standInOf(final RID sourceRid) {
    final int bucketId = sourceRid.getBucketId();
    return new RID(bucketId >= 0 ? -2 - bucketId : Integer.MIN_VALUE - 1 - bucketId, sourceRid.getPosition());
  }

  /**
   * Revisits every record that {@link #loadProperties} could not fully resolve LINK values for on first pass (a
   * forward reference to a record imported later in the source stream), now that the whole file has been read and
   * every old-to-new RID mapping is known. A link still unresolved after this (the referenced record was never imported
   * at all - excluded from the export, or a genuinely dangling link in the source database) is set to null, or dropped
   * from a {@code LIST OF} / {@code MAP OF} that holds no null, and counted in {@code danglingLinks}: left on its source
   * RID, it named whatever record of THIS database the import placed there (issue #10201).
   * <p>
   * A failure reconciling one record is handled exactly like a per-record failure in the main import loop (issue #6468,
   * {@link #load}): logged, counted into {@code context.errors}, and either aborted via {@link ImportException} or skipped per
   * {@code skipOnRowError}, rather than propagating raw and uncounted past this method. A skipped record is in the database already:
   * its waiting links are cleared (see {@link #clearUnresolvedLinks}).
   */
  private void reconcileUnresolvedLinks(final DatabaseInternal database, final ImporterContext context, final boolean skipOnRowError,
      final boolean ownsTransaction, final boolean[] txOpen, final TransactionContext[] ownTx) {
    if (pendingLinkReconciliation.isEmpty())
      return;

    int reconciled = 0;
    for (final Map.Entry<RID, List<PendingLink>> entry : pendingLinkReconciliation.entrySet()) {
      try {
        if (!rewriteLinks(database, entry.getKey(), entry.getValue(), false, context.danglingLinks))
          continue;

        // Skip mode commits each record inside its handler, as load() does, so a refused commit skips this record only
        if (skipOnRowError) {
          ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
          ImporterTransactions.beginOwnTransaction(database, txOpen, ownTx);
        }
      } catch (final Exception e) {
        // Same per-record failure handling as the main import loop (issue #6468): logged, counted, and either aborts the
        // whole import or is skipped per -onRowError, exactly like any other record failure, instead of propagating raw and
        // uncounted. A link to a record missing from the export fails here too when its property is MANDATORY or NOT NULL.
        LogManager.instance().log(this, Level.SEVERE, "Error on reconciling forward-referenced LINK propert(y/ies) for record '%s'", e, entry.getKey());
        context.errors.incrementAndGet();
        if (!skipOnRowError)
          throw new ImportException("Error on reconciling forward-referenced LINK properties for record " + entry.getKey(), e);

        ImporterTransactions.rollbackOwnTransaction(database, txOpen, ownTx);
        ImporterTransactions.beginOwnTransaction(database, txOpen, ownTx);
        clearUnresolvedLinks(database, entry.getKey(), entry.getValue(), txOpen, ownTx);
        continue;
      }

      // Mirrors the periodic commit granularity of the main import loop (see load()): without this, every record
      // touched here rides in the single transaction still open when the main loop finished, on top of the batches
      // already committed for the initial load, producing one very large WAL transaction for a restore with many
      // forward-referencing LINK properties. Skip mode committed every record individually above, same reasoning as the
      // main loop: a failed record's rollback must never discard an earlier, already-reconciled one riding in the
      // same batch. Same ownsTransaction gate as load()'s own periodic commit, and for the same
      // reason (issue #6561): skip mode never reaches here when the caller owns the transaction (rejected eagerly
      // in load()), and the default mode must not commit a transaction it doesn't own either.
      if (ownsTransaction && !skipOnRowError && ++reconciled % commitEvery == 0) {
        ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
        ImporterTransactions.beginOwnTransaction(database, txOpen, ownTx);
      }
    }

    pendingLinkReconciliation.clear();
  }

  private void warnAboutDanglingLinks(final ImporterContext context, final long danglingLinksBefore) {
    final long dangling = context.danglingLinks.get() - danglingLinksBefore;
    if (dangling > 0) {
      context.warnings.incrementAndGet();
      LogManager.instance().log(this, Level.WARNING,
          "%d link(s) point to records that are not in the export (deleted before it was taken, or excluded from it): they are "
              + "imported as null", null, dangling);
    }
  }

  /**
   * Rewrites the waiting links of one record, saves it and validates it.
   *
   * @param clear whether every waiting link is cleared, rather than resolved
   *
   * @return false when there is no record to rewrite
   */
  private boolean rewriteLinks(final DatabaseInternal database, final RID rid, final List<PendingLink> links, final boolean clear,
      final AtomicLong danglingLinks) {
    final Record record = database.lookupByRID(rid, true);
    if (!(record instanceof Document document))
      return false;

    final MutableDocument mutable = document.modify();
    // The references are rewritten from this very record's reloaded content: no stale-read refusal (#8610)
    mutable.clearBasedOnStaleRead();
    final DocumentType type = document.getType();
    final Set<String> rewritten = resolveLinksOf(mutable, rid, links, clear, danglingLinks);

    // The record was saved with the check of its links' target types suspended (see saveReadRecord): this is where it is made.
    // A save validates the whole record; a record none of whose links was found to replace is validated as it stands. That is one
    // more validation for each record that waited for a link, and only for those: the price of keeping the check on a big restore.
    // The rewrite of the links is the second half of creating the record, so a READONLY link property is not refused as altered
    // here (issue #12722): only for the one save, of this record, and for the properties rewritten above. Every other constraint
    // is checked as always, and so is READONLY on anything a listener of this save writes
    if (rewritten != null) {
      try (final ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(mutable, rewritten)) {
        // A veto is a failure like any other: ignored, it would leave the record with the stand-ins of its links
        if (!mutable.saveReportingVeto())
          throw RecordVetoedException.ofUpdate(type.getName(), rid);
      }
    } else
      mutable.validate();
    return true;
  }

  /**
   * Resolves the waiting links of one record in place, without saving it.
   *
   * @param record what names the record in the log
   * @param clear  whether every waiting link is cleared, rather than resolved
   *
   * @return the properties whose links were rewritten, null when there is none
   */
  private Set<String> resolveLinksOf(final MutableDocument mutable, final Object record, final List<PendingLink> links,
      final boolean clear, final AtomicLong danglingLinks) {
    // The properties whose links are rewritten, null while there is none
    Set<String> rewritten = null;

    // A PROPERTY IS REWRITTEN ONCE, WHATEVER THE NUMBER OF ITS LINKS: ONE COPY OF EACH CONTAINER ON THE WAY TO THEM, ONE set()
    final DocumentType type = mutable.getType();
    for (final Map.Entry<String, Object> site : linkSitesByProperty(links).entrySet()) {
      final String name = site.getKey();
      // A LIST OF or MAP OF holds no null element: one whose target is missing is removed from it instead
      final Property property = type.getPolymorphicPropertyIfExists(name);
      final boolean removeIfMissing =
          property != null && property.getOfType() != null && (property.getType() == Type.LIST || property.getType() == Type.MAP);
      final LinkResolution resolution = new LinkResolution(record, name, clear, danglingLinks);
      final Object updated = resolveLinks(mutable.get(name), site.getValue(), removeIfMissing, resolution);
      if (resolution.replaced == 0)
        continue;

      mutable.set(name, updated);
      if (rewritten == null)
        rewritten = new HashSet<>();
      rewritten.add(name);
    }
    return rewritten;
  }

  /**
   * Takes the waiting links out of a record whose resolution was refused under {@code -onRowError skip}, so that it does not keep
   * their stand-ins. The failure is counted already: a record that is refused without its links as well (a link that is mandatory or
   * not null) is left as it is, with links that name no record.
   */
  private void clearUnresolvedLinks(final DatabaseInternal database, final RID rid, final List<PendingLink> links,
      final boolean[] txOpen, final TransactionContext[] ownTx) {
    if (links.isEmpty())
      return;
    try {
      rewriteLinks(database, rid, links, true, null);
      ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Record '%s' keeps links that name no record: they cannot be cleared", e, rid);
      ImporterTransactions.rollbackOwnTransaction(database, txOpen, ownTx);
    }
    ImporterTransactions.beginOwnTransaction(database, txOpen, ownTx);
  }

  /**
   * The positions of the pending links of one record, by property, in the order of the property names. A property that is a link
   * itself maps to the source RID of its target; a container maps to the {@link LinkSite} of the positions inside it.
   */
  private static Map<String, Object> linkSitesByProperty(final List<PendingLink> links) {
    final Map<String, Object> sites = new TreeMap<>();
    for (final PendingLink link : links) {
      final Object[] path = link.path();
      if (path.length == 0) {
        sites.put(link.property(), link.oldRid());
        continue;
      }

      LinkSite site = (LinkSite) sites.computeIfAbsent(link.property(), property -> new LinkSite());
      for (int i = 0; i < path.length - 1; i++)
        site = site.inner(path[i]);
      site.below.put(path[path.length - 1], link.oldRid());
    }
    return sites;
  }

  /**
   * {@code current} with the links at {@code site} resolved: each one that still holds its {@link #standInOf stand-in} is
   * replaced by the identity of the record that took its place, or by null when the export does not hold it. Containers are
   * copied rather than changed, since a value read from a record is not necessarily mutable, and each one only once, however many
   * links it holds: an element of a {@code LIST OF} / {@code MAP OF} whose target is missing is taken out of the copy, a list's
   * in a single pass at the end, since a removal in the middle moves everything after it. An embedded document is modified
   * through its owner. Returns {@code current} itself when nothing under it was replaced.
   *
   * @param site            the source RID of a link at this position, or the {@link LinkSite} of the links below it
   * @param removeIfMissing whether an element of the container at this position, whose target is missing, is removed from it
   */
  private Object resolveLinks(final Object current, final Object site, final boolean removeIfMissing, final LinkResolution resolution) {
    if (site instanceof RID oldRid) {
      if (!(current instanceof Identifiable identifiable) || !standInOf(oldRid).equals(identifiable.getIdentity()))
        return current;

      if (resolution.clear) {
        resolution.replaced++;
        return null;
      }

      // Null when the target is not in the export: deleted before it was taken, or left out of it. Its old RID names
      // another record of this database, or none, so it is cleared rather than kept (issue #10201)
      final RID newRid = ridIndex.get(oldRid);
      resolution.replaced++;
      if (newRid == null) {
        resolution.danglingLinks.incrementAndGet();
        LogManager.instance().log(this, Level.FINE, "Record %s: the link %s in property '%s' points to a record that is not in the "
            + "export, it is set to null", null, resolution.record, oldRid, resolution.property);
      }
      return newRid;
    }

    final Map<Object, Object> below = ((LinkSite) site).below;
    final int replacedBefore = resolution.replaced;

    if (current instanceof List<?> list) {
      final List<Object> copy = new ArrayList<>(list);
      boolean removed = false;
      for (final Map.Entry<Object, Object> next : below.entrySet()) {
        if (!(next.getKey() instanceof Integer index) || index >= copy.size())
          continue;

        final int before = resolution.replaced;
        final Object resolved = resolveLinks(copy.get(index), next.getValue(), false, resolution);
        if (resolution.replaced == before)
          continue;

        if (resolved == null && removeIfMissing && next.getValue() instanceof RID) {
          // LEFT IN PLACE UNTIL THE END: THE POSITIONS OF THE OTHER LINKS ARE THE ONES OF THE LIST AS IT WAS READ
          copy.set(index, MISSING_ELEMENT);
          removed = true;
        } else
          copy.set(index, resolved);
      }
      if (removed)
        copy.removeIf(element -> element == MISSING_ELEMENT);
      return resolution.replaced > replacedBefore ? copy : current;
    }

    if (current instanceof Map<?, ?> map) {
      final Map<Object, Object> copy = new LinkedHashMap<>(map);
      for (final Map.Entry<Object, Object> next : below.entrySet()) {
        final Object key = next.getKey();
        if (!copy.containsKey(key))
          continue;

        final int before = resolution.replaced;
        final Object resolved = resolveLinks(copy.get(key), next.getValue(), false, resolution);
        if (resolution.replaced == before)
          continue;

        if (resolved == null && removeIfMissing && next.getValue() instanceof RID)
          copy.remove(key);
        else
          copy.put(key, resolved);
      }
      return resolution.replaced > replacedBefore ? copy : current;
    }

    if (current instanceof ImmutableEmbeddedDocument || current instanceof MutableEmbeddedDocument) {
      final MutableEmbeddedDocument mutable = current instanceof ImmutableEmbeddedDocument immutable ?
          immutable.modify() :
          (MutableEmbeddedDocument) current;
      for (final Map.Entry<Object, Object> next : below.entrySet()) {
        if (!(next.getKey() instanceof String name))
          continue;

        final int before = resolution.replaced;
        final Object resolved = resolveLinks(mutable.get(name), next.getValue(), false, resolution);
        if (resolution.replaced != before)
          mutable.set(name, resolved);
      }
      return mutable;
    }
    return current;
  }

  /** What the resolution of the links of one property of one record has done so far. */
  private static final class LinkResolution {
    private final Object     record;
    private final String     property;
    /** Whether every link is cleared, wherever its target is. */
    private final boolean    clear;
    private final AtomicLong danglingLinks;
    /** The links found at the position they were recorded at and replaced. */
    private int              replaced;

    private LinkResolution(final Object record, final String property, final boolean clear, final AtomicLong danglingLinks) {
      this.record = record;
      this.property = property;
      this.clear = clear;
      this.danglingLinks = danglingLinks;
    }
  }

  /**
   * The pending links inside one container of a record: for each list position, map key or embedded property name, either the
   * source RID of the link there, or the {@link LinkSite} of the links inside the container that is there.
   */
  private static final class LinkSite {
    private final Map<Object, Object> below = new HashMap<>();

    private LinkSite inner(final Object step) {
      if (below.get(step) instanceof LinkSite site)
        return site;
      final LinkSite site = new LinkSite();
      below.put(step, site);
      return site;
    }
  }

  private Map<String, Object> json2map(final DatabaseInternal database, final JSONObject json, final JSONObject hints) {
    final Map<String, Object> map = new HashMap<>();
    for (final String k : json.keySet()) {
      // A VALUE THE TYPE TREE NAMES IS READ THROUGH IT (issue #10201), ANY OTHER AS A FILE WITHOUT ONE IS
      final Object hint = hints != null ? hints.opt(k) : null;
      final Object value = hint != null ?
          ValueTypeHints.decode(database, json.get(k), hint, v -> convertFromJSONType(database, v)) :
          convertFromJSONType(database, json.get(k));
      map.put(k, value);
    }
    return map;
  }

  private Object convertFromJSONType(DatabaseInternal database, Object value) {
    if (value instanceof JSONObject json) {
      if (json.has("t")) {
        String embeddedTypeName = json.getString("t");

        final DocumentType type = database.getSchema().getType(embeddedTypeName);

        if (type instanceof LocalVertexType) {
          final MutableVertex v = database.newVertex(embeddedTypeName);
          v.fromJSON((JSONObject) value);
          value = v;
        } else if (type != null) {
          final MutableEmbeddedDocument embeddedDocument = ((DatabaseInternal) database).newEmbeddedDocument(null,
              embeddedTypeName);
          // A FILE WITHOUT A TYPE TREE: THE EMBEDDED PROPERTIES KEEP AN '@'-PREFIXED NAME THAT IS NOT RESERVED (issue #14170)
          ValueTypeHints.loadExportedProperties(embeddedDocument,
              new JsonSerializer(database).json2map(((JSONObject) value).getJSONObject("p")));
          value = embeddedDocument;
        }
      } else {
        final Map<String, Object> map = new HashMap<>();
        for (final String k : json.keySet()) {
          final Object v = convertFromJSONType(database, json.get(k));
          map.put(k, v);
        }
        value = map;
      }
    } else if (value instanceof JSONArray array) {
      final List<Object> list = new ArrayList<>();
      for (int i = 0; i < array.length(); ++i)
        list.add(convertFromJSONType(database, array.get(i)));
      value = list;
    }

    return value;
  }

}
