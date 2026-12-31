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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.integration.importer.AnalyzedEntity;
import com.arcadedb.integration.importer.AnalyzedSchema;
import com.arcadedb.integration.importer.ImportException;
import com.arcadedb.integration.importer.ImporterContext;
import com.arcadedb.integration.importer.ImporterSettings;
import com.arcadedb.integration.importer.ImporterTransactions;
import com.arcadedb.integration.importer.Parser;
import com.arcadedb.integration.importer.SourceSchema;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.google.gson.Gson;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.gson.stream.MalformedJsonException;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;

import static com.google.gson.stream.JsonToken.BEGIN_ARRAY;
import static com.google.gson.stream.JsonToken.BEGIN_OBJECT;
import static com.google.gson.stream.JsonToken.END_ARRAY;
import static com.google.gson.stream.JsonToken.END_OBJECT;

/**
 * When the import owns the transaction ({@link ImporterContext#importOwnsTransaction}), {@code parseRecords} commits
 * every {@code -commitEvery} records (issue #12739): an import that fails keeps the batches already committed and rolls
 * back the one in flight, and says so. Under {@code -onRowError skip} it commits every record in a transaction of its
 * own instead, so one record can be discarded without touching the others. When the caller already holds a
 * transaction, the records are created in it and nothing here commits: a nested commit is independently durable, so
 * the caller's rollback would not take them back (issue #8171).
 * {@code -onRowError skip} is refused in that case, since discarding one record would mean rolling back the caller's.
 * See {@link ImporterSettings#isSkipOnRowError()} for the full contract.
 */
public class JSONImporterFormat implements FormatImporter {
  static class CascadingProperties {
    final CascadingProperties parent;
    final Map<String, Object> map;

    public CascadingProperties(final CascadingProperties parent, final Map<String, Object> map) {
      this.parent = parent;
      this.map = map;
    }
  }

  @Override
  public void load(final SourceSchema sourceSchema, final AnalyzedEntity.EntityType entityType, final Parser parser,
      final DatabaseInternal database,
      final ImporterContext context, final ImporterSettings settings) throws IOException {

    final JSONObject mapping = settings.mapping != null ? new JSONObject(settings.mapping) : null;

    JsonToken waitFor = null;
    Object tagValue = null;

    try (final JsonReader reader = new Gson().newJsonReader(parser.getReader())) {
      while (reader.hasNext()) {
        JsonToken token = reader.peek();

        if (mapping == null && token == BEGIN_ARRAY) {
          // A TOP-LEVEL ARRAY WITH NO MAPPING: EVERY OBJECT IN IT IS A RECORD, IMPORTED AS AN ANONYMOUS DOCUMENT LIKE THE
          // SINGLE TOP-LEVEL OBJECT BELOW, EACH IN ITS OWN TRANSACTION UNDER -onRowError skip, SO IT CAN DISCARD ONE. IT
          // USED TO REACH parseRecord() AND DIE ON "Expected BEGIN_OBJECT but was BEGIN_ARRAY", AND THE SNIFFER, WHICH DID
          // NOT KNOW '[' EITHER, DECLARED THE FILE CSV AND IMPORTED NOTHING (ISSUE #10754)
          parseRecords(reader, parser, database, settings, context, null, false);
          // THE RECORDS OF THE ARRAY ARE IN: SAYING SO NOW IS THE ONLY WAY LEFT NOT TO DROP WHAT FOLLOWS IT IN SILENCE (ISSUE #11729)
          if (!endsAfterTopLevelValue(reader))
            throw new ImportException("The JSON source holds one top-level array, which was imported, but more content follows it "
                + "and was not imported: a JSON document is one value. If the source is newline-delimited JSON, split it into "
                + "one document per file or wrap its objects in an array", null);
          return;
        }

        if (mapping == null) {
          // A single top-level object: there is no sibling record to continue with on failure, so -onRowError skip
          // has no recovery to do here - any error still aborts the import.
          if (settings.isSkipOnRowError())
            LogManager.instance()
                .log(this, Level.INFO,
                    "-onRowError skip has no effect on a single top-level JSON object (no -mapping set): there is no "
                        + "sibling record to continue with, so any error still aborts the import");
          // Checked, not discarded: createRecord() returns null at once without a mapping, but a value parseRecord() reads
          // can still fail on its own (a number token only a hostile payload writes, issue #10756), and under -onRowError
          // skip that failure is recorded here instead of thrown. Saving the record with the value as null would be the
          // silent skip the message above says this path does not do.
          final AtomicBoolean recordFailed = new AtomicBoolean();
          final Object record = parseRecord(reader, settings, context, database, mapping, false, recordFailed);
          if (recordFailed.get())
            throw new ImportException("A value of the single top-level JSON object failed to import, aborting the import", null);
          // CHECKED BEFORE THE RECORD IS SAVED: AN IMPORT THAT READ ONE OBJECT, DROPPED EVERYTHING AFTER IT AND REPORTED OK IS
          // WHAT TURNED AN ARCADEDB EXPORT NAMED WITHOUT .jsonl INTO ONE DOCUMENT MADE OF ITS HEADER LINE (ISSUE #11729)
          if (!endsAfterTopLevelValue(reader))
            throw new ImportException(record instanceof Map<?, ?> map && JsonlImporterFormat.isExportHeader(map) ?
                "The source is an ArcadeDB export, which is newline-delimited JSON: import it with the file type 'jsonl' "
                    + "(-fileType jsonl, or WITH fileType = 'jsonl') or name it with the .jsonl extension" :
                "The JSON source holds more than one top-level value: the first object was read and more content follows it. "
                    + "A JSON document is one value: if the source is newline-delimited JSON, wrap its objects in an array",
                null);
          // THE ONE OBJECT IS THE SOURCE'S FIRST ENTRY: -documentsSkipEntries 1 OR MORE SKIPS IT, AS IT SKIPS THE FIRST ENTRY OF AN
          // ARRAY (ISSUE #14277)
          if (record instanceof Map) {
            if (settings.documentsSkipEntries != null && settings.documentsSkipEntries >= 1)
              context.skippedRecords.incrementAndGet();
            else
              saveTopLevelRecord(database, settings, context, (Map<String, Object>) record);
          }
          return;
        }

        switch (token) {
        case BEGIN_OBJECT:
          reader.beginObject();
          break;
        case END_OBJECT:
          reader.endObject();
        case BEGIN_ARRAY:
          parseRecords(reader, parser, database, settings, context, (JSONArray) tagValue, waitFor != token);
          break;
        case NAME:
          final String tag = reader.nextName();
          if (mapping.has(tag) || mapping.has("*")) {
            tagValue = mapping.has(tag) ? mapping.get(tag) : mapping.get("*");
            if (tagValue instanceof JSONArray)
              waitFor = BEGIN_ARRAY;
            else if (tagValue instanceof JSONObject)
              waitFor = BEGIN_OBJECT;
          }
        }
      }
    }
  }

  /**
   * Whether the source ends after the top-level value just read, whitespace aside. The reader is strict, so content after that
   * value - a second object of a newline-delimited source above all - does not parse as a token and is answered here as "it does
   * not end", without being read any further.
   */
  private static boolean endsAfterTopLevelValue(final JsonReader reader) throws IOException {
    try {
      return reader.peek() == JsonToken.END_DOCUMENT;
    } catch (final MalformedJsonException e) {
      return false;
    }
  }

  @Override
  public SourceSchema analyze(final AnalyzedEntity.EntityType entityType, final Parser parser, final ImporterSettings settings,
      final AnalyzedSchema analyzedSchema) {
    return new SourceSchema(this, parser.getSource(), null);
  }

  @Override
  public String getFormat() {
    return "JSON";
  }

  private void parseRecords(final JsonReader reader, final Parser parser, final Database database, final ImporterSettings settings,
      final ImporterContext context,
      final JSONArray mapping, boolean ignore) throws IOException {
    // Each record below commits/rolls back its own nested transaction (database.begin() nests rather than reusing
    // an already-active one - see LocalDatabase#begin()) - but a nested commit() is still independently durable, so
    // on an externally-managed database that could persist a record even if the caller's own transaction later
    // fails. Fail loudly instead; callerTransactionActiveOnEntry is the signal for that (see its Javadoc).
    if (settings.isSkipOnRowError() && context.callerTransactionActiveOnEntry)
      throw ImporterSettings.newExclusiveTransactionRequiredException();

    reader.beginArray();

    // Whether the nested transaction level this loop pushes is still the current one. Every begin() below nests
    // (LocalDatabase#begin() pushes when one is already active), so the level is always this import's own to roll
    // back - the only question a rollback has to answer is whether it is still THERE. It is not, after a commit()
    // that threw: LocalDatabase#commit() pops in a finally whether or not the commit succeeded, so the transaction
    // database.isTransactionActive() then reports is the CALLER's, and rolling it back silently discarded their
    // unrelated pending work (issue #7860, the mechanism #7732 fixed for the TimeSeries append and #7272 for the RDF
    // loop). Set right after every begin, and resolved only through ImporterTransactions, which clears it before a
    // commit and restores it when the commit is refused without popping the transaction (issue #11208): the flag
    // alone, cleared by hand, stranded a rollback-only transaction on the caller's thread.
    final boolean[] txOpen = { false };
    // The transaction the last begin() below pushed, which tells a refused commit from one that popped it
    final TransactionContext[] ownTx = { null };

    // Whether the transaction the records land in belongs to the import, as opposed to the caller's, and so whether
    // the loop may commit it as it goes and at the end. A nested commit() is independently durable, so beginning and
    // committing our own level inside a caller's transaction made every record survive the caller's rollback
    // (issue #8171). Read once, here, before anything below opens a transaction: after that one is always active.
    // When the caller owns it, the records are created in the caller's transaction and the caller decides when, and
    // whether, to commit - exactly as JsonlImporterFormat, CSVImporterFormat and RDFImporterFormat do.
    final boolean ownsTransaction = context.importOwnsTransaction(database);

    if (ownsTransaction)
      ImporterTransactions.beginOwnTransaction(database, txOpen, ownTx);
    try {
      parseRecordsArray(reader, parser, database, settings, context, mapping, ignore, txOpen, ownTx, ownsTransaction);
    } catch (final IOException | RuntimeException e) {
      // Gated on the loop's own transaction being the live one rather than on database.isTransactionActive() alone: a
      // failure that left our own level on the stack still has to discard it, and one that did not - a commit() that
      // popped it - must not reach past it for whatever is underneath.
      ImporterTransactions.rollbackOwnTransaction(database, txOpen, ownTx);
      throw e;
    }
  }

  private void parseRecordsArray(final JsonReader reader, final Parser parser, final Database database, final ImporterSettings settings,
      final ImporterContext context, final JSONArray mapping, boolean ignore, final boolean[] txOpen,
      final TransactionContext[] ownTx, final boolean ownsTransaction) throws IOException {
    final Object mappingValue = mapping != null && !mapping.isEmpty() ? mapping.get(0) : null;
    JSONObject mappingObject;

    long recordIndex = 0;
    // -documentPropertiesInclude, RESOLVED ONCE FOR THE WHOLE ARRAY RATHER THAN SPLIT AGAIN FOR EVERY RECORD (ISSUE #14277)
    final Set<String> includedProperties = ImporterSettings.includedProperties(settings.documentPropertiesInclude);
    // "abort" mode on a transaction the import owns commits every -commitEvery records. "skip" mode commits every record on its
    // own: only a rollback that takes back no other record can keep the rest of the file importable.
    final boolean batched = ownsTransaction && !settings.isSkipOnRowError();
    // The records read into the batch in flight, the failing one included, and the records the batch commits made durable
    long pendingRecords = 0;
    long committedRecords = 0;
    // createRecord()/convertMap() count a new document/vertex/edge as soon as it is allocated, well before save()/commit(),
    // either of which can still fail: these are the counters as they stood at the beginning of what a failure takes back, so a
    // rolled-back record does not leak into the summary. That is the batch in flight when the loop commits in batches, and the
    // record being read otherwise ("skip" mode, or a caller's transaction, which nothing here rolls back).
    long documentsBefore = context.createdDocuments.get();
    long verticesBefore = context.createdVertices.get();
    long edgesBefore = context.createdEdges.get();
    // Whether the array was imported to its end. Read in the finally, NOT in a catch: a truncated or malformed source
    // (IOException), an array entry that is not an object and a refused last commit all leave the loop without passing
    // through the per-record handler, and each of them takes back the batch in flight like a failing record does
    boolean completed = false;
    try {
      while (true) {
        if (!batched) {
          documentsBefore = context.createdDocuments.get();
          verticesBefore = context.createdVertices.get();
          edgesBefore = context.createdEdges.get();
        }

        final JsonToken next;
        try {
          next = reader.peek();
        } catch (final RuntimeException e) {
          // Right here, the active transaction is this loop's own level (either parseRecords()'s initial database.begin()
          // or this loop's own, after the last commit), so rolling it back is right - txOpen says so and is true on every
          // path that reaches this line.
          ImporterTransactions.rollbackOwnTransaction(database, txOpen, ownTx);
          throw e;
        }
        if (next != BEGIN_OBJECT) {
          if (next != END_ARRAY)
            // NAMED HERE: reader.endArray() BELOW WOULD REFUSE IT TOO, BUT AS "Expected END_ARRAY but was NUMBER". THE
            // TRANSACTION THIS LOOP HOLDS IS ROLLED BACK BY parseRecords()'s CATCH
            throw new ImportException(
                "Cannot import the JSON array entry at " + reader.getPath() + ": it is a " + next + ", only an object is a record");
          break;
        }
        ++recordIndex;
        ++pendingRecords;

        if (mappingValue instanceof JSONObject object) {
          mappingObject = object;
          ignore = false;
        } else
          mappingObject = null;

        // Set by parseRecord()/parseArray() if a nested BEGIN_OBJECT/BEGIN_ARRAY recursion failed somewhere below this
        // record: the only safe way to discard that partial write is to roll back this whole top-level record's own
        // transaction below.
        final AtomicBoolean recordFailed = new AtomicBoolean();

        try {
          // -documentsSkipEntries DROPS THE FIRST N ANONYMOUS RECORDS, COUNTED IN skippedRecords AS THE DELIMITED-TEXT IMPORTERS
          // COUNT THEIRS, AND IN parsed AS A SKIPPED XML OBJECT IS. SKIPPED UNREAD: BUILDING THE MAP OF A RECORD THAT IS THROWN AWAY
          // ONLY FEEDS THE GARBAGE COLLECTOR. A MAPPED IMPORT KEEPS ITS OWN @ignore DIRECTIVE INSTEAD (ISSUE #14277)
          if (mappingObject == null && settings.documentsSkipEntries != null && recordIndex <= settings.documentsSkipEntries) {
            reader.skipValue();
            context.parsed.incrementAndGet();
            context.skippedRecords.incrementAndGet();
          } else {
            final Object record = parseRecord(reader, settings, context, database, mappingObject, ignore, recordFailed);
            if (recordFailed.get())
              throw new ImportException("A nested object/array failed to import, skipping the whole record", null);

            // ONLY A RECORD WITH NO MAPPING AT ALL IS AN ANONYMOUS DOCUMENT. WITH A MAPPING OBJECT, a Map COMING BACK
            // MEANS createRecord() REFUSED THE RECORD (MISSING @cat/@type, UNRESOLVABLE @type, OR AN EDGE DEFERRED TO
            // THE MAPPING PHASE) - MATERIALIZING IT INTO settings.documentTypeName SAVED EXACTLY WHAT THE IMPORTER HAD
            // JUST LOGGED AS SKIPPED (ISSUE #6812)
            if (record instanceof Map && mappingObject == null)
              saveAnonymousRecord(database, settings, context, (Map<String, Object>) record, includedProperties);
          }

          // The flag is cleared BEFORE the call (a commit that pops our nested level leaves somebody else's transaction
          // on top, issue #7860) and restored when the commit is refused without popping it, so the catch below still
          // rolls it back (issue #11208). In "abort" mode only every -commitEvery records: one commit per record made a
          // large array import dominated by the write-ahead log and the page flush, not by parsing (issue #12739).
          // A -commitEvery of zero or less has no batch to fill, so every record commits, as it did before.
          if (ownsTransaction && (!batched || pendingRecords >= settings.commitEvery || ImporterTransactions.isBatchLarge(ownTx[0]))) {
            ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
            if (batched) {
              committedRecords += pendingRecords;
              documentsBefore = context.createdDocuments.get();
              verticesBefore = context.createdVertices.get();
              edgesBefore = context.createdEdges.get();
            }
            pendingRecords = 0;
          }
        } catch (final RuntimeException e) {
          ImporterTransactions.rollbackOwnTransaction(database, txOpen, ownTx);

          // The finally below restores the counters and reports a partial import
          if (!settings.isSkipOnRowError())
            throw e;

          context.createdDocuments.set(documentsBefore);
          context.createdVertices.set(verticesBefore);
          context.createdEdges.set(edgesBefore);
          pendingRecords = 0;

          // The underlying JsonReader is positioned right after the offending record, so it's safe to continue with
          // the next array entry.
          logSkippedRecord("JSON record #" + recordIndex, e);
          context.errors.incrementAndGet();
        }

        // By liveness, not by the flag alone: a listener or trigger of a record that resolved the import's transaction
        // leaves the flag set, and the next record of the batch would then be saved with no transaction begun
        if (ownsTransaction && !ImporterTransactions.isOwnTransactionLive(database, txOpen[0], ownTx[0]))
          ImporterTransactions.beginOwnTransaction(database, txOpen, ownTx);

        // recordIndex, NOT context.parsed: parseRecord() increments context.parsed for every nested object it
        // recurses into too (a BEGIN_OBJECT property, or a BEGIN_OBJECT array entry via parseArray()), so a record
        // with even one nested object pushed context.parsed two past where this array's own entry count actually
        // was, making the cap trip after fewer TOP-LEVEL records than requested. recordIndex is incremented exactly
        // once per top-level array object above, which is what '-parsingLimitEntries N' means here - the same '>='
        // as XMLImporterFormat.load()'s cap (ISSUE #7341): the record that trips it is still imported, so N of them
        // land, not N-1. reader.endArray() below requires the array to be fully consumed first, so whatever records
        // the limit left unread are skipped rather than parsed (#7482). parser.getPosition(), not the more precise
        // per-token position XMLImporterFormat uses: Gson's JsonReader does its own internal buffering the same way
        // the XML fix worked around, so this byte budget carries the same "coarse as one buffer full" caveat.
        if ((settings.parsingLimitEntries > 0 && recordIndex >= settings.parsingLimitEntries)
            || (settings.parsingLimitBytes > 0 && parser.getPosition() > settings.parsingLimitBytes)) {
          while (reader.hasNext())
            reader.skipValue();
          break;
        }
      }

      // Outside the per-record try: a refusal here reaches parseRecords()'s catch, which finds the flag restored and rolls
      // back. It carries the last, partial batch, which the finally below takes out of the counters
      if (ownsTransaction)
        ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
      completed = true;
    } finally {
      if (!completed) {
        // What the report calls "created" has to be what survived. The import's own transaction in flight is rolled back
        // above or by parseRecords()'s catch, on every path that reaches this line; under a caller's transaction the record
        // that failed is the one left out, as it always was
        context.createdDocuments.set(documentsBefore);
        context.createdVertices.set(verticesBefore);
        context.createdEdges.set(edgesBefore);

        if (committedRecords > 0)
          LogManager.instance().log(this, Level.WARNING,
              "JSON import failed: the import is PARTIAL - %,d records were made durable by earlier batch commits and stay on "
                  + "the disk, the other %,d read since the last commit were rolled back", null, committedRecords,
              pendingRecords);
      }
    }

    reader.endArray();
  }

  /**
   * A JSON number as the value it spells, decoded by {@link JSONObject#parseNumber(String)}, the same decoder the HTTP API
   * and every other JSON reader of the project use: an {@code Integer} or a {@code Long} for an integer, a {@code Double}
   * when a double holds the token, a {@code BigDecimal} otherwise. Every number used to be read as a {@code double}, so
   * {@code 42} was stored as {@code 42.0} and {@code 9007199254740993} as {@code 9007199254740992} (issues #10754, #10756),
   * and a second decoder here then disagreed with that one on decimals of more than 17 digits and on hostile tokens.
   */
  private Object readNumber(final JsonReader reader, final ImporterSettings settings, final AtomicBoolean recordFailed)
      throws IOException {
    final String path = reader.getPath();
    final String token = reader.nextString();
    try {
      return JSONObject.parseNumber(token);
    } catch (final JSONException e) {
      // A TOKEN ONLY A HOSTILE PAYLOAD WRITES (1e999999999). THE TOKEN IS CONSUMED, SO THE READER STAYS IN STEP: THE
      // ENCLOSING TOP-LEVEL RECORD IS DISCARDED THE WAY A FAILED NESTED OBJECT DISCARDS IT, NOT BY UNWINDING MID-OBJECT
      if (!settings.isSkipOnRowError())
        throw e;
      logSkippedRecord("JSON number at " + path, e);
      recordFailed.set(true);
      return null;
    }
  }

  /**
   * The type of the unique {@code @id} property, declared from the first record's value when the mapping names no
   * {@code @idType}. The first value is one sample of a whole column, so a number declares the widest type of its kind
   * rather than its own: an INTEGER id column refuses the first id past 2^31, and a DOUBLE one rounds two decimal ids
   * that differ past the 17th digit into one key of the unique index, which then discards the second record as an
   * already imported one (issue #10756).
   */
  static Type idTypeOf(final Object idValue) {
    return switch (idValue) {
      case Integer i -> Type.LONG;
      case Long l -> Type.LONG;
      case Short s -> Type.LONG;
      case Byte b -> Type.LONG;
      case Number n -> Type.DECIMAL;
      default -> Type.getTypeByValue(idValue);
    };
  }

  /**
   * Saves a single top-level object in a transaction of its own, unless the caller holds one. Nothing on this path opened one, so
   * only the command line, whose import keeps a transaction open throughout, could save it: {@code IMPORT DATABASE} of a source
   * holding one object was refused with "Transaction not begun", naming no problem with the source (issue #11311).
   */
  private static void saveTopLevelRecord(final Database database, final ImporterSettings settings, final ImporterContext context,
      final Map<String, Object> map) {
    final boolean[] txOpen = { false };
    final TransactionContext[] ownTx = { null };
    final boolean ownsTransaction = context.importOwnsTransaction(database);
    final long createdDocumentsBefore = context.createdDocuments.get();

    if (ownsTransaction)
      ImporterTransactions.beginOwnTransaction(database, txOpen, ownTx);
    try {
      saveAnonymousRecord(database, settings, context, map, ImporterSettings.includedProperties(settings.documentPropertiesInclude));
      if (ownsTransaction)
        ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
    } catch (final RuntimeException e) {
      ImporterTransactions.rollbackOwnTransaction(database, txOpen, ownTx);
      context.createdDocuments.set(createdDocumentsBefore);
      throw e;
    }
  }

  private static MutableDocument saveAnonymousRecord(final Database database, final ImporterSettings settings,
      final ImporterContext context, final Map<String, Object> map, final Set<String> includedProperties) {
    // NO MAPPING, SAVE THE RECORD AS A DOCUMENT. COUNTED LIKE EVERY MAPPED ONE, OR THE IMPORT REPORTS 0 DOCUMENTS FOR A
    // SOURCE IT IMPORTED (ISSUE #10754). ONLY THE -documentPropertiesInclude PROPERTIES ARE KEPT: THE MAP IS THE RECORD JUST
    // PARSED, SO IT IS FILTERED IN PLACE (ISSUE #14277)
    database.getSchema().getOrCreateDocumentType(settings.documentTypeName);
    ImporterSettings.retainIncluded(map, includedProperties);
    final MutableDocument document = database.newDocument(settings.documentTypeName).set(map).save();
    context.createdDocuments.incrementAndGet();
    return document;
  }

  /**
   * Logs a skipped record/entry at WARNING (message only) and FINE (full stack trace), used wherever
   * {@code -onRowError skip} discards a JSON record, property, or array entry.
   */
  private void logSkippedRecord(final String what, final RuntimeException e) {
    LogManager.instance().log(this, Level.WARNING, "Error on importing %s, skipping it (reason: %s)", null, what, e.getMessage());
    LogManager.instance().log(this, Level.FINE, "Full error on importing %s", e, what);
  }

  private Object parseRecord(final JsonReader reader, final ImporterSettings settings, final ImporterContext context,
      final Database database,
      final JSONObject mapping, final boolean ignore, final AtomicBoolean recordFailed) throws IOException {
    final CascadingProperties attributes = ignore ? null : new CascadingProperties(null, new LinkedHashMap<>());

    context.parsed.incrementAndGet();

    reader.beginObject();
    while (reader.peek() != END_OBJECT) {
      final String attributeName = reader.nextName();
      Object attributeValue;

      final JsonToken propertyType = reader.peek();
      switch (propertyType) {
      case STRING:
        attributeValue = reader.nextString();
        break;
      case NUMBER:
        attributeValue = readNumber(reader, settings, recordFailed);
        break;
      case BOOLEAN:
        attributeValue = reader.nextBoolean();
        break;
      case NULL:
        reader.nextNull();
        attributeValue = null;
        break;
      case BEGIN_OBJECT:
        boolean ignoreObject = ignore;

        JSONObject mappingObject = null;
        if (mapping != null && mapping.has(attributeName)) {
          final Object mappingValue = mapping.get(attributeName);
          if (mappingValue instanceof JSONObject object)
            mappingObject = object;
          else if (mappingValue instanceof String && "@ignore".equals(mappingValue.toString()))
            ignoreObject = true;
        }
        // Must be caught here, at the call site, not left to unwind through this object's own while loop: by the
        // time it's caught in parseRecords() the outer reader.endObject() below would have been skipped, desyncing
        // the stream for the rest of the array. Setting recordFailed makes parseRecords() discard the whole
        // enclosing top-level record via its normal rollback path instead.
        try {
          attributeValue = parseRecord(reader, settings, context, database, mappingObject, ignoreObject, recordFailed);
        } catch (final RuntimeException e) {
          if (!settings.isSkipOnRowError())
            throw e;
          logSkippedRecord("nested JSON object property '" + attributeName + "'", e);
          recordFailed.set(true);
          attributeValue = null;
        }
        break;

      case BEGIN_ARRAY: {
        final JSONArray mappingArray = mapping != null && mapping.has(attributeName) ? mapping.getJSONArray(attributeName) : null;
        try {
          attributeValue = parseArray(reader, settings, context, database, mappingArray, ignore, recordFailed);
        } catch (final RuntimeException e) {
          if (!settings.isSkipOnRowError())
            throw e;
          logSkippedRecord("JSON array property '" + attributeName + "'", e);
          recordFailed.set(true);
          attributeValue = null;
        }
      }
      break;
      default:
        LogManager.instance().log(this, Level.WARNING, "Skipping property '%s' of type '%s'", attributeName, propertyType);
        context.errors.incrementAndGet();
        continue;
      }

      if (!ignore)
        attributes.map.put(attributeName, attributeValue);
    }

    reader.endObject();

    if (ignore)
      return null;

    resolveProperties(mapping, attributes);

    final Document record = createRecord(database, context, attributes, mapping, settings);
    if (record instanceof MutableDocument document) {
      document.save();
      return record;
    }

    if (record != null)
      // A DUPLICATE @id WITHOUT "@strategy": "merge": createRecord() RETURNED THE EXISTING, IMMUTABLE RECORD.
      // HAND IT BACK SO THE CALLER LINKS TO IT INSTEAD OF RE-MATERIALIZING THE SKIPPED ATTRIBUTES (ISSUE #6812)
      return record;

    return attributes.map;
  }

  private void resolveProperties(final JSONObject mapping, final CascadingProperties attributes) {
    if (mapping == null)
      return;

    for (Map.Entry<String, Object> entry : mapping.toMap().entrySet()) {
      if (entry.getKey().startsWith("@"))
        continue;
      final Object value = entry.getValue();
      if (value instanceof String string && string.startsWith("<") && string.endsWith(">")) {
        final String copyFrom = string.substring(1, string.length() - 1);
        attributes.map.put(entry.getKey(), getAttribute(attributes, copyFrom));
      }
    }
  }

  private Object getAttribute(final CascadingProperties properties, final String name) {
    if (properties == null)
      return null;

    if (name.startsWith("../"))
      return getAttribute(properties.parent, name.substring(3));

    return properties.map.get(name);
  }

  private Document createRecord(final Database database, final ImporterContext context, final CascadingProperties attributes,
      final JSONObject mapping,
      final ImporterSettings settings) {
    if (mapping == null)
      return null;
    //return saveAnonymousRecord(database, settings, (Map<String, Object>) attributes.map);

    if (!mapping.has(Property.CAT_PROPERTY)) {
      LogManager.instance()
          .log(this, Level.WARNING, "No @cat tag defined in mapping object. The following object will be skipped %s", attributes);
      context.errors.incrementAndGet();
      return null;
    }

    if (!mapping.has(Property.TYPE_PROPERTY)) {
      LogManager.instance()
          .log(this, Level.WARNING, "No @type tag defined in mapping object. The following object will be skipped %s", attributes);
      context.errors.incrementAndGet();
      return null;
    }

    String category = mapping.getString(Property.CAT_PROPERTY);
    String typeName = mapping.getString(Property.TYPE_PROPERTY);

    if (typeName.startsWith("<") && typeName.endsWith(">")) {
      // GET TYPE NAME FROM THE OBJECT
      typeName = typeName.substring(1, typeName.length() - 1);
      for (String tName : typeName.split(",")) {
        typeName = (String) getAttribute(attributes, tName);
        if (typeName != null)
          break;
      }
    }

    if (typeName == null) {
      LogManager.instance().log(this, Level.WARNING, "Type is null, skipping object %s", attributes);
      context.errors.incrementAndGet();
      return null;
    }

    final DocumentType type;
    switch (category) {
    case "v":
      type = database.getSchema().getOrCreateVertexType(typeName);
      break;
    case "d":
      type = database.getSchema().getOrCreateDocumentType(typeName);
      break;
    case "e":
      // IGNORE IN THIS PHASE, EDGES WILL BE MANAGED DURING MAPPING
      return null;
    default:
      LogManager.instance().log(this, Level.WARNING, "Record category '%s' not supported", category);
      context.errors.incrementAndGet();
      return null;
    }

    MutableDocument record = null;

    if (mapping.has("@id")) {
      final String id = mapping.getString("@id");
      final Object idValue = getAttribute(attributes, id);

      Property prop = type.getPropertyIfExists(id);
      if (prop == null) {
        if (idValue == null) {
          // NO ID FOUND, SKIP THE RECORD
          LogManager.instance()
              .log(this, Level.WARNING, "@id property not found on current record, skipping record: %s", attributes);
          context.errors.incrementAndGet();
          return null;
        }

        Type propType = idTypeOf(idValue);
        if (mapping.has("@idType"))
          propType = Type.getTypeByName(mapping.getString("@idType").toUpperCase(Locale.ENGLISH));

        prop = type.createProperty(id, propType);
      }

      prop.getOrCreateIndex(Schema.INDEX_TYPE.LSM_TREE, true);

      IndexCursor existent = database.lookupByKey(typeName, id, idValue);
      if (existent.hasNext()) {
        final String strategy = mapping.getString("@strategy", "");
        if ("merge".equalsIgnoreCase(strategy)) {
          record = existent.next().asDocument().modify();
          // The merge writes the imported values, not values computed from the record read: no stale-read refusal (#8610)
          record.clearBasedOnStaleRead();
        } else
          // SKIP IT, RETURN THE EXISTENT ONE
          return existent.next().asDocument();
      }
    }

    if (record == null) {
      switch (category) {
      case "v":
        record = database.newVertex(typeName);
        context.createdVertices.incrementAndGet();
        break;
      case "d":
        record = database.newDocument(typeName);
        context.createdDocuments.incrementAndGet();
        break;
      }
    }

    applyMappingRules(database, context, record, attributes, mapping, settings);

    final LinkedHashMap<String, Object> recordProperties = new LinkedHashMap<>(attributes.map);
    recordProperties.keySet().removeIf(name -> name.startsWith("@"));

    record.set(recordProperties);

    return record;
  }

  private void applyMappingRules(final Database database, final ImporterContext context, final MutableDocument record,
      final CascadingProperties attributes,
      final JSONObject mapping, final ImporterSettings settings) {
    resolveProperties(mapping, attributes);

    // CHECK FOR SPECIAL MAPPING
    for (String mappingName : mapping.keySet()) {
      final Object mappingValue = mapping.get(mappingName);
      final Object attributeValue = getAttribute(attributes, mappingName);

      if (attributeValue == null)
        continue;

      if (mappingValue instanceof JSONObject) {
//        if (!(attributeValue instanceof Map)) {
//          LogManager.instance()
//              .log(this, Level.WARNING, "Defined an object on mapping for property '%s' but found the object of class %s as attribute", mappingName,
//                  attributeValue.getClass());
//          context.errors.incrementAndGet();
//          continue;
//        }
        Object result = convertMap(database, context, record, attributeValue, mappingValue, attributes, settings);
        if (result instanceof Edge)
          // CONVERTED TO EDGE, REMOVE THE PROPERTY ENTIRELY
          attributes.map.remove(mappingName);

      } else if (mappingValue instanceof JSONArray array) {
        if (!(attributeValue instanceof Collection)) {
          LogManager.instance()
              .log(this, Level.WARNING,
                  "Defined an array on mapping for property '%s' but found the object of class %s as attribute", mappingName,
                  attributeValue.getClass());
          context.errors.incrementAndGet();
          continue;
        }

        final Object subMapping = array.get(0);
        for (Iterator<?> it = ((Collection<?>) attributeValue).iterator(); it.hasNext(); ) {
          final Object attributeArrayItem = it.next();
          Object result = convertMap(database, context, record, attributeArrayItem, subMapping, attributes, settings);
          if (result instanceof Edge)
            // CONVERTED TO EDGE, REMOVE THE PROPERTY ENTIRELY
            attributes.map.remove(mappingName);
        }
      } else if (mappingValue instanceof String && "@ignore".equals(mappingValue.toString())) {
        attributes.map.remove(mappingName);
      }

    }
  }

  private List<Object> parseArray(final JsonReader reader, final ImporterSettings settings, final ImporterContext context,
      final Database database,
      final JSONArray mapping, boolean ignore, final AtomicBoolean recordFailed) throws IOException {
    final List<Object> list = ignore ? null : new ArrayList<>();
    reader.beginArray();
    while (reader.peek() != END_ARRAY) {
      Object entryValue;

      final JsonToken entryType = reader.peek();
      switch (entryType) {
      case STRING:
        entryValue = reader.nextString();
        break;
      case NUMBER:
        entryValue = readNumber(reader, settings, recordFailed);
        break;
      case BOOLEAN:
        entryValue = reader.nextBoolean();
        break;
      case NULL:
        reader.nextNull();
        entryValue = null;
        break;
      case BEGIN_OBJECT:
        final JSONObject mappingObject = mapping != null && !mapping.isEmpty() ? mapping.getJSONObject(0) : null;
        // Same reasoning as parseRecord()'s BEGIN_OBJECT case: catch here, at the call site, so a schema-conversion
        // failure on one array item cannot desync the reader for the rest of this array.
        try {
          entryValue = parseRecord(reader, settings, context, database, mappingObject, ignore, recordFailed);
        } catch (final RuntimeException e) {
          if (!settings.isSkipOnRowError())
            throw e;
          logSkippedRecord("JSON array entry", e);
          recordFailed.set(true);
          entryValue = null;
        }
        break;
      case BEGIN_ARRAY:
        final JSONArray mappingArray = mapping != null && !mapping.isEmpty() ? mapping.getJSONArray(0) : null;
        try {
          entryValue = parseArray(reader, settings, context, database, mappingArray, ignore, recordFailed);
        } catch (final RuntimeException e) {
          if (!settings.isSkipOnRowError())
            throw e;
          logSkippedRecord("nested JSON array entry", e);
          recordFailed.set(true);
          entryValue = null;
        }
        break;
      default:
        LogManager.instance().log(this, Level.WARNING, "Skipping entry of type '%s'", entryType);
        context.errors.incrementAndGet();
        continue;
      }

      if (!ignore)
        list.add(entryValue);
    }
    reader.endArray();

    return list;
  }

  private Object convertMap(final Database database, final ImporterContext context, final MutableDocument record,
      final Object value, final Object mapping,
      final CascadingProperties attributes, final ImporterSettings settings) {
    if (mapping instanceof JSONObject mappingObject) {

      final Map<String, Object> attributeMap;
      if (value instanceof Map)
        // CONVERT EMBEDDED MAP INTO A RECORD
        attributeMap = new LinkedHashMap<>((Map<String, Object>) value);
      else
        // TREAT THE VALUE AS ID
        attributeMap = new LinkedHashMap<>();

      final String subCategory = mappingObject.has(Property.CAT_PROPERTY) ? mappingObject.getString(Property.CAT_PROPERTY) : null;
      final String subTypeName = mappingObject.has(Property.TYPE_PROPERTY) ? mappingObject.getString(Property.TYPE_PROPERTY) : null;

      if ("e".equals(subCategory)) {
        // TRANSFORM INTO AN EDGE
        if (subTypeName == null) {
          LogManager.instance()
              .log(this, Level.WARNING, "Cannot convert object into an edge because the edge @type is not defined");
          context.errors.incrementAndGet();
          return null;
        }

        if (!(record instanceof Vertex)) {
          LogManager.instance()
              .log(this, Level.WARNING, "Cannot convert object into an edge because the root record is not a vertex");
          context.errors.incrementAndGet();
          return null;
        }

        final JSONObject destVertexMappingObject;
        final Object destVertexItem;

        if (mappingObject.has("@in")) {
          final Object inValue = mappingObject.get("@in");
          if (inValue instanceof String) {
            final String inVertex = inValue.toString();
            destVertexMappingObject = mappingObject.getJSONObject(inVertex);
            destVertexItem = attributeMap.get(inVertex);
          } else if (inValue instanceof JSONObject object) {
            destVertexMappingObject = object;
            attributeMap.put((String) destVertexMappingObject.get("@id"), value);
            destVertexItem = attributeMap;
          } else {
            LogManager.instance()
                .log(this, Level.WARNING,
                    "Cannot convert object into an edge because the destination vertx @in type is not supported: " + inValue);
            context.errors.incrementAndGet();
            return null;
          }
        } else {
          LogManager.instance()
              .log(this, Level.WARNING, "Cannot convert object into an edge because the destination vertx @in is not defined");
          context.errors.incrementAndGet();
          return null;
        }

        final MutableVertex destVertex;
        // modify() IS A NO-OP ON A MutableVertex AND THE ONLY WAY TO GET ONE OUT OF AN EXISTING (IMMUTABLE) RECORD,
        // WHICH IS WHAT createRecord() HANDS BACK FOR A DEDUPLICATED @id
        if (destVertexItem instanceof Vertex vertex)
          destVertex = vertex.modify();
        else if (destVertexItem instanceof Map) {
          final Document destRecord = createRecord(record.getDatabase(), context,
              new CascadingProperties(attributes, (Map<String, Object>) destVertexItem),
              destVertexMappingObject, settings);
          if (!(destRecord instanceof Vertex destVertexRecord)) {
            LogManager.instance().log(this, Level.WARNING, "Cannot convert inner map into destination vertex: %s", destVertexItem);
            context.errors.incrementAndGet();
            return null;
          }
          destVertex = destVertexRecord.modify();
        } else {
          LogManager.instance().log(this, Level.WARNING, "Cannot convert object " + destVertexItem + " into a record");
          context.errors.incrementAndGet();
          return null;
        }

        record.save();
        destVertex.save();

        database.getSchema().getOrCreateEdgeType(subTypeName);

        final String cardinality = mappingObject.getString("@cardinality", "");
        if ("no-duplicates".equalsIgnoreCase(cardinality)) {
          boolean duplicates = false;
          for (Iterator<Vertex> connectedVertices = ((Vertex) record).getVertices(Vertex.DIRECTION.OUT, subTypeName)
              .iterator(); connectedVertices.hasNext(); ) {
            final RID connectedVertex = connectedVertices.next().getIdentity();
            if (destVertex.getIdentity().equals(connectedVertex)) {
              duplicates = true;
              break;
            }
          }

          if (duplicates) {
            context.skippedEdges.incrementAndGet();
            return null;
          }
        }

        // CREATED WITH ITS PROPERTIES IN ONE SAVE (issue #15443): CREATED BARE AND THEN UPDATED, THE EDGE WAS REFUSED ON A PARTITIONED
        // EDGE TYPE (THE UPDATE CHANGES THE KEY OF A STORED RECORD) AND ON A MANDATORY PROPERTY (THE CREATE HAS NONE)
        attributeMap.keySet().removeIf(name -> name.startsWith("@"));
        final MutableEdge edge = ((Vertex) record).newEdge(subTypeName, destVertex, attributeMap);

        context.createdEdges.incrementAndGet();

        return edge;
      }
    }
    return null;
  }
}
