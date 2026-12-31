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
package com.arcadedb.query.sql.executor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.timeseries.ColumnDefinition;
import com.arcadedb.engine.timeseries.TimeSeriesColumnConstraints;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.engine.timeseries.TimeSeriesGateway;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.schema.ContinuousAggregateRefresher;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.logging.Level;

/**
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 */
public class SaveElementStep extends AbstractExecutionStep {
  private final Identifier bucket;
  private final boolean    createAlways;
  private final boolean    skipDuplicateKey;
  // the TIMESERIES types this statement appended samples to with no transaction open: their continuous aggregates are refreshed
  // once, when the statement ends (see close()), instead of once per row (issue #10632). Null until the first such append
  private Set<String>      typesToRefreshAtClose;

  public SaveElementStep(final CommandContext context, final Identifier bucket, final boolean createAlways) {
    this(context, bucket, createAlways, false);
  }

  /**
   * @param skipDuplicateKey when true (issue #4918's {@code INSERT ... ON DUPLICATE KEY SKIP}), a record that
   *                         would violate a unique index already carried by a previously committed record OR
   *                         an earlier record in this same batch is never persisted at all, and is reported as
   *                         a skipped row instead of aborting the whole statement. The conflict is detected by
   *                         probing the unique indexes directly (see {@link #findDuplicateKeyConflict}) rather
   *                         than by catching the save failure: {@code Index.put()} only throws synchronously
   *                         for a conflict against another key staged earlier in the SAME open transaction -
   *                         a conflict against already-committed data is detected at commit time, by which
   *                         point the record's bucket write already happened and cannot be undone record-by-
   *                         record without a full compensating delete.
   *                         <p>
   *                         Known limitation: the probe only sees keys staged by THIS transaction plus already
   *                         -committed data, so two concurrent transactions each inserting the same new key can
   *                         both pass the probe: one of them still hits an uncaught {@code DuplicatedKeyException}
   *                         at its own commit, aborting that whole batch rather than skipping just that row. This
   *                         mirrors ArcadeDB's commit-time conflict model for every other write, not a gap
   *                         specific to this clause.
   */
  public SaveElementStep(final CommandContext context, final Identifier bucket, final boolean createAlways,
      final boolean skipDuplicateKey) {
    super(context);
    this.bucket = bucket;
    this.createAlways = createAlways;
    this.skipDuplicateKey = skipDuplicateKey;
  }

  /**
   * Only the rows the engine actually wrote are passed on: a create or an update a {@code BeforeRecordCreateListener} /
   * {@code BeforeRecordUpdateListener} vetoed is dropped here, so the {@link CountStep} of an {@code UPDATE} counts the records it
   * changed rather than the ones it matched, and an {@code INSERT} does not return a record that was never created (issue #9974).
   */
  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final ExecutionStepInternal prevStep = checkForPrevious();
    // saves one row ahead of what it returns: only valid under a plan that drains every pull (see SkippingResultSet)
    return new SkippingResultSet(prevStep, context, nRecords) {
      // the undeclared-key policy, read once per execution instead of once per inserted row (issue #9365)
      private final boolean   rejectUndeclared = TimeSeriesGateway.rejectsUndeclaredKeys(context.getDatabase());

      // the column constraints of the TIMESERIES type written, read once per execution and type instead of once per row (issue
      // #10238). This result set lives for one pull of one execution, never across statements: an ALTER PROPERTY between two
      // statements is always seen, and a cached plan builds a new result set on every execution
      private LocalTimeSeriesType         constrainedType;
      private TimeSeriesColumnConstraints constraints;

      // Every record pulled through one INSERT statement targets the same type, so the unique-index list is
      // resolved once per distinct type name seen rather than on every single row of a CONTENT [...] batch.
      private String          cachedTypeName;
      private List<TypeIndex> cachedUniqueIndexes;
      // for each unique index, the properties of its key that have a default, null when it has none; and, for the record at hand,
      // whether the index waits for the defaults. Both null when no unique key of the type can come from a default
      private String[][]      cachedDefaultedKeys;
      private boolean[]       awaitsDefaults;

      /**
       * @return the row to pass on, {@code null} when a listener vetoed the write
       */
      @Override
      protected Result process(final Result result) {
        if (result != null && result.isElement()) {
          final Document doc = result.getElement().orElse(null);

          if (doc == null)
            throw new IllegalArgumentException("Cannot save a null document");

          // Check if this is a TimeSeries type — route to TimeSeriesEngine
          final var docType = context.getDatabase().getSchema().getType(doc.getTypeName());
          if (docType instanceof LocalTimeSeriesType tsType) {
            // requireEngine() fails loudly - naming the type and, when known, why - instead of silently falling
            // through to the generic document save below, which a TimeSeries type with no record bucket of its
            // own cannot serve correctly either (issue #6356).
            // Gated accessor: appending a sample is a record creation on a type that owns no bucket, so the
            // per-type check is the only thing that can enforce a "createRecord" denial on it.
            if (tsType != constrainedType) {
              constrainedType = tsType;
              constraints = TimeSeriesColumnConstraints.of(context.getDatabase(), tsType);
            }
            saveToTimeSeries(tsType, tsType.requireEngine(SecurityDatabaseUser.ACCESS.CREATE_RECORD), doc, context, rejectUndeclared,
                constraints);
            scheduleContinuousAggregateRefresh(context, tsType);
            return result;
          }

          final MutableDocument modifiableDoc = doc.modify();

          // On UPDATE (createAlways=false) skip the save - and the resulting MVCC version bump - when an
          // existing record was not actually modified (e.g. UPDATE ... SET x = <same value>). Otherwise a
          // clean record gets enrolled in the transaction and concurrent updaters collide with
          // ConcurrentModificationException. INSERT/CREATE paths (createAlways=true) always persist.
          if (!createAlways && modifiableDoc.getIdentity() != null && !modifiableDoc.isDirty())
            return result;

          if (skipDuplicateKey) {
            // THE PROBE ANSWERS ONLY A WRITE THE USER MAY MAKE: its skipped row names the key and the record that holds it, which a guess
            // at a property the user may not read must not be told. The save below asks again, once
            if (modifiableDoc.getIdentity() == null)
              SecurityHelper.requireCreatable(context.getDatabase(), modifiableDoc, bucket == null ? null : bucket.getStringValue());
            if (!docType.getName().equals(cachedTypeName)) {
              cachedTypeName = docType.getName();
              cachedUniqueIndexes = docType.getAllIndexes(true).stream().filter(TypeIndex::isUniqueIfPresent).toList();
              cachedDefaultedKeys = defaultedKeysOf(docType, cachedUniqueIndexes);
              awaitsDefaults = cachedDefaultedKeys == null ? null : new boolean[cachedDefaultedKeys.length];
            }
            // A key the save is going to complete from a default is asked about with the default in it (issue #16061). The indexes
            // whose key the record holds already are asked first: a record that is a duplicate on one of them is skipped with no
            // default evaluated, so a default with a side effect (a sequence) is not spent on a record that is not saved
            final boolean keyFromDefault = modifiableDoc.getIdentity() == null && markIndexesAwaitingDefaults(modifiableDoc,
                cachedDefaultedKeys, awaitsDefaults);
            DuplicateKeyConflict conflict = findDuplicateKeyConflict(modifiableDoc, cachedUniqueIndexes,
                keyFromDefault ? awaitsDefaults : null, false);
            if (conflict == null && keyFromDefault) {
              // The grant to create is asked first, as the save asks it before it evaluates anything (issue #9305). The save then
              // finds the values there and does not evaluate their defaults again, but for a default that evaluated to null
              SecurityHelper.checkAccessOnType((DatabaseInternal) context.getDatabase(), docType, SecurityDatabaseUser.ACCESS.CREATE_RECORD);
              docType.applyDefaultValues(modifiableDoc);
              conflict = findDuplicateKeyConflict(modifiableDoc, cachedUniqueIndexes, awaitsDefaults, true);
            }
            if (conflict != null)
              return skippedResult(modifiableDoc, conflict);
          }

          final boolean saved = bucket == null ? modifiableDoc.saveReportingVeto() : modifiableDoc.saveReportingVeto(bucket.getStringValue());
          if (!saved)
            return null;
        }
        return result;
      }
    };
  }

  /**
   * For each unique index, the properties of its key that have a default: the ones the save can complete the key with. Resolved once
   * per type and statement, with the unique indexes, instead of once per record.
   *
   * @return {@code null} when no unique key of the type has a property with a default, which is the common case
   */
  private static String[][] defaultedKeysOf(final DocumentType type, final List<TypeIndex> uniqueIndexes) {
    final Set<String> withDefault = type.getPolymorphicPropertiesWithDefaultDefined();
    if (withDefault.isEmpty())
      return null;

    String[][] result = null;
    for (int i = 0; i < uniqueIndexes.size(); i++) {
      final List<String> keyProperties = uniqueIndexes.get(i).getPropertyNames();
      int defaulted = 0;
      for (int k = 0; k < keyProperties.size(); k++)
        if (withDefault.contains(keyProperties.get(k)))
          defaulted++;
      if (defaulted == 0)
        continue;

      final String[] names = new String[defaulted];
      for (int k = 0, n = 0; k < keyProperties.size(); k++)
        if (withDefault.contains(keyProperties.get(k)))
          names[n++] = keyProperties.get(k);
      if (result == null)
        result = new String[uniqueIndexes.size()][];
      result[i] = names;
    }
    return result;
  }

  /**
   * Marks the unique indexes whose key the save is going to complete from a default: a property of the key that has a default and
   * that the record does not carry. A property set to NULL on purpose is carried, and keeps its NULL (issue #10194).
   *
   * @return whether any index is marked
   */
  private static boolean markIndexesAwaitingDefaults(final MutableDocument doc, final String[][] defaultedKeys,
      final boolean[] awaitsDefaults) {
    if (defaultedKeys == null)
      return false;

    boolean any = false;
    for (int i = 0; i < defaultedKeys.length; i++) {
      boolean missing = false;
      final String[] names = defaultedKeys[i];
      if (names != null)
        for (int k = 0; k < names.length && !missing; k++)
          missing = !doc.has(names[k]);
      awaitsDefaults[i] = missing;
      any |= missing;
    }
    return any;
  }

  /**
   * Probes the document type's unique indexes (issue #4918, already filtered to the unique ones and cached by
   * the caller - see {@link #syncPull}) for a key already claimed by another record - either a previously
   * committed one or an earlier record in this same batch, since {@link TypeIndex#get} reads through to this
   * transaction's own staged-but-uncommitted index entries.
   * <p>
   * A key is exempted from the check exactly when {@link LSMTreeIndexAbstract#isKeyNull} says so (every
   * component null, not just one) - unconditionally, regardless of the index's {@code NULL_STRATEGY}, matching
   * both call sites of the engine's own commit-time duplicate check ({@code TransactionIndexContext}'s
   * {@code checkUniqueIndexKeys()} and {@code addIndexKeyLock()}). "Multiple NULLs allowed in a unique index" is
   * deliberate SQL-standard behavior that holds under {@code NULL_STRATEGY.INDEX} too - that setting affects
   * whether a null key gets a physical index entry, not whether an all-null key is exempt from uniqueness. A
   * composite key with only SOME null components is not exempt: it is still a real key that must be probed.
   *
   * @param awaitsDefaults the indexes whose key the save completes from a default (see {@link #markIndexesAwaitingDefaults}),
   *                       {@code null} when there is none and every index is probed
   * @param afterDefaults  with {@code awaitsDefaults}: {@code false} probes the indexes whose key the record holds already,
   *                       {@code true} the other ones, once the defaults are set
   *
   * @return the conflicting index/RID, or {@code null} if no unique index on this type is violated
   */
  private static DuplicateKeyConflict findDuplicateKeyConflict(final MutableDocument doc, final List<TypeIndex> uniqueIndexes,
      final boolean[] awaitsDefaults, final boolean afterDefaults) {
    for (int i = 0; i < uniqueIndexes.size(); i++) {
      if (awaitsDefaults != null && awaitsDefaults[i] != afterDefaults)
        continue;

      final TypeIndex index = uniqueIndexes.get(i);
      // Created after this transaction wrote to the type (issue #14689): it cannot tell a key the transaction holds already, and a skipped
      // probe would turn the duplicate to skip into the failure of the commit
      index.requireVisibleToTransaction();

      // A concurrent CREATE/DROP INDEX (issue #8859): an index still being populated holds only part of the keys, and one
      // dropped since the list was built is gone. Neither can tell a duplicate, the commit-time check still enforces uniqueness
      if (!index.isReadyForQueries())
        continue;

      try {
        final List<String> keyProperties = index.getPropertyNames();
        final Object[] keyValues = new Object[keyProperties.size()];
        for (int k = 0; k < keyProperties.size(); k++)
          keyValues[k] = doc.get(keyProperties.get(k));

        if (LSMTreeIndexAbstract.isKeyNull(keyValues))
          continue;

        try (final IndexCursor existing = index.get(keyValues, 1)) {
          if (existing.hasNext())
            return new DuplicateKeyConflict(index.getName(), keyValues, existing.next().getIdentity());
        }
      } catch (final IndexException e) {
        // Going away: TypeIndex#drop drops the sub-indexes before it flags the wrapper invalid, so for a moment the index is
        // valid and has lost some of them. The probe is a shortcut, the commit-time check still enforces uniqueness
        logSkippedIndex(index, e);
      } catch (final IllegalArgumentException e) {
        // the page manager's answer for the file of an index dropped under the probe
        if (!TypeIndex.isFileNotFound(e))
          throw e;
        logSkippedIndex(index, e);
      }
    }
    return null;
  }

  private static void logSkippedIndex(final TypeIndex index, final Exception e) {
    LogManager.instance().log(SaveElementStep.class, Level.FINE, "Index '%s' skipped by the duplicate key probe: %s", null,
        index.getName(), e.getMessage());
  }

  private record DuplicateKeyConflict(String indexName, Object[] keys, RID existingRID) {
  }

  /**
   * Builds the row reported for a record skipped by {@code ON DUPLICATE KEY SKIP} (issue #4918): the attempted
   * properties are kept so a {@code RETURN} projection can still report on them, plus {@code @skipped} and the
   * conflict details so the caller can tell a skipped row from an inserted one and knows why it was skipped.
   */
  private static Result skippedResult(final MutableDocument attemptedDoc, final DuplicateKeyConflict conflict) {
    final ResultInternal result = new ResultInternal(attemptedDoc.toMap(false));
    result.setProperty("@skipped", true);
    result.setProperty("@type", attemptedDoc.getTypeName());
    result.setProperty("@duplicateIndex", conflict.indexName());
    result.setProperty("@duplicateKeys", Arrays.asList(conflict.keys()));
    result.setProperty("@existingRID", conflict.existingRID());
    return result;
  }

  /**
   * Writes one row of an {@code INSERT INTO <timeseries type>} to the type's engine.
   * <p>
   * <b>This write is not atomic with the statement's transaction (#7410).</b>
   * {@link TimeSeriesEngine#appendSamples(long[], Object[][])} commits its own shard transaction, so the
   * sample is durable and globally visible as soon as this method returns, and a {@code ROLLBACK} of the
   * transaction containing the INSERT takes the statement's DOCUMENT/VERTEX rows back while leaving the
   * time-series samples in place. This differs from every other target type an INSERT can have, which is why
   * it is spelled out here rather than left to the engine javadoc; the mechanism is documented on
   * {@code TimeSeriesShard.appendSamples}, and {@code TimeSeriesEngineTest} pins this entry
   * point.
   * <p>
   * A TAG/FIELD value reaches this method as the statement produced it (the document layer leaves it alone, see
   * {@link LocalTimeSeriesType#skipsDocumentConversion}), so every refusal of a value is raised here, as a
   * {@link InvalidArgumentException} naming the column; the constraints declared on the columns are then held to the value the
   * column stores ({@link TimeSeriesColumnConstraints}, issue #10238), and a violation raises the {@link ValidationException} a
   * document property raises.
   *
   * @param constraints the type's column constraints, {@code null} when it declares none
   */
  private void saveToTimeSeries(final LocalTimeSeriesType tsType, final TimeSeriesEngine engine, final Document doc,
      final CommandContext context, final boolean rejectUndeclared, final TimeSeriesColumnConstraints constraints) {
    final List<ColumnDefinition> columns = tsType.getTsColumns();
    final ZoneId zoneId = context.getDatabase().getSchema().getZoneId();

    // The row is built from the DECLARED columns, so a property the type does not declare (typically a misspelled tag)
    // would be dropped and the sample filed under a different series than the one sent, with the statement answering
    // success (issue #9365). Same policy as the line protocol and gRPC writes, issue #8646.
    if (rejectUndeclared)
      for (final String property : doc.getPropertyNames())
        if (!tsType.isDeclaredColumn(property))
          throw new InvalidArgumentException("Cannot insert into the TIMESERIES type '" + tsType.getName() + "': property '"
              + property + "' is not a declared column. Declare it on the type, fix the name, or set "
              + GlobalConfiguration.TIMESERIES_UNDECLARED_KEYS.getKey() + "=ignore to discard such properties");

    final long[] timestamps = new long[1];
    int nonTsCount = 0;
    for (final ColumnDefinition col : columns)
      if (col.getRole() != ColumnDefinition.ColumnRole.TIMESTAMP)
        nonTsCount++;
    final Object[][] columnValues = new Object[nonTsCount][1];

    final Database database = context.getDatabase();
    final long deadline = constraints != null ? constraints.sampleDeadline() : 0L;
    int colIdx = 0;
    for (int i = 0; i < columns.size(); i++) {
      final ColumnDefinition col = columns.get(i);
      final Object value = doc.get(col.getName());

      if (col.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP) {
        timestamps[0] = toEpochMs(value, zoneId);
        if (constraints != null)
          refuseViolation(tsType, col, value, constraints.checkTimestamp(timestamps[0], deadline));
      } else {
        // The one conversion contract every ingestion surface shares (issue #10064): the line protocol, gRPC and Prometheus remote
        // write read a value through it too. Here the refusal is the statement's, where a batch drops the row and reports it.
        final Object stored;
        try {
          stored = col.storableValue(database, col.isTemporal() ? sqlTemporal(database, tsType, col, value) : value);
        } catch (final IllegalArgumentException e) {
          throw new InvalidArgumentException(e.getMessage(), e);
        }
        if (constraints != null)
          refuseViolation(tsType, col, value, constraints.check(colIdx, stored, deadline));
        columnValues[colIdx][0] = stored;
        colIdx++;
      }
    }

    try {
      // without the engine's own refresh: the statement refreshes the aggregates over the type once, not once per row (#10632)
      engine.appendSamplesWithoutRefresh(timestamps, columnValues);
    } catch (final IOException e) {
      throw new CommandExecutionException("Error appending to TimeSeries engine", e);
    }
  }

  /**
   * A DATE/DATETIME value as SQL reads it, before {@link ColumnDefinition#storableValue} counts it in the column's unit: the
   * conversion a document property of the same type applies, so a number is epoch MILLIS whatever the precision (epoch DAYS for a
   * DATE) and text is read with the database's date formats (issues #9643, #9724). The line protocol, gRPC and Prometheus read a
   * number, and text of digits, as a count in the column's own unit instead: that is their contract and stays theirs (issue
   * #10233). Converted here rather than by the document layer, so that a value the column refuses is refused like every other value
   * of this step, by an {@link InvalidArgumentException} naming the column.
   */
  private static Object sqlTemporal(final Database database, final LocalTimeSeriesType tsType, final ColumnDefinition col,
      final Object value) {
    if (value == null)
      return null;
    final Object converted;
    try {
      converted = Type.convert(database, value, col.getDataType().getJavaImplementation(database),
          tsType.getPolymorphicPropertyIfExists(col.getName()));
    } catch (final RuntimeException e) {
      throw refusedBySql(col, value, e);
    }
    if (converted == null)
      throw refusedBySql(col, value, null);
    return converted;
  }

  /**
   * {@link ColumnDefinition#unstorable}, in the words the wire protocols refuse a value in, plus the rule SQL reads a temporal
   * value by. The wire reads a number, and text of digits, as a count in the column's own unit, so a value they store can be one SQL
   * refuses (text of digits) or stores as another instant (a number in a column that is not in milliseconds), and an operator who
   * wrote the same literal from both places should not have to read the refusal as a defect of this one (issue #10398).
   */
  private static IllegalArgumentException refusedBySql(final ColumnDefinition col, final Object value, final Throwable cause) {
    return new IllegalArgumentException(col.unstorable(value, cause).getMessage()
        + ". In SQL a number is epoch milliseconds (epoch days for a DATE) and text is a date in the database's format; the line"
        + " protocol and gRPC read a number, and text of digits, as a count in the column's own unit", cause);
  }

  /**
   * Raises the refusal of a column constraint, if there is one, as the {@link ValidationException} a document property raises,
   * showing the value as the statement wrote it.
   */
  private static void refuseViolation(final LocalTimeSeriesType tsType, final ColumnDefinition col, final Object value,
      final String violation) {
    if (violation == null)
      return;
    // at most 100 characters of the value, as the check of stored values shows it: a long text would make the message as long
    String text = value == null ? null : String.valueOf(value);
    if (text != null && text.length() > 100)
      text = text.substring(0, 100) + "...";
    throw new ValidationException("The property '" + tsType.getName() + "." + col.getName() + "' refuses " + (text == null ?
        "the sample" :
        "the value " + text) + ": " + violation);
  }

  /**
   * Inside a transaction the continuous aggregates over the type are refreshed once it ends, committed or rolled back (the samples
   * stay either way, issue #10687), as an after-completion callback registered once per aggregate. With no transaction open there is
   * no end to wait for, and a callback registered on the inactive transaction context would never run at the end of the statement:
   * it would stay there and run at the next, unrelated, commit of the thread (issue #10632). The type is remembered instead, and its
   * aggregates refreshed by {@link #close()}, once per statement however many rows it appended.
   */
  private void scheduleContinuousAggregateRefresh(final CommandContext context, final LocalTimeSeriesType tsType) {
    final DatabaseInternal database = context.getDatabase();
    if (database.isTransactionActive())
      // registers each refresh once per transaction (keyed), and returns at once when there is no aggregate
      ContinuousAggregateRefresher.refreshAggregatesOver(database, tsType.getName());
    else if (database.getSchema().getContinuousAggregates().length > 0) {
      if (typesToRefreshAtClose == null)
        typesToRefreshAtClose = new HashSet<>(2);
      typesToRefreshAtClose.add(tsType.getName());
    }
  }

  /**
   * Refreshes the continuous aggregates over the TIMESERIES types this statement appended to with no transaction open (issue #10632).
   * Also on the exception path: with no transaction the samples appended before the failure are stored, and their aggregates owe
   * them a refresh. A failing refresh is logged by {@link ContinuousAggregateRefresher#refreshAggregatesOver}, never raised.
   */
  @Override
  public void close() {
    try {
      super.close();
    } finally {
      final Set<String> types = typesToRefreshAtClose;
      if (types != null) {
        typesToRefreshAtClose = null;
        final DatabaseInternal database = context.getDatabase();
        for (final String typeName : types)
          ContinuousAggregateRefresher.refreshAggregatesOver(database, typeName);
      }
    }
  }

  private static long toEpochMs(final Object value, final ZoneId zoneId) {
    if (value instanceof Long l)
      return l;
    if (value instanceof Date d)
      return d.getTime();
    if (value instanceof Instant i)
      return i.toEpochMilli();
    if (value instanceof Number n)
      return n.longValue();
    if (value instanceof LocalDateTime ldt)
      return ldt.atZone(zoneId).toInstant().toEpochMilli();
    if (value instanceof LocalDate ld)
      return ld.atStartOfDay(zoneId).toInstant().toEpochMilli();
    if (value instanceof String s) {
      try {
        return Instant.parse(s).toEpochMilli();
      } catch (final Exception e) {
        try {
          return LocalDate.parse(s).atStartOfDay(zoneId).toInstant().toEpochMilli();
        } catch (final Exception e2) {
          throw new InvalidArgumentException("Cannot parse timestamp: '" + s + "'", e);
        }
      }
    }
    throw new InvalidArgumentException("Cannot convert to timestamp: " + (value != null ? value.getClass().getName() : "null"));
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final StringBuilder result = new StringBuilder();
    result.append(spaces);
    result.append("+ SAVE RECORD");
    if (bucket != null) {
      result.append("\n");
      result.append(spaces);
      result.append("  on bucket ").append(bucket);
    }
    return result.toString();
  }

  @Override
  public ExecutionStep copy(final CommandContext context) {
    return new SaveElementStep(context, bucket == null ? null : bucket.copy(), createAlways, skipDuplicateKey);
  }
}
