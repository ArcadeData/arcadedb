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
package com.arcadedb.engine.timeseries;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.timeseries.LineProtocolParser.MalformedLines;
import com.arcadedb.engine.timeseries.LineProtocolParser.Precision;
import com.arcadedb.engine.timeseries.LineProtocolParser.Sample;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.security.SecurityDatabaseUser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.StringJoiner;
import java.util.TreeSet;

/**
 * Protocol-neutral entry point to the time-series store, shared by every wire protocol that reaches samples
 * on behalf of a user: the HTTP {@code /ts/*} handlers and the gRPC {@code TimeSeries*} RPCs (issue #7305).
 * <p>
 * The point of the class is structural, not cosmetic. A TimeSeries type owns no record bucket, so the
 * per-file permission check {@code LocalBucket} applies to a normal record never runs for it, and the
 * type-name ACL applied here through {@link LocalTimeSeriesType#getEngine(SecurityDatabaseUser.ACCESS)} /
 * {@link LocalTimeSeriesType#requireEngine(SecurityDatabaseUser.ACCESS)} is the only thing standing between
 * a denied user and the samples. Two protocols each reimplementing the resolve/authorize/group/append
 * sequence agree only until one of them is fixed; one implementation cannot drift.
 * <p>
 * Nothing here is HTTP- or gRPC-shaped: no status codes, no response-size caps, no JSON. Those belong to the
 * protocol that is answering, which is why the failure of a read is reported as a {@link ReadFailure} the
 * caller renders rather than as a message this class invents.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class TimeSeriesGateway {

  /**
   * At most this many entries are kept in {@link WriteReport#undeclaredKeys()}. The keys come from the client, so
   * a producer sending a fresh key per sample would otherwise grow the report - and the response rendering it -
   * without bound. The entries locate the problem; {@code dropped} still counts every sample.
   */
  public static final int MAX_REPORTED_UNDECLARED_KEYS = 100;

  /**
   * Cap on the entries {@link WriteReport#unreadableValues()} names, for the same reason as
   * {@link #MAX_REPORTED_UNDECLARED_KEYS}: a client sending one unreadable value in every line must not grow the report without
   * bound. {@code dropped} still counts every sample.
   */
  public static final int MAX_REPORTED_UNREADABLE_VALUES = 100;

  /**
   * Cap on the entries each of {@link WriteReport#unknownTypes()}, {@link WriteReport#nonTimeSeriesTypes()} and
   * {@link WriteReport#unavailableTypes()} names, for the same reason as {@link #MAX_REPORTED_UNDECLARED_KEYS}: the measurement names
   * come from the client, so a producer sending a fresh name in every sample must not grow the report, nor the response or the
   * summary of a long stream that renders it, without bound. {@code dropped} still counts every sample.
   */
  public static final int MAX_REPORTED_TYPES = 100;

  /**
   * Longest name an entry of the report keeps whole. A longer one is cut and ends with {@code ...}: the entries locate the problem,
   * and a name this long is not one a type or a column carries, so the cap on the number of entries alone would still let each of
   * them be as large as the request that carried it.
   */
  public static final int MAX_REPORTED_NAME_LENGTH = 256;

  /**
   * How many parsed samples {@link #writeLineProtocol} lets wait before it appends them. A parsed sample takes tens of times the
   * size of its line in heap, so this is what bounds the heap a body of any length costs: a few tens of megabytes. It is also large
   * enough for a body of the size clients send to be appended in one batch per measurement, as it was before the bound.
   */
  static final int MAX_BUFFERED_SAMPLES = 50_000;

  /** How many measurements a write remembers it has set aside, see {@code SampleAppender}. */
  private static final int MAX_REMEMBERED_SET_ASIDE = 1_024;

  private TimeSeriesGateway() {
  }

  /**
   * Why {@link #resolveForRead(DatabaseInternal, String)} could not hand back an engine. Deliberately distinct
   * cases: {@link #NOT_TIME_SERIES} and {@link #ENGINE_UNAVAILABLE} used to share one message, which sent an
   * operator chasing the wrong cause (issue #6356 follow-up).
   */
  public enum ReadFailure {
    /** No type with that name exists in the schema. */
    NOT_FOUND,
    /** The type exists but is not a TIMESERIES type. */
    NOT_TIME_SERIES,
    /** The type IS a TIMESERIES type; its storage engine failed to load. */
    ENGINE_UNAVAILABLE
  }

  /**
   * The outcome of resolving a type name for reading. Exactly one of {@link #engine()} and {@link #failure()}
   * is non-null.
   *
   * @param type              the resolved type, or {@code null} when the name did not resolve to one
   * @param engine            the storage engine, or {@code null} on failure
   * @param failure           why the resolution failed, or {@code null} on success
   * @param unavailableReason why the engine failed to load, set only for {@link ReadFailure#ENGINE_UNAVAILABLE}
   */
  public record TypeResolution(LocalTimeSeriesType type, TimeSeriesEngine engine, ReadFailure failure,
                               String unavailableReason) {

    public boolean isSuccess() {
      return failure == null;
    }

    /** The columns of the resolved type. Only valid on a successful resolution. */
    public List<ColumnDefinition> columns() {
      return type.getTsColumns();
    }
  }

  /**
   * What a {@link #write(DatabaseInternal, List)} call did. {@code dropped} counts individual samples, and every
   * parsed sample is either inserted or skipped for exactly one reason, so {@code written + dropped == samples.size()}.
   * <p>
   * The three type sets are kept apart on purpose: an unknown type means "create the type first", a non-TimeSeries
   * type means "only TIMESERIES types take samples", and an unavailable one means the type is right but its
   * storage failed to load (issue #6356 follow-up). They preserve first-occurrence order, each is capped at
   * {@link #MAX_REPORTED_TYPES} and a name is kept whole only up to {@link #MAX_REPORTED_NAME_LENGTH}; {@code dropped} still counts
   * every sample.
   * <p>
   * {@code undeclaredKeys} names the keys that made a sample of an otherwise valid type be dropped under
   * {@link GlobalConfiguration#TIMESERIES_UNDECLARED_KEYS} {@code = reject} (issue #8646), each rendered as
   * {@code <measurement>.<key> (tag|field)}, in first-occurrence order and capped at
   * {@link #MAX_REPORTED_UNDECLARED_KEYS}.
   * <p>
   * {@code unreadableValues} names the values a column could not store, each rendered as
   * {@code <measurement>.<column> (tag|field): <reason>} where the reason names the column and its type (issue #9809), in
   * first-occurrence order and capped at {@link #MAX_REPORTED_UNREADABLE_VALUES}. The sample carrying one is dropped alone, like a
   * sample with an undeclared key: the rest of the request is written. An entry is a distinct reason, not a sample: many samples
   * refused for the same reason are one entry, and {@code dropped} is what counts them.
   */
  public record WriteReport(int written, int dropped, Set<String> unknownTypes, Set<String> nonTimeSeriesTypes,
                            Set<String> unavailableTypes, Set<String> undeclaredKeys, Set<String> unreadableValues) {

    /** The report of a write with no unreadable values, the shape this record had before issue #9809. */
    public WriteReport(final int written, final int dropped, final Set<String> unknownTypes, final Set<String> nonTimeSeriesTypes,
        final Set<String> unavailableTypes, final Set<String> undeclaredKeys) {
      this(written, dropped, unknownTypes, nonTimeSeriesTypes, unavailableTypes, undeclaredKeys, Set.of());
    }

    /** Whether every sample handed in was appended. */
    public boolean isComplete() {
      return dropped == 0;
    }
  }

  /**
   * The samples of one measurement in a single request, paired with the type they resolved to so the schema
   * lookup and the {@code instanceof} narrowing happen once per measurement, not per sample.
   */
  private record MeasurementBatch(LocalTimeSeriesType type, List<Sample> samples, Set<String> tagNames,
                                  Set<String> fieldNames) {

    private static MeasurementBatch of(final LocalTimeSeriesType type) {
      final Set<String> tagNames = new HashSet<>();
      final Set<String> fieldNames = new HashSet<>();
      for (final ColumnDefinition col : type.getTsColumns())
        if (col.getRole() == ColumnDefinition.ColumnRole.TAG)
          tagNames.add(col.getName());
        else if (col.getRole() == ColumnDefinition.ColumnRole.FIELD)
          fieldNames.add(col.getName());
      return new MeasurementBatch(type, new ArrayList<>(), tagNames, fieldNames);
    }

    /**
     * Whether every tag and field key of {@code sample} names a column of this type IN THAT ROLE. A key declared
     * as a field but sent as a tag (or the reverse) is undeclared too: the column loop in {@code write} reads a
     * TAG column only from the sample's tags and a FIELD column only from its fields, so the value would be
     * discarded exactly like a misspelled key. Offending keys are added to {@code undeclared} up to the cap.
     */
    private boolean acceptsKeysOf(final Sample sample, final Set<String> undeclared) {
      boolean accepted = true;
      for (final String key : sample.getTags().keySet())
        if (!tagNames.contains(key)) {
          accepted = false;
          if (undeclared.size() < MAX_REPORTED_UNDECLARED_KEYS)
            undeclared.add(sample.getMeasurement() + "." + reportedName(key) + " (tag)");
        }
      for (final String key : sample.getFields().keySet())
        if (!fieldNames.contains(key)) {
          accepted = false;
          if (undeclared.size() < MAX_REPORTED_UNDECLARED_KEYS)
            undeclared.add(sample.getMeasurement() + "." + reportedName(key) + " (field)");
        }
      return accepted;
    }
  }

  /**
   * Adds the type name {@code measurement} to {@code reported} unless the report already names {@link #MAX_REPORTED_TYPES} of
   * them, cut to {@link #MAX_REPORTED_NAME_LENGTH}. The sample is dropped and counted either way.
   */
  private static void addReportedType(final Set<String> reported, final String measurement) {
    if (reported.size() < MAX_REPORTED_TYPES)
      reported.add(reportedName(measurement));
  }

  /** {@code name} as an entry of the report keeps it: whole up to {@link #MAX_REPORTED_NAME_LENGTH}, cut and ended with {@code ...} past it. */
  private static String reportedName(final String name) {
    return name.length() > MAX_REPORTED_NAME_LENGTH ? name.substring(0, MAX_REPORTED_NAME_LENGTH) + "..." : name;
  }

  /**
   * Whether a time-series write carrying a tag, field or property its type does not declare is refused
   * ({@link GlobalConfiguration#TIMESERIES_UNDECLARED_KEYS} is {@code reject}, the default) rather than stored with the
   * key discarded. The one place the policy is parsed, so line protocol, gRPC, SQL INSERT and Prometheus cannot diverge
   * (issues #8646, #9365).
   */
  public static boolean rejectsUndeclaredKeys(final Database database) {
    return !"ignore".equalsIgnoreCase(database.getConfiguration().getValueAsString(GlobalConfiguration.TIMESERIES_UNDECLARED_KEYS));
  }

  /**
   * Appends {@code samples} to the time-series types their measurement names select.
   * <p>
   * Samples are grouped by measurement and each group is appended as ONE batch. Appending sample-by-sample
   * would open a shard transaction per sample; on a Raft HA leader every one of those is a replicated quorum
   * round trip, serialized behind the per-shard append lock, so ingest rate collapses to one sample per round
   * trip. Grouping first keeps the cost proportional to the number of measurements, not samples.
   * <p>
   * The per-type {@code CREATE_RECORD} ACL is applied during grouping - that is, entirely before the first
   * append - because {@code TimeSeriesShard.appendSamples} commits its own shard transaction: a denial
   * discovered mid-write would leave the measurements before it already durable. It is also applied before the
   * engine-availability check so a denied caller cannot learn from the report that the type exists.
   * <p>
   * A sample carrying a tag or field key its type does not declare in that role is dropped and named in
   * {@link WriteReport#undeclaredKeys()} unless {@link GlobalConfiguration#TIMESERIES_UNDECLARED_KEYS} is
   * {@code ignore} for the database (issue #8646). Storing it would file the point under another series than the
   * one the client sent: a misspelled tag key leaves the declared tag column null, and the write used to be
   * answered as complete. The check runs during grouping, so a sample is never half-appended.
   * <p>
   * <b>This call is not atomic.</b> The transaction opened here does not make it so: every {@code appendBatch}
   * below has already committed its own shard writes by the time it returns, so a failure on a later
   * measurement cannot undo the earlier ones. That is the partial-write shape the caller must report.
   *
   * @param database the database owning the types
   * @param samples  the samples to append, in any measurement order
   *
   * @return what was written and what was dropped
   *
   * @throws SecurityException if the current user is not entitled to write one of the measurements
   */
  public static WriteReport write(final DatabaseInternal database, final List<Sample> samples) throws Exception {
    // Nothing is appended before every sample was grouped, so the per-type ACL of the last measurement is applied before the first
    // append, as the note above says. The samples are already in memory here: appending them in pieces would save nothing
    final SampleAppender appender = new SampleAppender(database, Integer.MAX_VALUE);
    for (final Sample sample : samples)
      appender.add(sample);
    appender.flush();
    return appender.report();
  }

  /**
   * What {@link #writeLineProtocol} did: the {@link WriteReport} of the samples it parsed, and the lines it could not parse.
   *
   * @param report    what was written and what was dropped of the lines that parsed
   * @param malformed the lines that did not parse, which are not part of {@code report}
   */
  public record LineProtocolWriteResult(WriteReport report, MalformedLines malformed) {
  }

  /**
   * Parses the line protocol {@code text} and appends its samples as {@link #write(DatabaseInternal, List)} does, without ever
   * holding all of them: a body of a hundred megabytes is a few hundred thousand samples at most at a time, where the samples of
   * all its lines took tens of times the size of the text in heap.
   * <p>
   * Two reads of the text, then:
   * <ol>
   * <li>the measurement names only, which are the types the text asks to write: the per-type {@code CREATE_RECORD} ACL is applied
   * to every one of them before a line is parsed and before anything is appended, so a denied caller is answered at once and a
   * denial still leaves nothing written. A name that is not a TIMESERIES type has no ACL to apply, as in
   * {@link #write(DatabaseInternal, List)};</li>
   * <li>the lines, parsed one at a time: the samples are grouped by measurement and appended each time {@link #MAX_BUFFERED_SAMPLES}
   * of them are waiting, and once more at the end. A sample of a name that is not a usable TIMESERIES type is counted as dropped
   * and not kept.</li>
   * </ol>
   * As {@link #write(DatabaseInternal, List)} says, the call is not atomic: it is no more atomic for being appended in pieces than
   * it was for being appended per measurement, and a failure in a later piece leaves the earlier ones stored.
   *
   * @throws SecurityException if the current user is not entitled to write one of the measurements
   */
  public static LineProtocolWriteResult writeLineProtocol(final DatabaseInternal database, final String text, final Precision precision)
      throws Exception {
    return writeLineProtocol(database, text, precision, MAX_BUFFERED_SAMPLES);
  }

  static LineProtocolWriteResult writeLineProtocol(final DatabaseInternal database, final String text, final Precision precision,
      final int maxBufferedSamples) throws Exception {
    final SampleAppender appender = new SampleAppender(database, maxBufferedSamples);
    LineProtocolParser.forEachMeasurement(text, measurement -> appender.requireWriteAccess(measurement));
    final MalformedLines malformed = LineProtocolParser.forEachSample(text, precision, appender::add);
    appender.flush();
    return new LineProtocolWriteResult(appender.report(), malformed);
  }

  /**
   * The samples of one write, grouped by measurement and appended in pieces. The drop sets are LinkedHashSets, which keep the
   * first-occurrence order of the names they report, so the report is the one a straight pass over the samples gives.
   */
  private static final class SampleAppender {
    private final DatabaseInternal              database;
    private final int                           maxBuffered;
    private final boolean                       rejectUndeclared;
    private final Set<String>                   unknownTypes       = new LinkedHashSet<>();
    private final Set<String>                   nonTimeSeriesTypes = new LinkedHashSet<>();
    private final Set<String>                   unavailableTypes   = new LinkedHashSet<>();
    private final Set<String>                   undeclaredKeys     = new LinkedHashSet<>();
    private final Set<String>                   unreadableValues   = new LinkedHashSet<>();
    private final Map<String, MeasurementBatch> byMeasurement      = new LinkedHashMap<>();
    // The measurements this write set aside, so a sample of one of them skips the schema lookups. The report keeps a bounded number
    // of names, so it cannot answer "was this one met already", and neither can this set once it is full: a name past the bound is
    // looked up again, which is a map lookup, where remembering every name would hold one String per distinct name of the body
    private final Set<String>                   setAside           = new HashSet<>();
    // The names of the TIMESERIES types the permission was applied to by requireWriteAccess: as many as the schema holds
    private final Set<String>                   writable           = new HashSet<>();
    private       int                           received;
    private       int                           buffered;
    private       int                           inserted;

    private SampleAppender(final DatabaseInternal database, final int maxBuffered) {
      this.database = database;
      this.maxBuffered = maxBuffered;
      this.rejectUndeclared = rejectsUndeclaredKeys(database);
    }

    /** Applies the per-type ACL to {@code measurement} when it names a TIMESERIES type, and does nothing for any other name. */
    private void requireWriteAccess(final String measurement) {
      if (writable.contains(measurement))
        return;

      if (database.getSchema().getTypeOrNull(measurement) instanceof LocalTimeSeriesType tsType) {
        tsType.checkAccess(SecurityDatabaseUser.ACCESS.CREATE_RECORD);
        writable.add(measurement);
      }
    }

    private void add(final Sample sample) throws Exception {
      received++;
      final String measurement = sample.getMeasurement();

      if (setAside.contains(measurement))
        return;

      MeasurementBatch batch = byMeasurement.get(measurement);
      if (batch == null) {
        batch = resolve(measurement);
        if (batch == null)
          return;
      }

      if (rejectUndeclared && !batch.acceptsKeysOf(sample, undeclaredKeys))
        return;

      batch.samples().add(sample);
      if (++buffered >= maxBuffered)
        flush();
    }

    /** The batch of the TIMESERIES type {@code measurement} names, or {@code null} when it is set aside and reported. */
    private MeasurementBatch resolve(final String measurement) {
      if (!database.getSchema().existsType(measurement)) {
        setAside(measurement);
        addReportedType(unknownTypes, measurement);
        return null;
      }

      final DocumentType docType = database.getSchema().getType(measurement);
      if (!(docType instanceof LocalTimeSeriesType tsType)) {
        setAside(measurement);
        addReportedType(nonTimeSeriesTypes, measurement);
        return null;
      }
      tsType.checkAccess(SecurityDatabaseUser.ACCESS.CREATE_RECORD);
      if (!tsType.isEngineAvailable()) {
        setAside(measurement);
        addReportedType(unavailableTypes, measurement);
        return null;
      }

      final MeasurementBatch batch = MeasurementBatch.of(tsType);
      byMeasurement.put(measurement, batch);
      return batch;
    }

    private void setAside(final String measurement) {
      if (setAside.size() < MAX_REMEMBERED_SET_ASIDE)
        setAside.add(measurement);
    }

    /** Appends the samples that are waiting, one batch per measurement, and forgets them. */
    private void flush() throws Exception {
      if (buffered == 0)
        return;

      // Only begin a transaction when there is not already one on this thread. HTTP always arrives with none, but
      // gRPC reuses pool threads across RPCs, and an unconditional begin() there would nest inside whatever the
      // caller had open and let the commit below close a transaction this call does not own. Skipping it costs
      // nothing: TimeSeriesShard.appendSamples commits its own shard transaction either way, which is also why
      // the enclosing transaction never made this call atomic (see the note above).
      final boolean beganHere = !database.isTransactionActive();
      if (beganHere)
        database.begin();
      try {
        for (final MeasurementBatch batch : byMeasurement.values()) {
          final List<Sample> group = batch.samples();
          final int count = group.size();
          if (count == 0)
            // Every sample of this measurement was dropped for an undeclared key, or was appended by an earlier flush
            continue;

          // requireEngine(), not getEngine(): every batch here was already filtered by isEngineAvailable() above,
          // so this can never actually throw, but getEngine() alone would silently reintroduce the "no engine"
          // possibility at the type level if that filtering were ever changed.
          final TimeSeriesEngine engine = batch.type().requireEngine(SecurityDatabaseUser.ACCESS.CREATE_RECORD);

          final long[] timestamps = new long[count];
          for (int s = 0; s < count; s++)
            timestamps[s] = group.get(s).getTimestampMs();

          // A sample whose value a column cannot store is left out HERE, before anything of it reaches the engine, and named: the
          // storage layer would otherwise cast it in the middle of the append and fail the whole request (issue #9809). The
          // conversion is the one the Prometheus remote write shares (issue #10030), and so is the check of the column constraints
          // (issue #10238)
          final TimeSeriesStorableRows rows = TimeSeriesStorableRows.convert(database, group.getFirst().getMeasurement(),
              batch.type(), timestamps, count, false, (row, valueColumn, col) -> col.getRole() == ColumnDefinition.ColumnRole.TAG ?
                  group.get(row).getTags().get(col.getName()) :
                  group.get(row).getFields().get(col.getName()), unreadableValues);
          group.clear();

          if (rows.size() == 0)
            continue;

          rows.appendTo(engine);
          inserted += rows.size();
        }
        if (beganHere)
          database.commit();
      } catch (final Exception e) {
        if (beganHere)
          database.rollback();
        throw e;
      }
      buffered = 0;
    }

    private WriteReport report() {
      return new WriteReport(inserted, received - inserted, unknownTypes, nonTimeSeriesTypes, unavailableTypes, undeclaredKeys,
          unreadableValues);
    }
  }

  /**
   * Resolves {@code typeName} to a readable time-series engine, applying the per-type {@code READ_RECORD} ACL.
   * <p>
   * The ACL runs BEFORE the engine-availability branch, so a denied caller gets the {@code SecurityException}
   * and not the unavailable-engine diagnostic, which names a file path on disk. The "does not exist" and "is
   * not a TimeSeries type" answers stay ahead of it: the ACL is keyed by type NAME and has no entry for a name
   * that is not in the schema, so it cannot be consulted before the type resolves.
   *
   * @throws SecurityException if the current user is not entitled to read the type
   */
  public static TypeResolution resolveForRead(final DatabaseInternal database, final String typeName) {
    if (!database.getSchema().existsType(typeName))
      return new TypeResolution(null, null, ReadFailure.NOT_FOUND, null);

    final DocumentType docType = database.getSchema().getType(typeName);
    if (!(docType instanceof LocalTimeSeriesType tsType))
      return new TypeResolution(null, null, ReadFailure.NOT_TIME_SERIES, null);

    final TimeSeriesEngine engine = tsType.getEngine(SecurityDatabaseUser.ACCESS.READ_RECORD);
    if (engine == null)
      return new TypeResolution(tsType, null, ReadFailure.ENGINE_UNAVAILABLE, tsType.getEngineUnavailableReason());

    return new TypeResolution(tsType, engine, null, null);
  }

  /**
   * The newest sample matching {@code tagFilter}, or {@code null} when the selection holds none.
   * <p>
   * Asks {@link TimeSeriesEngine#queryDescending} for a single row, so the cost is O(shards x blocks touched)
   * rather than O(series): each shard stops walking blocks as soon as its own limit is satisfied, and the
   * running lower bound prunes the shards visited after the first hit. Until #7322 this merged every shard's
   * whole range into one list and sorted it, which meant a type holding millions of samples allocated all of
   * them to answer a question about one row - on the endpoint a Grafana single-stat panel polls.
   * <p>
   * <b>Tie-break.</b> The guarantee is the timestamp: the returned row's timestamp is the newest in the
   * selection. When several samples share it, the row the newest-first scan yields first wins. Both this scan
   * and the whole-series scan it replaced sort stably over the same shard-ordered list, in opposite
   * directions, so the two disagree on exactly that case and only on it - the pre-#7322 answer was the last of
   * the tied rows, this one is the first. Nothing specified either. A caller that must distinguish samples
   * sharing a timestamp narrows the selection with tags instead.
   * <p>
   * Both the HTTP {@code GET /ts/{database}/latest} endpoint and the gRPC {@code TimeSeriesLatest} RPC call
   * this method and nothing else, so the two protocols cannot answer different rows (issue #7305).
   */
  public static Object[] latest(final TimeSeriesEngine engine, final TagFilter tagFilter) throws IOException {
    return latest(engine, tagFilter, null);
  }

  /**
   * {@link #latest(TimeSeriesEngine, TagFilter)}, counting what the scan did into {@code metrics} (issue
   * #7717). {@code null} means "do not count", and is the path on which no counter is touched.
   */
  public static Object[] latest(final TimeSeriesEngine engine, final TagFilter tagFilter,
      final AggregationMetrics metrics) throws IOException {
    return latest(engine, tagFilter, metrics, null);
  }

  /**
   * Same as above, held to {@code bounds}: {@code null} too when the groups of the user let no row be answered.
   *
   * @param bounds may be {@code null}, see {@link TimeSeriesReadBounds}
   */
  public static Object[] latest(final TimeSeriesEngine engine, final TagFilter tagFilter, final AggregationMetrics metrics,
      final TimeSeriesReadBounds bounds) throws IOException {
    if (bounds != null && bounds.getRowLimit() == 0)
      return null;
    final List<Object[]> newest = engine.queryDescending(Long.MIN_VALUE, Long.MAX_VALUE, null, tagFilter, 1, metrics, bounds);
    return newest.isEmpty() ? null : newest.getFirst();
  }

  /**
   * Builds the conjunction of tag equality predicates described by {@code tags}, or {@code null} when the map
   * selects nothing. Values are coerced to the column's declared type so they match what both storage layers
   * hand back (issue #5475).
   *
   * @param database the database the type lives in, which reads a DATE/DATETIME tag value given as text. See {@link #andTag}
   *
   * @throws IllegalArgumentException if a name is not a TAG column of this type, or a value cannot be stored as
   *                                  a tag. See {@link #andTag}
   */
  public static TagFilter buildTagFilter(final Database database, final Map<String, Object> tags,
      final List<ColumnDefinition> columns) {
    if (tags == null || tags.isEmpty())
      return null;

    TagFilter filter = null;

    for (final Map.Entry<String, Object> tag : tags.entrySet())
      filter = andTag(database, filter, tag.getKey(), tag.getValue(), columns);

    return filter;
  }

  /**
   * ANDs one tag condition onto {@code filter}, resolving {@code tagName} to its position among the
   * non-timestamp columns. Three tag selections converge here - the gRPC {@code TimeSeries*} RPCs through
   * {@link #buildTagFilter(Database, Map, List)}, the {@code tags} object of {@code POST /ts/{database}/query} (and of
   * the Grafana query endpoint), and the repeated {@code tag=name:value} parameter of
   * {@code GET /ts/{database}/latest} - so they cannot drift apart on how a tag is resolved, which is how two
   * of them came to disagree in the first place (issue #7321). The PromQL evaluator is the one reader that
   * does NOT: it builds its own {@link TagFilter} from label matchers, whose values are always parser-produced
   * strings.
   * <p>
   * The value is coerced to the column's declared type so it matches what both storage layers hand back
   * (issue #5475). A DATE/DATETIME value given as text is read through {@code database}, in its time zone and with
   * its formats, exactly as the {@code INSERT} that wrote the tag read it (issue #9879). Read without it, the text
   * was parsed in the JVM's default time zone and, on any JVM whose zone is not the database's, named another epoch
   * than the stored one, so the filter selected nothing.
   * <p>
   * It is first held to {@link #requireStorableTagValue}, the same rule the write path applies. A value that
   * could never have been written is not a selection that matches nothing - it is a malformed request, and
   * answering it with an empty series told the caller "no data" when the truth was "that value is not valid"
   * (issue #7394). The check runs before the name is resolved, because an unstorable value is unstorable
   * whichever name carries it.
   * <p>
   * <b>A name that resolves to no TAG column is refused too</b> (issue #7334), for the same reason and with a
   * worse symptom: dropping it silently left a conjunction with one fewer term, so a typo WIDENED the query
   * instead of failing it. {@code {"hsot":"web1"}} returned every row of the range and {@code ?tag=hsot:web1}
   * the newest sample of any series, neither distinguishable by the caller from a correct filter that happened
   * to match everything - and on a multi-tag type a single mistyped name removed the whole predicate. The
   * message lists the type's actual TAG columns, because a name that does not resolve is almost always a
   * misspelling of one of them.
   * <p>
   * The PromQL evaluator deliberately does NOT come through here: an unknown label is a Prometheus-specified
   * selection ({@code PromQLEvaluator.excludesEverySeries}) rather than a malformed request, so it decides the
   * whole type in one go instead of being refused.
   *
   * @param database the database the type lives in. {@code null} reads a DATE/DATETIME text value with the JVM
   *                 defaults, which is only right when the JVM's zone is the database's: every protocol entry point
   *                 passes its database
   *
   * @return a new filter - {@link TagFilter} is immutable, so the return value must be used
   *
   * @throws IllegalArgumentException if no TAG column carries {@code tagName}, or if {@code tagValue} cannot be
   *                                  stored as a tag. Callers on the gRPC path let this surface as
   *                                  {@code INVALID_ARGUMENT} through {@code GrpcErrorMapper}, and the HTTP
   *                                  handlers as a 400
   */
  public static TagFilter andTag(final Database database, final TagFilter filter, final String tagName,
      final Object tagValue, final List<ColumnDefinition> columns) {
    requireStorableTagValue(tagName, tagValue);

    int nonTsIdx = 0;
    for (final ColumnDefinition col : columns) {
      if (col.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      if (col.getRole() == ColumnDefinition.ColumnRole.TAG && col.getName().equals(tagName)) {
        final Object coerced = col.coerceValue(database, tagValue);
        return filter == null ? TagFilter.eq(nonTsIdx, coerced) : filter.and(nonTsIdx, coerced);
      }
      nonTsIdx++;
    }
    throw new IllegalArgumentException("Tag '" + tagName + "' is not a TAG column of this type" + tagColumnNames(columns));
  }

  /**
   * The type's TAG column names, rendered for the refusal above: {@code " (declared tags: a, b)"}, or a sentence
   * saying there are none. Built from the same {@code columns} list the resolution walked, so it cannot name a
   * set the caller was not actually matched against.
   */
  private static String tagColumnNames(final List<ColumnDefinition> columns) {
    final StringJoiner declared = new StringJoiner(", ");
    for (final ColumnDefinition col : columns)
      if (col.getRole() == ColumnDefinition.ColumnRole.TAG)
        declared.add(col.getName());
    return declared.length() == 0 ? ": the type declares no TAG column" : " (declared tags: " + declared + ")";
  }

  /**
   * Resolves a field projection to the column indices the engine query takes: indices among the
   * <b>non-timestamp</b> columns, ascending and without repeats. Returns {@code null} for an empty projection,
   * which the engine reads as "every column". A name that matches no non-timestamp column contributes nothing.
   * <p>
   * <b>This is the LENIENT resolver, and no wire protocol uses it.</b> The three query surfaces call
   * {@link #requireColumnIndices(List, List)} instead, which refuses a name that resolves to nothing (issue
   * #7675). What is left here is the PromQL discovery endpoints, where a label the store does not carry is a
   * Prometheus-specified empty selection rather than a malformed request - the same reading
   * {@code PromQLEvaluator.excludesEverySeries} gives an unknown label matcher, and the reason {@link #andTag}
   * exempts PromQL too.
   * <p>
   * The convention matters and used to be wrong here (found while building the gRPC surface for issue #7305).
   * {@code TimeSeriesBucket.readRow} always prepends the timestamp and then tests each non-timestamp column's
   * own ordinal against this array, and {@link TagFilter#matchesMapped} reads it the same way; a resolver that
   * returned full-schema indices - counting the timestamp column as 0 and shifting every field by one - made
   * {@code POST /ts/{database}/query?fields=[...]} answer the neighbouring column's values under the requested
   * column's name, and pad the row with a trailing null. Ascending order is not cosmetic either: the engine
   * emits the values in schema order whatever order they were asked for, so the names
   * {@link #columnNames(List, int[])} produces only line up with the values when both are ascending.
   */
  public static int[] resolveColumnIndices(final List<String> fields, final List<ColumnDefinition> columns) {
    return columnIndices(fields, columns, false);
  }

  /**
   * As {@link #resolveColumnIndices(List, List)}, but a name that matches NO column of the type is refused
   * instead of dropped (issue #7675). This is what every wire protocol's {@code fields}/{@code projection}
   * member resolves through, so the three cannot answer a typo three different ways.
   * <p>
   * Dropping it was the same widening {@link #andTag} refuses for a tag name, on the sibling member and with
   * the same symptom: {@code "fields": ["temprature"]} answered 200 with a timestamp-only row, and
   * {@code ["temprature","temperature"]} answered the one column that did resolve as if the caller had asked
   * for only that. Neither is distinguishable, by the caller, from a projection the server answered correctly -
   * and when NO name resolved the projection collapsed to the empty array, which the engine reads as "every
   * column", so a wholly mistyped projection WIDENED to the full row.
   * <p>
   * The TIMESTAMP column's own name is accepted and contributes nothing, exactly as before: the timestamp is
   * always projected and always first, so {@code ["ts","temperature"]} is a legitimate spelling of
   * {@code ["temperature"]} rather than a mistake. Only a name that matches nothing at all is a mistake.
   *
   * @throws IllegalArgumentException if a name matches no column of the type. The HTTP handlers render this as
   *                                  a 400 {@code error} body or a per-target Grafana error frame, and the gRPC
   *                                  service as {@code INVALID_ARGUMENT} through {@code GrpcErrorMapper}
   */
  public static int[] requireColumnIndices(final List<String> fields, final List<ColumnDefinition> columns) {
    return columnIndices(fields, columns, true);
  }

  private static int[] columnIndices(final List<String> fields, final List<ColumnDefinition> columns,
      final boolean refuseUnresolvable) {
    if (fields == null || fields.isEmpty())
      return null;

    // TreeSet: ascending, and a field named twice selects its column once.
    final SortedSet<Integer> indices = new TreeSet<>();

    for (final String fieldName : fields) {
      boolean resolved = false;
      int nonTsIdx = 0;
      for (final ColumnDefinition column : columns) {
        if (column.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP) {
          // The timestamp is always projected and always first, so naming it selects nothing further - but it
          // IS a column of the type, so it is not the unresolvable name the strict resolver refuses.
          if (column.getName().equals(fieldName)) {
            resolved = true;
            break;
          }
          continue;
        }
        if (column.getName().equals(fieldName)) {
          indices.add(nonTsIdx);
          resolved = true;
          break;
        }
        nonTsIdx++;
      }

      if (!resolved && refuseUnresolvable)
        throw new IllegalArgumentException(
            "Field '" + fieldName + "' is not a column of this type" + declaredColumnNames(columns));
    }

    return indices.stream().mapToInt(Integer::intValue).toArray();
  }

  /**
   * The type's column names, rendered for the refusal above: {@code " (declared columns: ts, a, b)"}. Built from
   * the same {@code columns} list the resolution walked, so it cannot name a set the caller was not actually
   * matched against - the same guarantee {@link #tagColumnNames} gives the tag refusal.
   */
  private static String declaredColumnNames(final List<ColumnDefinition> columns) {
    final StringJoiner declared = new StringJoiner(", ");
    for (final ColumnDefinition col : columns)
      declared.add(col.getName());
    return declared.length() == 0 ? ": the type declares no column" : " (declared columns: " + declared + ")";
  }

  /**
   * Holds a caller-stated bucket width to the one reading every wire protocol agrees on: it must be positive
   * (issue #7675).
   * <p>
   * The engine deliberately reads a non-positive {@code bucketIntervalMs} as "one bucket over the whole range"
   * - {@code TimeSeriesEngine.aggregateMulti}'s {@code useFlatMode = bucketIntervalMs > 0} - and that mode is a
   * real part of its API, which is why the guard lives HERE, at the protocol boundary, and not in the engine.
   * What no caller ever means by it is a request that stated {@code 0}: an uninitialised variable, a division
   * that rounded down, a template that was never filled in. {@code POST /ts/{database}/query} used to answer
   * that {@code 200} with a single aggregate over the whole range, which looks exactly like a legitimate answer
   * to a legitimate question, and the Grafana endpoint used to substitute {@code 60000} for it. gRPC refused it
   * from the start, and so does the Java client ({@code TimeSeriesQuery.aggregate}); this is the rule the other
   * two now share.
   * <p>
   * A JSON {@code 0.5} arrives here as {@code 0} - {@code JSONObject.getLong} narrows with
   * {@code Number.longValue()} - and is refused by the same test rather than landing in the whole-range branch.
   *
   * @param member the member's name as the CALLER spells it on this protocol, e.g.
   *               {@code aggregation.bucketInterval}, {@code targets[0].aggregation.bucketInterval} or
   *               {@code TimeSeriesAggregation.bucket_interval_ms}. The rule is shared; the spelling is not,
   *               and a caller has to be able to look the name up in its own request (issue #7340)
   *
   * @return {@code bucketIntervalMs}, so the check can wrap the read
   *
   * @throws IllegalArgumentException if {@code bucketIntervalMs} is not positive
   */
  public static long requireBucketInterval(final long bucketIntervalMs, final String member) {
    if (bucketIntervalMs <= 0)
      throw new IllegalArgumentException(
          "'" + member + "' must be a positive number of milliseconds: received " + bucketIntervalMs);
    return bucketIntervalMs;
  }

  /**
   * Holds a caller-stated aggregation to the one reading every wire protocol agrees on: it must name at least
   * one aggregation to compute (issue #7675), and at most as many as the type has different ones, which is every
   * {@link AggregationType} over every column. A repeated aggregation is accepted, and counts.
   * <p>
   * An empty list is not an aggregation of nothing - it is a request that cannot be answered. gRPC refused it
   * from the start; both HTTP endpoints used to answer {@code 200} with a bucket per interval whose
   * {@code values} array was empty, which is a shape no client has anything to do with.
   *
   * @param requestCount how many aggregations the request named
   * @param columns      the columns of the type
   * @param member       the member's name as the CALLER spells it on this protocol. See
   *                     {@link #requireBucketInterval}
   *
   * @throws IllegalArgumentException if {@code requestCount} is not positive, or is more than the type has aggregations
   */
  public static void requireAggregationRequests(final int requestCount, final List<ColumnDefinition> columns, final String member) {
    if (requestCount <= 0)
      throw new IllegalArgumentException("'" + member + "' must name at least one aggregation to compute");
    final int maximum = columns.size() * AggregationType.values().length;
    if (requestCount > maximum)
      throw new IllegalArgumentException("'" + member + "' must name at most " + maximum
          + " aggregations, one of each kind per column of the type: received " + requestCount);
  }

  /**
   * The index of the column named {@code fieldName}, or {@code -1} when the type has no such column.
   */
  public static int findColumnIndex(final String fieldName, final List<ColumnDefinition> columns) {
    for (int i = 0; i < columns.size(); i++) {
      if (columns.get(i).getName().equals(fieldName))
        return i;
    }
    return -1;
  }

  /**
   * The position of a column's value inside an ENGINE ROW, given its SCHEMA index: {@code 0} for the TIMESTAMP
   * column, and {@code 1 + <ordinal among the non-TIMESTAMP columns>} for every other one. This is the number
   * {@link MultiColumnAggregationRequest#columnIndex()} carries (issue #8140).
   * <p>
   * {@code TimeSeriesBucket.readRow} writes the timestamp into position 0 and then walks the schema SKIPPING
   * the TIMESTAMP column, so the two numbers coincide only while that column is declared FIRST - which issue
   * #7702 stopped being a property of every declaration {@code CREATE TIMESERIES TYPE} can spell. All four
   * surfaces that build an aggregation request resolve the caller's field name to a schema index (to validate
   * the column with {@link #requireAggregatableColumn}) and then convert it here, so the request they hand the
   * engine means the same thing on the mutable half, which indexes the row directly, and on the sealed half,
   * which maps back to the schema column.
   *
   * @param schemaIndex the column's index in {@code columns}, as {@link #findColumnIndex} returns it
   *
   * @throws IndexOutOfBoundsException if {@code schemaIndex} does not name a column
   */
  public static int aggregationRowIndex(final List<ColumnDefinition> columns, final int schemaIndex) {
    final ColumnDefinition target = columns.get(schemaIndex);
    if (target.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
      return 0;

    int ordinal = 0;
    for (int i = 0; i < schemaIndex; i++)
      if (columns.get(i).getRole() != ColumnDefinition.ColumnRole.TIMESTAMP)
        ordinal++;
    return ordinal + 1;
  }

  /**
   * Refuses an aggregation over a column no storage layer can read as a number, naming the column and saying
   * why (issue #7725).
   * <p>
   * Called by every surface that turns a caller-supplied field name into a {@link MultiColumnAggregationRequest}
   * - the two HTTP aggregation endpoints and the gRPC bucket stream - BEFORE the engine is asked for anything,
   * which is what makes this a 400 naming the field rather than the 500 the sealed layer's decoder used to
   * raise. The SQL planner asks {@link ColumnDefinition#isNumericallyAggregatable()} directly instead: there the
   * right answer is to decline the push-down and let the generic aggregation path run, not to refuse the query.
   * <p>
   * COUNT is exempt because it never reads the column: both layers count rows, and the sealed layer does not
   * even resolve a schema index for such a request.
   *
   * @throws IllegalArgumentException when {@code column} cannot carry {@code type}
   */
  public static void requireAggregatableColumn(final ColumnDefinition column, final AggregationType type) {
    if (type == AggregationType.COUNT || column.isNumericallyAggregatable())
      return;
    throw new IllegalArgumentException("Aggregation " + type.name() + " cannot be applied to column '"
        + column.getName() + "': a " + column.getRole().name() + " column of type " + column.getDataType().name()
        + " is not stored as a number");
  }

  /**
   * The columns a projection selects, in the order the engine returns their values: the timestamp column
   * first, then the selected non-timestamp columns in schema order. {@code columnIndices} is the result of
   * {@link #resolveColumnIndices(List, List)}; {@code null} means every column.
   * <p>
   * The {@code null} case used to answer the raw schema list, which is the same list only while the TIMESTAMP
   * column is declared FIRST (issue #7899). {@code TimeSeriesBucket.readRow} puts the timestamp in position 0
   * and then walks the schema SKIPPING the TIMESTAMP column, so a type declaring it anywhere else - which
   * issue #7702 made spellable in {@code CREATE TIMESERIES TYPE} - had its response columns named after the
   * neighbouring column's values on every surface that reads this for the full row: {@code GET /ts/latest},
   * {@code POST /ts/query}, the Grafana frames, and both gRPC time-series RPCs.
   */
  public static List<ColumnDefinition> selectedColumns(final List<ColumnDefinition> columns,
      final int[] columnIndices) {
    // The common declaration - and every one written before issue #7702 - already spells the row order, so it
    // is handed back without copying it.
    if (columnIndices == null && !columns.isEmpty()
        && columns.getFirst().getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
      return columns;

    final List<ColumnDefinition> selected =
        new ArrayList<>(columnIndices != null ? columnIndices.length + 1 : columns.size());
    for (final ColumnDefinition column : columns)
      if (column.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP) {
        selected.add(column);
        break;
      }

    // The indices count non-timestamp columns, so walk the schema skipping the timestamp and match ordinals.
    int nonTsIdx = 0;
    for (final ColumnDefinition column : columns) {
      if (column.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        continue;
      if (columnIndices == null)
        selected.add(column);
      else
        for (final int wanted : columnIndices)
          if (wanted == nonTsIdx) {
            selected.add(column);
            break;
          }
      nonTsIdx++;
    }

    return selected;
  }

  /**
   * The names of the columns a projection selects, in the order the engine returns their values. See
   * {@link #selectedColumns(List, int[])}.
   */
  public static List<String> columnNames(final List<ColumnDefinition> columns, final int[] columnIndices) {
    final List<ColumnDefinition> selected = selectedColumns(columns, columnIndices);
    final List<String> names = new ArrayList<>(selected.size());
    for (final ColumnDefinition column : selected)
      names.add(column.getName());
    return names;
  }

  /**
   * Checks that a tag value has a meaningful text form, and returns it unchanged.
   * <p>
   * Every protocol stores a tag by its text: {@code LineProtocolParser} models tags as
   * {@code Map<String, String>}, the column coerces that text to its declared type, and the gRPC path converts
   * its typed value the same way so the two cannot store a tag differently. That works for anything whose
   * {@code toString()} means something - a string, a number, a boolean, an enum, a temporal - and silently
   * corrupts for anything whose does not. A {@code byte[]} is the sharp case: it has no {@code toString()}
   * override, so it would be stored as {@code [B@6bc7c054}, a different meaningless value on every run
   * (code review on PR #7323). Iterables and maps are refused with it: their text form is stable but is not
   * a tag value anyone means.
   * <p>
   * {@link Iterable} rather than {@link Collection} because the HTTP {@code tags} object hands over JSON types
   * and {@code JSONArray} implements only the former, so a {@code Collection} test would have let
   * {@code ["a","b"]} through as a tag value (issue #7394). {@code JSONObject} is a {@link Map} and was already
   * refused.
   * <p>
   * Fields are deliberately NOT subject to this - they carry typed values into typed columns, and the column
   * decides what it can hold.
   *
   * @throws IllegalArgumentException if the value cannot be stored as a tag. Callers on the gRPC path let this
   *                                  surface as {@code INVALID_ARGUMENT} through {@code GrpcErrorMapper}
   */
  public static Object requireStorableTagValue(final String tagName, final Object value) {
    if (value != null && (value.getClass().isArray() || value instanceof Iterable<?> || value instanceof Map<?, ?>))
      throw new IllegalArgumentException("Tag '" + tagName + "' cannot hold a " + value.getClass().getSimpleName()
          + ": a tag is stored by its text form, and this one has none that means anything. "
          + "Use a string, a number or a boolean.");
    return value;
  }

  /**
   * The text a tag value is WRITTEN with: {@link #requireStorableTagValue}'s rule, plus the refusal of an empty text
   * (issue #8647). Line protocol has no way to carry an empty tag value - the server rejects {@code host=} as a
   * malformed line, as InfluxDB does - and the gRPC ingest path refuses it to match, so a client that encodes a
   * write refuses it too, where the caller can still see which tag it was. A {@code null} value is not a tag at
   * all: callers skip it before coming here.
   * <p>
   * Write-only on purpose: a read filter goes through {@link #requireStorableTagValue} alone, so a sample stored
   * with an empty tag before this rule existed can still be selected.
   *
   * @throws IllegalArgumentException if the value cannot be stored as a tag, or its text form is empty
   */
  public static String requireWritableTagText(final String tagName, final Object value) {
    final String text = String.valueOf(requireStorableTagValue(tagName, value));
    if (text.isEmpty())
      throw new IllegalArgumentException("Tag '" + tagName + "' has an empty value, which the server refuses. "
          + "Leave the tag out (or set it to null) to write a sample without it.");
    return text;
  }

  /**
   * Whether a sample value stands for "no measurement" rather than a number. A non-finite {@code double} or
   * {@code float} - what an absent MIN/MAX aggregate answers, and what a raw sample can carry too - is not a
   * value a client should read as zero, so every protocol renders it as its own null (JSON {@code null} over
   * HTTP, an unset {@code GrpcValue} over gRPC).
   */
  public static boolean isAbsentSampleValue(final Object value) {
    return (value instanceof Double d && !Double.isFinite(d)) || (value instanceof Float f && !Float.isFinite(f));
  }
}
