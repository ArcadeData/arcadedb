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
package com.arcadedb.query.facet;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.DocumentIndexer;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.database.RecordEventsRegistry;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.columnar.ColumnDefinition;
import com.arcadedb.index.columnar.ColumnKind;
import com.arcadedb.index.columnar.ColumnarIndex;
import com.arcadedb.index.columnar.ColumnarValueExtractor;
import com.arcadedb.index.columnar.GlobalDictionary;
import com.arcadedb.index.columnar.PositionBitmap;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.DateUtils;

import java.lang.reflect.Array;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.List;

/**
 * The fallback scan (spec 7.8, D9): counts a bucket the projection cannot answer for a facet from its matched records, each read once
 * for every facet scanned in the bucket (and for the facets patched in it, when there are both). How each facet reads its value is
 * decided once, when the query is planned ({@link #sourceOf}), and handed to {@link #scan}; the collector that counts it was built for
 * that same {@link Source}. The values are those GROUP BY keys on:
 * <ul>
 *   <li>{@link Read#COLUMN}: a property that is a column of the record's type, extracted as the projection would store it
 *   ({@link ColumnarValueExtractor#extract} against one in-memory dictionary that is never grown, so every dictionary value arrives as
 *   {@link PatchedValue#unknown}, a list item once per distinct value), merged with the projection's counts by the collectors'
 *   converted merge;</li>
 *   <li>any other property is its raw value ({@link DocumentIndexer#getPropertyValue}), an expression facet the value of its expression
 *   on the record, and so is the property of a HIERARCHY facet (and of a DISTINCT facet over a dictionary column, or over a property
 *   that is no number and no date). For a terms, hierarchy or distinct facet ({@link Read#TERMS}) a list (or array) counts each
 *   distinct item once per document, nulls left out. A distinct facet over a date property reads the epoch counts of its declared
 *   type and precision ({@link Read#EPOCH}: days for a DATE, down to nanoseconds for a DATETIME_NANOS). For a range or histogram facet
 *   (and a distinct one over a number) the property's schema type decides: a date or datetime is read as epoch milliseconds
 *   ({@link Read#EPOCH_MS}), an integral type as a long ({@link Read#INTEGER}), anything else (a floating type, an undeclared property,
 *   an expression) as a double ({@link Read#NUMBER}); a value that does not convert counts as missing. A type that does not declare the
 *   property reads it as dates when another type of the facet holds it as a date ({@link #asDates}). Dates are read at millisecond
 *   precision whatever the declared precision: a DATETIME_MICROS or DATETIME_NANOS property bucketed by an interval or bounded by a
 *   literal finer than 1 ms can differ from its indexed answer.</li>
 *   <li>a STATS facet reads the property by its declared type ({@link #statsSource}): a date at its declared precision, a number as a
 *   long or a double of its declared type; a DECIMAL or a property the type does not declare as the raw value ({@link Read#RAW}).</li>
 * </ul>
 * A position whose record is gone is skipped. Not thread safe: driven by the query thread.
 */
public final class FacetFallbackScanner {
  /** Above this many items a list is deduplicated with a hash set instead of a linear scan of the items kept. */
  private static final int LINEAR_DEDUP_ITEMS = 16;

  /** How a scanned facet reads the value of a record. */
  enum Read {COLUMN, TERMS, NUMBER, INTEGER, EPOCH_MS, EPOCH, RAW}

  /**
   * How one facet is scanned in one bucket.
   *
   * @param column    the column the value is extracted for ({@link Read#COLUMN}), or the synthetic column the raw values are counted
   *                  as; null for {@link Read#TERMS}
   * @param extractor the extractor of the bucket's type ({@link Read#COLUMN} only)
   */
  record Source(FacetSpec spec, Read read, ColumnDefinition column, ColumnarValueExtractor extractor, ColumnConversion conversion) {
  }

  /** Receives the value of one scanned record for one facet; the value is reused for the next one. */
  @FunctionalInterface
  public interface ScanSink {
    void accept(int facetIndex, long position, PatchedValue value);
  }

  private FacetFallbackScanner() {
  }

  /**
   * Decides how the facet is scanned in a bucket of {@code type}: the property's column when it is one of the type's (and its
   * extractor knows it), else its raw value, read by the property's schema type. A HIERARCHY facet, and a DISTINCT facet over a
   * dictionary column, read the raw values ({@link Read#TERMS}): they compare values, never ordinals, so the extraction against a
   * dictionary buys them nothing. Without a column, a DISTINCT facet reads a date property as the epoch counts of its declared type and
   * precision ({@link Read#EPOCH}), an integral or a floating property by its declared type as a range facet does, and any other (a
   * string, a list, a DECIMAL, an undeclared property) by its raw values. A STATS facet without a column reads by {@link #statsSource}.
   */
  static Source sourceOf(final DatabaseInternal db, final DocumentType type, final FacetSpec spec) {
    final String property = spec.property();
    final ColumnDefinition column = column(type, property);
    if (spec instanceof HierarchyFacetSpec || spec instanceof DistinctFacetSpec && column != null && (column.kind() == ColumnKind.ORDINAL
        || column.kind() == ColumnKind.ORDINAL_LIST))
      return new Source(spec, Read.TERMS, null, null, null);
    if (column != null) {
      final ColumnarValueExtractor extractor = ((LocalDatabase) db.getEmbedded()).getColumnarIndexManager().extractor(type.getName());
      if (extractor != null && extractor.hasColumn(property))
        return new Source(spec, Read.COLUMN, column, extractor, ColumnConversion.of(extractor, column));
    }
    if (spec instanceof TermsFacetSpec)
      return new Source(spec, Read.TERMS, null, null, null);
    final String name = property != null ? property : spec.alias();
    final Property declared = type == null || property == null ? null : type.getPolymorphicPropertyIfExists(property);
    final Type propertyType = declared == null ? null : declared.getType();
    if (spec instanceof StatsFacetSpec)
      return statsSource(db, spec, name, propertyType);
    if (propertyType != null && propertyType.isDateOrDateTime()) {
      if (spec instanceof DistinctFacetSpec)
        // the declared type and precision: a DATE is no instant, two instants a millisecond apart or less are two values
        return new Source(spec, Read.EPOCH, new ColumnDefinition(-1, name, propertyType, ColumnKind.LONG, false,
            propertyType == Type.DATE ? ChronoUnit.DAYS : DateUtils.getPrecisionFromType(propertyType)), null,
            ColumnConversion.declaredDates(db, propertyType));
      return dates(db, spec, name);
    }
    if (propertyType == Type.BYTE || propertyType == Type.SHORT || propertyType == Type.INTEGER || propertyType == Type.LONG)
      return new Source(spec, Read.INTEGER, new ColumnDefinition(-1, name, Type.LONG, ColumnKind.LONG, false, null), null,
          ColumnConversion.integers());
    if (spec instanceof DistinctFacetSpec && propertyType != Type.FLOAT && propertyType != Type.DOUBLE)
      // a string, a list, a DECIMAL, an undeclared property: distinct raw values (a number canonicalized by the collector)
      return new Source(spec, Read.TERMS, null, null, null);
    return new Source(spec, Read.NUMBER, new ColumnDefinition(-1, name, Type.DOUBLE, ColumnKind.DOUBLE, false, null), null, null);
  }

  /**
   * How a STATS facet reads a property that is no column of the bucket's type: by its declared type, the synthetic column carrying that
   * type (its min and max are values of it) - a date as the epoch counts of its declared precision ({@link Read#EPOCH}, so a
   * DATETIME_MICROS or DATETIME_NANOS extreme is exact), an integral type as a long, a FLOAT or DOUBLE as a double; any other or no
   * declaration (a DECIMAL summed exactly, an undeclared property) by the raw value ({@link Read#RAW}), which the collector folds as
   * {@code sum()}, {@code min()} and {@code max()} do.
   */
  private static Source statsSource(final DatabaseInternal db, final FacetSpec spec, final String name, final Type propertyType) {
    if (propertyType == null)
      return new Source(spec, Read.RAW, null, null, null);
    return switch (propertyType) {
      case DATE, DATETIME, DATETIME_SECOND, DATETIME_MICROS, DATETIME_NANOS -> new Source(spec, Read.EPOCH,
          new ColumnDefinition(-1, name, propertyType, ColumnKind.LONG, false,
              propertyType == Type.DATE ? ChronoUnit.DAYS : DateUtils.getPrecisionFromType(propertyType)), null,
          ColumnConversion.declaredDates(db, propertyType));
      case BYTE, SHORT, INTEGER, LONG -> new Source(spec, Read.INTEGER, new ColumnDefinition(-1, name, propertyType, ColumnKind.LONG, false,
          null), null, ColumnConversion.integers());
      case FLOAT, DOUBLE -> new Source(spec, Read.NUMBER, new ColumnDefinition(-1, name, propertyType, ColumnKind.DOUBLE, false, null), null,
          null);
      default -> new Source(spec, Read.RAW, null, null, null);
    };
  }

  /**
   * Whether the source reads, as numbers, a property the bucket's type does not declare: when other types of the facet hold it as a
   * date ({@link #asDates}), such a bucket reads it as dates too, rather than refusing a time histogram for the whole query.
   */
  static boolean isUndeclared(final DocumentType type, final Source source) {
    final String property = source.spec().property();
    return source.read() == Read.NUMBER && property != null && (type == null || type.getPolymorphicPropertyIfExists(property) == null);
  }

  /** The source reading the same property as dates: a temporal value (or a date string, or epoch ms) converted, anything else missing. */
  static Source asDates(final DatabaseInternal db, final Source source) {
    return dates(db, source.spec(), source.column().property());
  }

  private static Source dates(final DatabaseInternal db, final FacetSpec spec, final String name) {
    return new Source(spec, Read.EPOCH_MS, new ColumnDefinition(-1, name, Type.DATETIME, ColumnKind.LONG, false, ChronoUnit.MILLIS), null,
        ColumnConversion.epochMillis(db));
  }

  /**
   * Reads every matched record of the bucket once and hands its value to the sink, for every facet scanned here whose own matches
   * ({@link MatchSet#facetMatches}) hold the record.
   *
   * @param sources  the facets of the query by index, null for a facet that is not scanned in this bucket
   * @param ctx      the context the expressions of expression facets are evaluated in
   * @param patch    the bucket's patch set for the facets that are not scanned in it, null for none: its records (all of them matches
   *                 of the bucket, D11) are handed to {@code patching} from the same read
   * @param patching the patching of those facets, null with {@code patch}
   * @param guard    the query's deadline and termination, checked every few positions
   *
   * @return the records read for the scanned facets
   */
  static long scan(final DatabaseInternal db, final MatchSet matches, final int bucketId, final List<Source> sources,
      final CommandContext ctx, final ScanSink sink, final PositionBitmap patch, final FacetPatcher.Patching patching,
      final WorkGuard guard) {
    final PositionBitmap base = matches.forBucket(bucketId);
    if (base == null || base.isEmpty())
      return 0;
    final int facetCount = sources.size();
    final MatchSet.FacetMatches[] facetMatches = new MatchSet.FacetMatches[facetCount];
    for (int f = 0; f < facetCount; f++)
      if (sources.get(f) != null)
        facetMatches[f] = matches.facetMatches(f, bucketId);
    final Extraction extraction = new Extraction(sources, ctx, sink);
    final boolean[] admitted = new boolean[facetCount];
    final long[] read = new long[1];
    final int[] ticks = new int[1];
    base.forEach(position -> {
      guard.checkPeriodically(++ticks[0]);
      final boolean patched = patch != null && patch.get(position);
      boolean scanned = false;
      for (int f = 0; f < facetCount; f++) {
        admitted[f] = facetMatches[f] != null && facetMatches[f].get(position);
        scanned |= admitted[f];
      }
      if (!scanned && !patched)
        return;
      final Document record = FacetPatcher.recordAt(db, new RID(bucketId, position));
      if (record == null)
        return;
      if (patched)
        patching.accept(record, position);
      if (!scanned)
        return;
      read[0]++;
      extraction.extract(record, position, admitted);
    });
    return read[0];
  }

  /**
   * Reads the values of the scanned facets of one bucket from its records, one record at a time, and hands each to the sink: what
   * {@link #scan} does with each record it reads, and what a FACETS statement does with each row of a bucket whose records fire read
   * events ({@link FacetExecutor.RowScan}). The value, the dictionary and the deduplication set are reused from one record to the next.
   * Not thread safe.
   */
  static final class Extraction {
    private final List<Source>     sources;
    private final CommandContext   ctx;
    private final ScanSink         sink;
    /** Never grown: a dictionary value is reported by value, which the collectors merge with the projection's ordinals. */
    private final GlobalDictionary dictionary;
    private final PatchedValue     value = new PatchedValue();
    private final HashSet<Object>  seen  = new HashSet<>();

    /**
     * @param sources the facets of the query by index, null for a facet that is not scanned in the bucket
     * @param ctx     the context the expressions of expression facets are evaluated in
     */
    Extraction(final List<Source> sources, final CommandContext ctx, final ScanSink sink) {
      this.sources = sources;
      this.ctx = ctx;
      this.sink = sink;
      boolean columns = false;
      for (final Source source : sources)
        columns |= source != null && source.read() == Read.COLUMN;
      this.dictionary = columns ? GlobalDictionary.createInMemory() : null;
    }

    /**
     * Hands the record's value to the sink for every facet {@code admitted} names (by index; each must have a source).
     *
     * @param position the record's position in its bucket
     */
    void extract(final Document record, final long position, final boolean[] admitted) {
      ResultInternal row = null;
      for (int f = 0; f < admitted.length; f++) {
        if (!admitted[f])
          continue;
        final Source source = sources.get(f);
        final FacetSpec spec = source.spec();
        value.reset();
        if (source.read() == Read.COLUMN)
          source.extractor().extract(record, spec.property(), dictionary, value);
        else {
          final Object raw;
          if (spec.property() != null)
            raw = DocumentIndexer.getPropertyValue(record, spec.property());
          else {
            // evaluated on the row, as the projection of a GROUP BY evaluates it
            if (row == null)
              row = new ResultInternal(record);
            raw = spec.expression().execute(row, ctx);
          }
          switch (source.read()) {
          case TERMS -> termsOf(raw, value, seen);
          case NUMBER -> numberOf(raw, value);
          case RAW -> rawOf(raw, value);
          default -> longOf(raw, source.conversion(), value);
          }
        }
        sink.accept(f, position, value);
      }
    }
  }

  /**
   * Whether reading a record of {@code type} fires a read event: a BEFORE or AFTER READ listener of the database, or of the type and the
   * triggers of its lineage (a super type's included), exactly what a record read dispatches to ({@code LocalBucket.fireBeforeReadEvents},
   * {@code LocalDatabase.invokeAfterReadEvents}). A bucket of such a type is never answered from the projection (final review B-I1): a
   * BEFORE READ trigger may hide a record and an AFTER READ listener filter or rewrite it, which only a read of the record applies, so its
   * records are read ({@link #scan}, {@link FacetPatcher#recordAt}; for a bucket of the statement's target, the rows of the statement
   * themselves, {@link FacetExecutor.RowScan}) and GROUP BY runs the normal plan. Asked at each execution, so a
   * cached plan follows a trigger created or dropped since; with no read listener anywhere it costs two list checks and a volatile read.
   */
  public static boolean firesReadEvents(final DatabaseInternal db, final DocumentType type) {
    final RecordEventsRegistry events = (RecordEventsRegistry) db.getEmbedded().getEvents();
    // a read rule is applied to the record a read builds, which the projection never builds
    if (events.hasBeforeReadListeners() || events.hasAfterReadListeners() || SecurityHelper.hasFineGrainedReadRules(db))
      return true;
    if (!(type instanceof LocalDocumentType local))
      return false;
    // the database's count of the BEFORE READ listeners of all its types: zero, a read asks no type (as fireBeforeReadEvents)
    return events.hasBeforeReadListenersInDatabase() && local.hasBeforeReadListeners() || local.hasAfterReadListeners();
  }

  /**
   * The column of the property in the type (its own COLUMNAR index or its super types'), null when the property is not a column of it:
   * a record of the type is then scanned by its raw value.
   */
  static ColumnDefinition column(final DocumentType type, final String property) {
    if (type == null || property == null)
      return null;
    final TypeIndex index = type.getPolymorphicColumnarIndex(property);
    if (index != null)
      for (final IndexInternal sub : index.getSubIndexes())
        if (sub instanceof ColumnarIndex columnar)
          return columnar.columnDefinition();
    return null;
  }

  /** A raw value read as a double: a number, anything else is missing. */
  private static void numberOf(final Object raw, final PatchedValue value) {
    if (!(raw instanceof Number number)) {
      value.missing();
      return;
    }
    final double d = raw instanceof Float f ? Type.widenFloat(f) : number.doubleValue();
    value.doubleValue(d);
  }

  /** A raw value as it is, for a STATS facet to fold as SQL does: null is missing. */
  private static void rawOf(final Object raw, final PatchedValue value) {
    if (raw == null)
      value.missing();
    else
      value.unknownValue(raw);
  }

  /** A raw value read as a long by the synthetic column's conversion (an integral number, a date as epoch ms), else missing. */
  private static void longOf(final Object raw, final ColumnConversion conversion, final PatchedValue value) {
    if (raw == null) {
      value.missing();
      return;
    }
    try {
      value.longValue(conversion.toColumnLong(null, raw));
    } catch (final IllegalArgumentException e) {
      value.missing();
    }
  }

  /** A raw value of a terms facet: each distinct item of a list or array once, a scalar as itself, both normalized. */
  private static void termsOf(final Object raw, final PatchedValue value, final HashSet<Object> seen) {
    if (raw instanceof Iterable<?> items) {
      for (final Object item : items)
        addDistinct(item, value, seen);
    } else if (raw instanceof Object[] items) {
      for (final Object item : items)
        addDistinct(item, value, seen);
    } else if (raw != null && raw.getClass().isArray()) {
      final int length = Array.getLength(raw);
      for (int i = 0; i < length; i++)
        addDistinct(Array.get(raw, i), value, seen);
    } else
      addDistinct(raw, value, seen);
    seen.clear();
    if (value.unknownCount() == 0)
      value.missing();
  }

  /** Keeps the item unless an equal one is kept: a linear scan of a short list, the hash set from {@link #LINEAR_DEDUP_ITEMS} items on. */
  private static void addDistinct(final Object item, final PatchedValue value, final HashSet<Object> seen) {
    if (item == null)
      return;
    final Object normalized = FacetValueComparator.normalize(item);
    final int kept = value.unknownCount();
    if (kept < LINEAR_DEDUP_ITEMS) {
      for (int i = 0; i < kept; i++)
        if (value.unknown(i).equals(normalized))
          return;
    } else {
      if (seen.isEmpty())
        for (int i = 0; i < kept; i++)
          seen.add(value.unknown(i));
      if (!seen.add(normalized))
        return;
    }
    value.unknownValue(normalized);
  }
}
