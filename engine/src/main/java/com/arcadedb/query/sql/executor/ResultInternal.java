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

import com.arcadedb.database.*;
import com.arcadedb.database.Record;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.ImmutableEdge;
import com.arcadedb.graph.ImmutableLightEdge;
import com.arcadedb.graph.ImmutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.schema.VertexType;
import com.arcadedb.serializer.json.JSONObject;

import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.time.temporal.Temporal;
import java.util.*;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import static com.arcadedb.schema.Property.RID_PROPERTY;

/**
 * Implementation of a {@link Result}.
 * <p>
 * Created by luigidellaquila on 06/07/16.
 */
public class ResultInternal implements Result {
  /**
   * The metadata key that marks a row a follower rebuilt from the JSON its leader answered a forwarded command with (issue
   * #12519). Such a row is a plain projection made of the JSON map, whatever it stood for on the leader, so the record it was
   * (its {@code @type} column) can no longer be told from a projection that only has a column of that name, except by this mark.
   * The value is {@link Boolean#TRUE}.
   * <p>
   * The name starts with {@code @}, which no variable of a statement can: the metadata of a row is also where {@code LET} and
   * the traversal depth ({@code $depth}) keep theirs, and a query must never read or shadow this one.
   */
  public static final String FORWARDED_ROW_METADATA = "@forwardedRow";

  // A new field that carries row state must also be checked by rewrapElement() and rebindSingleProperty(), or a filtered scan
  // moves it to another record, and copied by copyOfRow()
  protected final Database database;
  protected final Object value;
  protected Map<String, Object> content;
  protected Map<String, Object> temporaryContent;
  protected Map<String, Object> metadata;
  protected Document element;
  // Tracks properties explicitly removed via removeProperty so they do not fall through to the
  // backing element. Null until first removal (lazy init to avoid allocation overhead).
  protected Set<String> tombstones;
  /**
   * The type of the record a column-list projection read, plus that projection's alias-to-source-column map, so
   * this row can answer {@link #getPropertyType(String)} for a plain projected column (issue #7638).
   * <p>
   * Two reference writes per row, and deliberately NOT a resolved {@code Type} per property: the map is built once
   * per statement and shared by every row the projection produces, and the schema lookup happens only if someone
   * asks - which today only a serializer does. Resolving eagerly would put a property lookup and a map insertion
   * on the projection's hot path for an answer almost every row throws away.
   */
  protected DocumentType        projectionSourceType;
  protected Map<String, String> projectionSourceColumns;
  /**
   * The aliases a {@code SELECT *, !alias} projection excluded, or null when it excluded nothing.
   * <p>
   * Read by {@link #toJSON()} for the record attributes it seeds, and by every accessor that can fall back to the
   * backing {@link #element} (issue #11628: {@code hasProperty()} answered {@code true} for an excluded column that
   * {@link #getPropertyNames()} did not list). The exclusion is NOT a {@link #tombstones} entry:
   * {@code Projection#calculateSingle} implements {@code !alias} by never writing the value, which is a different
   * thing from {@code removeProperty()}'s "written, then taken back". A tombstone hides the name from both stores;
   * an exclusion hides it from the ELEMENT only, so a later item of the same projection that writes the same alias
   * into {@link #content} still answers. So the exclusion has to travel as itself (found in review of issue #7895:
   * {@code SELECT *, !@rid} had its {@code @rid} put back by the seed).
   * <p>
   * One reference write per row, of a set built once per statement and shared by every row it produces, exactly
   * as {@link #projectionSourceColumns} is - and written only by the {@code *} branch, the only one that leaves
   * an element on the row for the seed to read.
   */
  protected Set<String>         projectionExcludes;

  public ResultInternal() {
    // Memory optimization: Use smaller initial capacity to reduce memory footprint
    // Default LinkedHashMap capacity is 16, but most projections have < 10 fields
    this.content = new LinkedHashMap<>(8);
    this.database = null;
    this.value = null;
  }

  /**
   * What {@link #setProperty} keeps of {@code value} in a row of {@code database}: so the aggregation of a GROUP BY,
   * which reads the values of the projection before it without making its row (issue #9496), reads them as the row
   * would answer them, {@code toPropertyValue(toStoredValue(database, value))}.
   */
  static Object toStoredValue(final Database database, Object value) {
    if (value instanceof Optional optional)
      value = optional.orElse(null);

    if (value instanceof Result result && result.isElement())
      return result.getElement().get();
    else if (database != null && value instanceof RID rid && !(value instanceof DatabaseRID))
      // Egress wrap: a bare RID stored in a projection becomes user-visible, bind it to this result's database so shortcut methods like asVertex() route
      // through the correct database even if the thread-local active database changes later.
      return new DatabaseRID(database, rid.getBucketId(), rid.getPosition());
    return value;
  }

  /**
   * The one rule every property getter of a row applies to a stored value, shared with {@link #copyBindings} so the
   * two can never diverge: an {@link Identifiable} that is not a loaded {@link Record} is answered as its identity.
   */
  static Object toPropertyValue(final Object value) {
    if (!(value instanceof Record) && value instanceof Identifiable identifiable && identifiable.getIdentity() != null)
      return identifiable.getIdentity();
    return value;
  }

  /**
   * Every name {@code row}'s {@link Result#getPropertyNames()} lists, with the value its {@link Result#getProperty(String)}
   * answers, for a consumer that reads the whole row: the HTTP and gRPC row serializers (issue #11738).
   * <p>
   * Asking for each name in turn reads a row backed by a stored record once per property, since
   * {@code ImmutableDocument.get(name)} walks the record header from its first byte until it meets the name, so a row of P
   * properties cost P walks. The values of a plain row come from {@link #toPropertyMap(boolean)} instead, which reads the
   * record once (issue #10098), so the row costs one pass whatever its size (two when that read reports that a part of the record did
   * not decode, which is when the names are needed to tell a missing property from an unreadable one, issue #12979). A projection row
   * (one that holds its own values) gets the map {@code toPropertyMap} built and nothing else: its names are that map's keys,
   * so neither a name set nor a second map is built for it. The names still decide what a record row holds: the single read
   * leaves out a property whose value does not decode (a damaged record), which a read by name answers with {@code null}.
   * A subclass may answer a name differently from the fields {@code toPropertyMap} reads, so it is read name by name, as
   * {@link #copyBindings} draws the same line.
   *
   * @return a map the caller may keep, in the order {@code getPropertyNames()} lists the names
   */
  public static Map<String, Object> propertiesOf(final Result row) {
    return propertiesOf(row, Collections.emptySet());
  }

  /**
   * {@link #propertiesOf(Result)} without the names in {@code excluded}, which are not read at all: a {@code SELECT *, !payload}
   * projection must not decode the payload it drops (issue #12558). A record row the statement narrowed (by {@code excluded},
   * by a removed property or by the exclusions an earlier projection recorded) is read once for the names it still lists, so
   * a dropped value is never decoded, and a row with no name left is not read at all.
   */
  public static Map<String, Object> propertiesOf(final Result row, final Set<String> excluded) {
    // EXACT CLASS ONLY, AS IN copyBindings(): A SUBCLASS MAY OVERRIDE getPropertyNames() OR getProperty() AND ANSWER A NAME
    // DIFFERENTLY FROM THE content AND element FIELDS toPropertyMap() READS, SO ITS ROWS KEEP THE READ BY NAME
    if (row.getClass() != ResultInternal.class) {
      final Set<String> names = row.getPropertyNames();
      final Map<String, Object> properties = new LinkedHashMap<>(names.size() * 4 / 3 + 1);
      for (final String name : names)
        if (!excluded.contains(name))
          properties.put(name, row.getProperty(name));
      return properties;
    }

    final ResultInternal plain = (ResultInternal) row;
    // A projection row (content present) or a row without a record: its names are exactly the content keys toPropertyMap()
    // walks, in that order, and its values are already in memory, so its map is the answer
    if (plain.element == null || (plain.content != null && !plain.content.isEmpty()))
      return plain.toPropertyMap(false);

    // A STORED RECORD NOTHING NARROWED IS READ IN ONE PASS (issue #12979): the map of its values is also the list of its names, unless
    // the read reports that a part of the record did not decode, which is the one case that needs the names to tell a property
    // that is not there from one that could not be read. Listing the names first cost a second walk over the header, a set of them
    // and a copy of the map for every row of a result.
    if (plain.element instanceof ImmutableDocument stored && excluded.isEmpty() && plain.projectionExcludes == null
        && (plain.tombstones == null || plain.tombstones.isEmpty()) && readsInOnePass(stored.getClass())) {
      final String[] damage = new String[1];
      final Map<String, Object> read = stored.toMapReportingDamage(damage);
      if (damage[0] == null) {
        for (final Map.Entry<String, Object> entry : read.entrySet()) {
          final Object value = entry.getValue();
          if (value instanceof Identifiable)
            entry.setValue(toPropertyValue(value));
        }
        return read;
      }
      final Set<String> names = stored.getPropertyNames();
      final Map<String, Object> properties = new LinkedHashMap<>(names.size() * 4 / 3 + 1);
      for (final String name : names)
        properties.put(name, toPropertyValue(read.get(name)));
      return properties;
    }

    // The names getPropertyNames() lists, minus the caller's exclusions, noting whether any stored name was dropped
    final Set<String> names = new LinkedHashSet<>();
    boolean narrowed = false;
    for (final String name : plain.element.getPropertyNames())
      if ((plain.tombstones != null && plain.tombstones.contains(name)) || plain.isExcludedFromElement(name) || excluded.contains(name))
        narrowed = true;
      else
        names.add(name);

    if (narrowed) {
      if (names.isEmpty())
        return new LinkedHashMap<>();
      if (plain.element instanceof ImmutableDocument stored) {
        final Map<String, Object> read = stored.propertiesAsMap(names.toArray(new String[0]));
        final Map<String, Object> properties = new LinkedHashMap<>(names.size() * 4 / 3 + 1);
        for (final String name : names)
          properties.put(name, toPropertyValue(read.get(name)));
        return properties;
      }
    }

    final Map<String, Object> read = plain.toPropertyMap(false);
    if (!narrowed && sameNamesInOrder(names, read))
      return read;

    // A damaged record, or a narrowed record whose values are already in memory: a value missing from the single read did not
    // decode and was logged. A read by name would decode the same bytes, fail the same way, log it a second time and answer
    // null, so the name takes null directly
    final Map<String, Object> properties = new LinkedHashMap<>(names.size() * 4 / 3 + 1);
    for (final String name : names)
      properties.put(name, read.get(name));
    return properties;
  }

  /**
   * True when the keys of {@link #propertiesOf(Result)} are the names of the record behind {@code row}, the projection's exclusions
   * left out, and nothing else: a plain row over a record that holds no values of its own and has had none removed. A consumer that
   * also lists the record's names itself (the Postgres column list) already has them as those keys and spares the walk over the
   * record header and the set of names that listing costs for every row (issue #13012).
   */
  public static boolean isPlainRecordRow(final Result row) {
    if (row.getClass() != ResultInternal.class)
      return false;
    final ResultInternal plain = (ResultInternal) row;
    return plain.element != null && (plain.content == null || plain.content.isEmpty())
        && (plain.tombstones == null || plain.tombstones.isEmpty());
  }

  /**
   * Whether {@link #propertiesOf} may read a record of {@code recordClass} through
   * {@link ImmutableDocument#toMapReportingDamage(String[])}, which reads the stored content directly, instead of through the
   * {@code getPropertyNames()} and {@code toMap(false)} a subclass may answer differently from that content: a remote record holds
   * no content at all, only the map the server sent (issue #12979). A class qualifies when it is one of the engine's own record
   * classes, whose {@code toMap(false)} is that read (pinned by {@code ResultInternalPropertiesOfTest}), or when it declares
   * {@code toMapReportingDamage} itself, saying how a record of its own reports damage. Any other subclass keeps the read through
   * its names and its map. Only a declaration found counts: in a native image a method whose reflection metadata is not registered
   * reads as not declared, which leaves the class on the read through its names and its map, never on a read of content it may not
   * have. Decided once per class.
   */
  static boolean readsInOnePass(final Class<?> recordClass) {
    return READS_IN_ONE_PASS.get(recordClass);
  }

  private static final ClassValue<Boolean> READS_IN_ONE_PASS = new ClassValue<>() {
    @Override
    protected Boolean computeValue(final Class<?> recordClass) {
      if (recordClass == ImmutableDocument.class || recordClass == ImmutableVertex.class || recordClass == ImmutableEdge.class
          || recordClass == ImmutableLightEdge.class || recordClass == ImmutableEmbeddedDocument.class)
        return true;
      try {
        recordClass.getDeclaredMethod("toMapReportingDamage", String[].class);
        return true;
      } catch (final NoSuchMethodException e) {
        return false;
      }
    }
  };
  private static boolean sameNamesInOrder(final Set<String> names, final Map<String, Object> read) {
    if (names.size() != read.size())
      return false;
    final Iterator<String> readNames = read.keySet().iterator();
    for (final String name : names)
      if (!name.equals(readNames.next()))
        return false;
    return true;
  }

  /**
   * A new row carrying every binding of {@code source}, for an operator that extends a row with further bindings - a
   * graph expansion does it once per row it produces (issue #8537).
   * <p>
   * The answer is the one the idiom it replaces gives - {@code getPropertyNames()} walked with {@code getProperty()} and
   * {@code setProperty()} - and a plain row is copied off its map directly: the idiom built a fresh name set per row
   * and then hashed every name twice more, which on a multi-hop MATCH is a set and three look-ups per binding per path.
   * The values still go through {@link #setProperty(String, Object)} after the conversion {@link #getProperty(String)}
   * applies, so no value lands in the copy in a form the old copy would not have produced. A subclass, or a row whose
   * bindings live only in its element, takes the general route.
   *
   * @param extraBindings how many bindings the caller is about to add, to size the copy once
   */
  public static ResultInternal copyBindings(final Result source, final int extraBindings) {
    if (source.getClass() == ResultInternal.class) {
      final ResultInternal row = (ResultInternal) source;
      final Map<String, Object> rowContent = row.content;
      if (rowContent != null && !rowContent.isEmpty()) {
        final int size = rowContent.size() + extraBindings;
        final ResultInternal copy = new ResultInternal(new LinkedHashMap<>(size + (size >> 1) + 1));
        addPlainBindings(row, copy);
        return copy;
      }
    }

    final ResultInternal copy = new ResultInternal();
    for (final String name : source.getPropertyNames())
      copy.setProperty(name, source.getProperty(name));
    return copy;
  }

  /**
   * Sets on {@code target} every binding of {@code source}, as {@link #copyBindings(Result, int)} copies them: for a join that
   * merges the rows of its two sides, which bind different names.
   */
  public static void addBindings(final Result source, final ResultInternal target) {
    if (source.getClass() == ResultInternal.class) {
      final ResultInternal row = (ResultInternal) source;
      if (row.content != null && !row.content.isEmpty()) {
        addPlainBindings(row, target);
        return;
      }
    }
    for (final String name : source.getPropertyNames())
      target.setProperty(name, source.getProperty(name));
  }

  private static void addPlainBindings(final ResultInternal row, final ResultInternal target) {
    final Set<String> removed = row.tombstones;
    for (final Map.Entry<String, Object> entry : row.content.entrySet()) {
      if (removed != null && removed.contains(entry.getKey()))
        // A removed binding is not a property of the row: getPropertyNames() leaves it out, and so does the copy
        continue;
      target.setProperty(entry.getKey(), toPropertyValue(entry.getValue()));
    }
  }

  public ResultInternal(final Map<String, Object> map) {
    this.content = map;
    this.database = null;
    this.value = null;
  }

  public ResultInternal(final Identifiable indent) {
    final Record record = indent.getRecord();
    this.element = record instanceof Document doc ? doc : null;
    this.database = null;
    this.value = null;
  }

  public ResultInternal(final Database database) {
    // Memory optimization: Use smaller initial capacity (most projections have < 10 fields)
    this.content = new LinkedHashMap<>(8);
    this.database = database;
    this.value = null;
  }

  public ResultInternal(final Object value) {
    this.value = value;
    this.database = null;
  }

  private ResultInternal(final ResultInternal source) {
    this.database = source.database;
    this.value = source.value;
    this.element = source.element;
    this.content = source.content == null ? null : new LinkedHashMap<>(source.content);
    this.temporaryContent = source.temporaryContent == null ? null : new HashMap<>(source.temporaryContent);
    this.metadata = source.metadata == null ? null : new HashMap<>(source.metadata);
    this.tombstones = source.tombstones == null ? null : new HashSet<>(source.tombstones);
    // built once per statement and shared by every row it produces: never written through a row
    this.projectionSourceType = source.projectionSourceType;
    this.projectionSourceColumns = source.projectionSourceColumns;
    this.projectionExcludes = source.projectionExcludes;
  }

  /**
   * A row of its own that answers what this one answers: the same element and value, and its own copy of the properties, the
   * removed properties, the temporary properties and the metadata. A step that hands on rows something else still holds (a
   * variable, the outer row of a {@code $parent.$current} subquery) hands on copies, so a later step that writes on its row (a
   * per-record LET sets metadata) does not change them (issue #14674). Only for a plain row: a subclass may hold more state.
   */
  ResultInternal copyOfRow() {
    return new ResultInternal(this);
  }

  @Override
  public Database getDatabase() {
    return database;
  }

  /**
   * Returns the raw value stored in this Result, if any.
   * This is used when the Result was created to wrap a plain value (like a String)
   * rather than a Document or Map.
   */
  public Object getValue() {
    return value;
  }

  public void setTemporaryProperty(final String name, Object value) {
    if (temporaryContent == null)
      temporaryContent = new HashMap<>();

    if (value instanceof Optional optional)
      value = optional.orElse(null);

    if (value instanceof Result result && result.isElement())
      temporaryContent.put(name, result.getElement().get());
    else
      temporaryContent.put(name, value);
  }

  public Object getTemporaryProperty(final String name) {
    if (name == null || temporaryContent == null)
      return null;
    return temporaryContent.get(name);
  }

  public Set<String> getTemporaryProperties() {
    return temporaryContent == null ? Collections.emptySet() : temporaryContent.keySet();
  }

  public ResultInternal setProperty(final String name, Object value) {
    if (content == null)
      throw new IllegalStateException("Impossible to mutate result set");

    content.put(name, toStoredValue(database, value));

    // Re-setting a previously removed property lifts the tombstone.
    if (tombstones != null)
      tombstones.remove(name);

    return this;
  }

  /**
   * Forgets a binding of a row that has no backing element, as if it had never been set. Unlike {@link #removeProperty}, it leaves no
   * mark of it: a row whose element holds the name shows that value again.
   */
  public void dropBinding(final String name) {
    if (content != null)
      content.remove(name);
  }

  public void removeProperty(final String name) {
    if (content != null)
      content.remove(name);
    // Always record the removal as a tombstone so getProperty does not re-surface the value from the
    // backing element.
    if (tombstones == null)
      tombstones = new HashSet<>();
    tombstones.add(name);
  }

  public <T> T getProperty(final String name) {
    T result;
    if (tombstones != null && tombstones.contains(name))
      result = null;
    else if (content != null && !content.isEmpty())
      // IF CONTENT IS PRESENT SKIP CHECKING FOR ELEMENT (PROJECTIONS USED)
      result = (T) content.get(name);
    else if (element != null && !isExcludedFromElement(name))
      result = (T) element.get(name);
    else
      result = null;

    return (T) toPropertyValue(result);
  }

  /**
   * Unlike the single-argument {@link #getProperty(String)}, this falls back to the element when content
   * lacks the key, so it can answer a name that {@link #getPropertyNames()} does not list. Pairing a
   * {@code getPropertyNames()} loop with this getter therefore reads values for columns nobody announced -
   * the mismatch that made the Postgres wire depend on the pre-#5613 union. Iterate with the single-argument
   * getter, or collect the names from the element too, as {@code PostgresNetworkExecutor} now does.
   */
  public <T> T getProperty(final String name, final Object defaultValue) {
    T result;
    if (tombstones != null && tombstones.contains(name))
      result = (T) defaultValue;
    else if (content != null && content.containsKey(name))
      result = (T) content.get(name);
    else if (element != null && !isExcludedFromElement(name))
      result = (T) element.getIfPresent(name, defaultValue);
    else
      result = (T) defaultValue;

    return (T) toPropertyValue(result);
  }

  /**
   * Records where a column-list projection read its columns from, so {@link #getPropertyType(String)} can answer
   * for them (issue #7638). Both arguments describe the projection as a whole, not this row.
   *
   * @param sourceType    the type of the record the projection read, or null when it read no typed record
   * @param sourceColumns alias to source column name, for the projection items that are plain column references.
   *                      Built once per statement and shared by every row, so it must never be mutated here
   */
  public ResultInternal setProjectionSource(final DocumentType sourceType, final Map<String, String> sourceColumns) {
    this.projectionSourceType = sourceType;
    this.projectionSourceColumns = sourceColumns;
    return this;
  }

  /**
   * Records which aliases the projection that built this row excluded, so {@link #toJSON()} does not seed back a
   * record attribute the statement asked it to drop. See the {@link #projectionExcludes} field javadoc.
   *
   * @param excludes the projection's exclusion set, built once per statement and shared by every row, so it must
   *                 never be mutated here
   */
  public ResultInternal setProjectionExcludes(final Set<String> excludes) {
    this.projectionExcludes = excludes;
    return this;
  }

  /**
   * The aliases the projection that built this row excluded from its backing element, or null when it excluded none.
   * A projection over this row that keeps the same element carries them on (issue #11628), or the element would
   * answer them again. The set is shared by every row of the statement and must not be mutated.
   */
  public Set<String> getProjectionExcludes() {
    return projectionExcludes;
  }

  /**
   * Whether the projection that built this row excluded {@code name}, so the backing element must not answer for it
   * (issue #11628). The content still answers: see the {@link #projectionExcludes} field javadoc.
   */
  private boolean isExcludedFromElement(final String name) {
    return projectionExcludes != null && projectionExcludes.contains(name);
  }

  /**
   * THE PROJECTION IS ASKED FIRST, the backing element second - the same precedence {@link #getProperty(String)}
   * itself applies, and for the same reason. {@code SELECT *, n + 1 AS d} keeps the backing element AND publishes
   * a computed value under {@code d} in {@code content}, so the value this row answers for {@code d} is the
   * computed one; answering with backing column {@code d}'s declared type would describe a value this row does not
   * have. Asking the element first did exactly that (found in review).
   * <p>
   * A KEY PRESENT WITH A NULL VALUE is how the projection says "this alias is mine and it has no source column",
   * which stops the lookup rather than letting it fall through to the element - a different answer from an ABSENT
   * key, "this projection never mentioned this name", which does fall through. The second lookup that tells them
   * apart runs only when the first returned null, so a plain column reference still costs one.
   */
  @Override
  public Type getPropertyType(final String name) {
    if (projectionSourceColumns != null) {
      final String sourceColumn = projectionSourceColumns.get(name);
      if (sourceColumn != null) {
        if (projectionSourceType == null)
          return null;
        final Property property = projectionSourceType.getPolymorphicPropertyIfExists(sourceColumn);
        return property != null ? property.getType() : null;
      }
      if (projectionSourceColumns.containsKey(name))
        return null;
    }

    if (element != null && !isExcludedFromElement(name)) {
      final DocumentType elementType = element.getType();
      final Property declared = elementType != null ? elementType.getPolymorphicPropertyIfExists(name) : null;
      if (declared != null)
        return declared.getType();
    }
    return null;
  }

  /**
   * A column of a row as JSON: a DATE column is epoch days whatever class the database's date implementation gives it
   * ({@code LocalDate}, {@code LocalDateTime}, {@code Date}, {@code Calendar}), as {@code JsonSerializer} writes a DATE column of a
   * record row (issue #13129); anything else is {@link Result#valueToJSON(Object)}. The declared type is asked only for a value
   * that could be a date.
   */
  static Object columnToJSON(final Result row, final String name, final Object val) {
    if (val instanceof Date || val instanceof Calendar || val instanceof Temporal) {
      final Type type = val instanceof LocalDate ? Type.DATE : row.getPropertyType(name);
      if (type == Type.DATE)
        return DateUtils.dateToEpochDays(val);
      // a DATETIME is epoch milliseconds whatever class holds it, as JsonSerializer writes it
      if (type == Type.DATETIME)
        return DateUtils.dateTimeToTimestamp(val, ChronoUnit.MILLIS);
    }
    return row.valueToJSON(val);
  }

  /** The type and the source column of each column of this projection row, or null: see {@link #setProjectionSource}. */
  public DocumentType getProjectionSourceType() {
    return projectionSourceType;
  }

  public Map<String, String> getProjectionSourceColumns() {
    return projectionSourceColumns;
  }

  /**
   * Falls back to the element when content lacks the key, so the same caveat as
   * {@link #getProperty(String, Object)} applies: it can resolve a name {@link #getPropertyNames()} omits.
   */
  @Override
  public Record getElementProperty(final String name) {
    Object result = null;
    if (tombstones != null && tombstones.contains(name))
      result = null;
    else if (content != null && content.containsKey(name))
      result = content.get(name);
    else if (element != null && !isExcludedFromElement(name))
      result = element.get(name);

    if (result instanceof Result result1)
      result = result1.getRecord().orElse(null);

    if (result instanceof RID iD)
      result = iD.getRecord();

    return result instanceof Record r ? r : null;
  }

  /**
   * Returns the input object transformed into a map when the value is a record. it works recursively.
   * This method was originally used in OrientDB because all the record were immutable. With ArcadeDB all the
   * records returned by a query are always immutable, so this method is not called automatically from the `getProperty()`.
   * <p>
   * From v24.5.1 this method is public to allow to be called for retro compatibility with existent code base or porting
   * from OrientDB.
   */
  public static Object wrap(final Object input) {
    if (input instanceof Document document && document.getIdentity() == null && !(input instanceof EmbeddedDocument)) {
      final Document elem = document;
      final ResultInternal result = new ResultInternal(elem.toMap(false));
      if (elem.getTypeName() != null)
        result.setProperty(Property.TYPE_PROPERTY, elem.getTypeName());
      return result;

    } else if (input instanceof List list) {
      return list.stream().map(ResultInternal::wrap).collect(Collectors.toList());
    } else if (input instanceof Set set) {
      return set.stream().map(ResultInternal::wrap).collect(Collectors.toSet());
    } else if (input instanceof Map) {
      final Map result = new HashMap();
      for (final Map.Entry<String, Object> o : ((Map<String, Object>) input).entrySet())
        result.put(o.getKey(), wrap(o.getValue()));
      return result;
    }
    return input;
  }

  public Set<String> getPropertyNames() {
    final Set<String> result = new LinkedHashSet<>();

    // Mirror getProperty()'s precedence: once content is present the element is never consulted, so
    // merging the element's names here would advertise columns that can only ever resolve to null
    // (issue #5613: a Cypher `RETURN n` row carries content {n: vertex} plus the vertex as element,
    // and every declared property of the vertex's type surfaced as an extra null column).
    if (element != null && (content == null || content.isEmpty())) {
      if ((tombstones == null || tombstones.isEmpty()) && projectionExcludes == null)
        result.addAll(element.getPropertyNames());
      else
        for (final String name : element.getPropertyNames())
          if ((tombstones == null || !tombstones.contains(name)) && !isExcludedFromElement(name))
            result.add(name);
    }

    if (content != null)
      result.addAll(content.keySet());
    return result;
  }

  /**
   * Whether a value this row holds itself may still have something to read: a record whose content was not loaded, or a multi-value that
   * produces its elements as it is walked. Answered from the values, without the set of names {@link #getPropertyNames()} builds, so
   * a consumer that loads what a row refers to before it holds it spares that set for every row of plain values. The record a row
   * wraps is not looked at, and a subclass, which may answer its properties its own way, always answers true.
   */
  public boolean mayHoldUnloadedValues() {
    if (getClass() != ResultInternal.class)
      return true;
    if (content != null)
      for (final Object value : content.values())
        if (value instanceof ImmutableDocument document ?
            document.getBuffer() == null :
            (value instanceof Iterator || (value instanceof Iterable && !(value instanceof Collection))))
          return true;
    return false;
  }

  /**
   * {@link #getPropertyNames()}'s answer for one name, without the set it builds (issue #12340). A row with content lists
   * exactly its content keys - the element is not consulted once there is content, and {@link #removeProperty(String)} takes
   * the key out of the content - so the answer is one map look-up. A row that only wraps an element, and a subclass, which may
   * list its names its own way, answer through the name set.
   */
  @Override
  public boolean listsProperty(final String name) {
    if (getClass() == ResultInternal.class && content != null && !content.isEmpty())
      return content.containsKey(name);
    return getPropertyNames().contains(name);
  }

  /**
   * The value of the only property of a row that wraps no record (a sub-query row such as {@code SELECT k FROM U}), or
   * {@code absent} when the row wraps a record or does not hold exactly one property. It answers what
   * {@link #getPropertyNames()} followed by {@link #getProperty(String)} would, without building the name set: an
   * {@code IN (SELECT ...)} reads it for every sub-query row of every outer row (#10186). Without a record the names are
   * exactly the content keys, since {@link #removeProperty(String)} takes the key out of the content too.
   */
  public Object getSingleValue(final Object absent) {
    if (element != null || content == null || content.size() != 1)
      return absent;
    return toPropertyValue(content.values().iterator().next());
  }

  /**
   * Deliberately the union of both stores, so it stays broader than {@link #getPropertyNames()}: for a
   * whole-entity projection this answers {@code true} for a name that is not listed as a column and that
   * {@link #getProperty(String)} resolves to {@code null}. FinalProjectionStep uses it to decide which
   * requested properties to project, not to describe columns, so narrowing it here would change
   * projection selection rather than the reported column list. See the note on {@link #toMap()}.
   * <p>
   * The union leaves out what the row dropped: a removed property, and a column a {@code SELECT *, !name} projection
   * excluded, which the element still holds but the row does not (issue #11628).
   */
  public boolean hasProperty(final String propName) {
    if (tombstones != null && tombstones.contains(propName))
      return false;

    if (element != null && !isExcludedFromElement(propName) && element.has(propName))
      return true;

    return content != null && content.containsKey(propName);
  }

  /**
   * The {@link #hasProperty(String)}-then-{@link #getProperty(String)} answer in one lookup. The precedence is
   * {@link #getProperty(String)}'s: a non-empty content answers, even for a name only the element has - which then reads
   * {@code null}, as a column a {@code SELECT *, !name} projection excluded must - and the element answers otherwise.
   */
  // The reference comparison below is the POINT of it, not an oversight: absentValue is a caller-supplied sentinel,
  // and a stored property can legitimately be equals() to it (e.g. absentValue == ""), so only identity tells
  // "the element does not have it" apart from "the element has it and its value happens to equal the marker".
  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  @Override
  public Object getPropertyIfPresent(final String name, final Object absentValue) {
    if (tombstones != null && tombstones.contains(name))
      return absentValue;

    Object result;
    if (content != null && !content.isEmpty()) {
      result = content.get(name);
      if (result == null && !content.containsKey(name) && (element == null || isExcludedFromElement(name) || !element.has(name)))
        return absentValue;
    } else if (element != null && !isExcludedFromElement(name)) {
      result = element.getIfPresent(name, absentValue);
      if (result == absentValue)
        return absentValue;
    } else
      return absentValue;

    return toPropertyValue(result);
  }

  @Override
  public boolean isElement() {
    return this.element != null;
  }

  /**
   * Whether this row carries nothing at all: no record, no value, no property. The row a SELECT without a target produces for its
   * projection to run on (issue #12537), which a subquery evaluated under it cannot share with anything.
   */
  boolean isBare() {
    return element == null && value == null && (content == null || content.isEmpty()) && (temporaryContent == null
        || temporaryContent.isEmpty());
  }

  /**
   * Flags the record this row wraps as modified, for a mutation that reached INSIDE one of its values instead of
   * going through {@link MutableDocument#set}.
   * <p>
   * A nested {@code UPDATE ... SET m.k = v} / {@code SET l[0] = v} and a nested {@code UPDATE ... REMOVE m.k} all
   * mutate the {@code Map} or {@code List} the record already holds, in place. {@code MutableDocument.dirty} is
   * set by {@code set()} and by nothing else, so the owning record never learns that one of its values changed,
   * and {@code SaveElementStep} - which deliberately skips the save of a record that is not dirty, to avoid a
   * needless MVCC version bump - drops the write on the floor. The statement still reports {@code count: 1} and
   * {@code RETURN AFTER} still shows the new value, because both read the in-memory row that WAS mutated, so
   * nothing tells the caller the write is gone (issues #4730, #8027).
   * <p>
   * This lives here, rather than as a private helper on one statement node, because it is the rule for every
   * statement that mutates a nested container and not for one of them: {@code REMOVE} carried a private copy of
   * it and {@code SET} did not, which is the whole of #8027.
   *
   * @return {@code true} when a mutable record was flagged, {@code false} when this row wraps no record or wraps
   * an immutable one - in which case there was nothing to persist in the first place.
   */
  public boolean markElementDirty() {
    if (element instanceof MutableDocument mutable) {
      mutable.markDirty();
      return true;
    }
    return false;
  }

  /** Whether {@code name} is a column of the row's own content, not a property it reads from its record. */
  boolean hasContentColumn(final String name) {
    return content != null && content.containsKey(name);
  }

  /**
   * Returns {@code true} when this result carries explicitly projected properties (set via
   * {@link #setProperty}), as opposed to being a bare wrapper around the backing {@link #element}.
   * Used by DISTINCT to decide whether the cheap RID-based deduplication is still semantically
   * valid: once a projection has reshaped the row (e.g. excluding {@code @rid}), two different
   * records can map to the same output and must be compared by value instead of by identity.
   * <p>
   * A projection that excluded a column has reshaped the row even when it left nothing in the content
   * ({@code SELECT *, !a, !b, !@rid, !@type} over a type with only {@code a} and {@code b}): answering {@code false}
   * there handed the whole record back through {@link #toJSON()}, excluded columns included (issue #11628).
   */
  public boolean hasProjectedProperties() {
    return (content != null && !content.isEmpty()) || projectionExcludes != null;
  }

  /**
   * Overrides the {@link Result#toJSON()} default, which short-circuits to the backing element whenever the row
   * {@link #isElement()}. That is wrong for a row a projection has reshaped in place, e.g. {@code SELECT *, n+1 AS
   * z} - {@link com.arcadedb.query.sql.parser.Projection#calculateSingle} sets BOTH the element (for the {@code *})
   * and explicit {@code content} entries on the same row, so the record and the row's own content disagree, and the
   * element short-circuit answered the record: a computed alias was dropped, an alias colliding with a real column
   * answered the stored value instead of the computed one, and an excluded column ({@code !col}) leaked back in
   * (issue #7773). {@link #hasProjectedProperties()} is exactly the "has this projection reshaped the row?"
   * question - it is what DISTINCT already asks to decide whether RID-based deduplication is still valid - so the
   * short-circuit is skipped whenever it answers true, falling through to the property loop instead.
   * <p>
   * THE PROPERTY LOOP ALONE IS NOT THE WHOLE ANSWER FOR A ROW THAT STILL CARRIES A RECORD. {@code @cat},
   * {@code @in} and {@code @out} are structural attributes of the record, not properties of it: they are not in
   * {@link #getPropertyNames()} and {@link #getProperty} cannot reach them, so a loop over the row's properties
   * drops them. A plain {@code SELECT *} populates {@code content} as well, so it takes this path too and an edge
   * row came back without the vertices it connects - it could no longer be reconstructed from its own JSON - while
   * {@code SELECT FROM E1}, still on the short-circuit, answered the full form (issue #7895).
   * <p>
   * So the object is SEEDED from the record's structural attributes and the row's properties are written over the
   * seed, which is the shape {@link com.arcadedb.serializer.JsonSerializer#serializeResult} has always produced for
   * an element row - the agreement between the two serializers that #7773 asked for. The seed is attributes only,
   * never the record's properties: a column the projection excluded must stay excluded, which is the other half of
   * #7773.
   */
  @Override
  public JSONObject toJSON() {
    if (isElement() && !hasProjectedProperties())
      return getElement().get().toJSON();

    final JSONObject result = new JSONObject();

    if (element != null)
      putStructuralAttributes(result::put);

    for (final String prop : getPropertyNames())
      result.put(prop, columnToJSON(this, prop, getProperty(prop)));

    return result;
  }

  /**
   * The row's properties seeded, when asked, with the record attributes {@link #toJSON()} seeds - from the same method, so
   * the map and the JSON of one row cannot disagree about which attributes it kept (issue #9964).
   */
  @Override
  public Map<String, Object> toPropertyMap(final boolean includeMetadata) {
    // getPropertyNames() and getProperty() inlined, with their precedence: once content is present the element is never
    // consulted. Walking the store directly spares the name set and the second lookup per name, on a path that runs once per
    // row of an INSERT ... FROM SELECT. A record is read ONCE, whole: ImmutableDocument.get(name) walks the record header from
    // its first byte until it meets the name, so reading it a property at a time cost N+1 passes (issue #10098)
    final boolean fromContent = content != null && !content.isEmpty();
    final Map<String, Object> stored = !fromContent && element != null ? element.toMap(false) : Collections.emptyMap();
    final Map<String, Object> map = new LinkedHashMap<>(
        (fromContent ? content.size() : stored.size()) + (includeMetadata ? 5 : 0));
    if (includeMetadata && element != null)
      putStructuralAttributes(map::put);

    if (fromContent) {
      for (final Map.Entry<String, Object> entry : content.entrySet()) {
        final String name = entry.getKey();
        map.put(name, tombstones != null && tombstones.contains(name) ? null : toPropertyValue(entry.getValue()));
      }
    } else
      for (final Map.Entry<String, Object> entry : stored.entrySet())
        if ((tombstones == null || !tombstones.contains(entry.getKey())) && !isExcludedFromElement(entry.getKey()))
          map.put(entry.getKey(), toPropertyValue(entry.getValue()));
    return map;
  }

  /**
   * Writes the backing record's structural attributes - {@code @cat}, {@code @type}, {@code @rid} and, for an edge,
   * {@code @in} / {@code @out} - into {@code sink}, in the same shape the record's own {@code toJSON(true)} emits
   * them, so a row that reshapes nothing serializes exactly as the record does (issue #7895).
   * <p>
   * The category is read from the instance first and from the schema type second: a {@link DetachedDocument} of a
   * vertex or an edge is neither a {@link Vertex} nor an {@link Edge}, and answering {@code "d"} for it would say
   * the row is a document.
   * <p>
   * An attribute the statement dropped stays dropped, by EITHER of the two ways a row can drop one:
   * {@code removeProperty()}'s {@link #tombstones}, and the {@code SELECT *, !@rid} exclusion the projection
   * records in {@link #projectionExcludes} - which is not a tombstone and has to be asked separately.
   */
  private void putStructuralAttributes(final BiConsumer<String, Object> sink) {
    final DocumentType type = element.getType();
    final boolean isEdge = element instanceof Edge || type instanceof EdgeType;
    final boolean isVertex = !isEdge && (element instanceof Vertex || type instanceof VertexType);

    putStructuralAttribute(sink, Property.CAT_PROPERTY, isEdge ? "e" : isVertex ? "v" : "d");
    final String typeName = element.getTypeName();
    if (typeName != null)
      putStructuralAttribute(sink, Property.TYPE_PROPERTY, typeName);

    final RID rid = element.getIdentity();
    if (rid != null)
      putStructuralAttribute(sink, RID_PROPERTY, rid.toString());

    // Only a real Edge can name its endpoints: a DetachedDocument of an edge type carries none, which is also
    // why JsonSerializer.setMetadata() gives it the category alone.
    if (element instanceof Edge edge) {
      putStructuralAttribute(sink, Property.IN_PROPERTY, edge.getIn());
      putStructuralAttribute(sink, Property.OUT_PROPERTY, edge.getOut());
    }
  }

  private void putStructuralAttribute(final BiConsumer<String, Object> sink, final String name, final Object value) {
    if (tombstones != null && tombstones.contains(name))
      return;
    if (projectionExcludes != null && projectionExcludes.contains(name))
      return;
    sink.accept(name, value);
  }

  public Optional<Document> getElement() {
    return Optional.ofNullable(element);
  }

  @Override
  public Map<String, Object> toMap() {
    // Deliberately element-first, which is the opposite precedence to getProperty()/getPropertyNames().
    // The JSON flattening of a whole-entity projection depends on it: a Cypher `RETURN f` row carries
    // content {f: vertex} plus the vertex as element, and JsonSerializer flattens it through this map.
    // Do not "align" this with getPropertyNames() - that would nest the vertex under its alias and
    // reintroduce the null columns of issue #5613 from the other side.
    if (element == null)
      return content;

    if ((tombstones == null || tombstones.isEmpty()) && projectionExcludes == null)
      return element.toMap();

    // When tombstones or projection exclusions are present, build a merged view: element properties minus both,
    // overlaid with any content overrides (issue #11628 for the exclusions).
    final Map<String, Object> merged = new LinkedHashMap<>(element.toMap());
    if (tombstones != null)
      merged.keySet().removeAll(tombstones);
    if (projectionExcludes != null)
      merged.keySet().removeAll(projectionExcludes);
    if (content != null)
      merged.putAll(content);
    return merged;
  }

  @Override
  public Document toElement() {
    if (isElement())
      return getElement().get();

    return null;
  }

  @Override
  public Optional<RID> getIdentity() {
    if (element != null)
      // a record not saved yet has no identity: @rid read while an INSERT builds it is null, like a row with no record (#11850)
      return Optional.ofNullable(element.getIdentity());

    if (hasProperty(RID_PROPERTY)) {
      final Object rid = getProperty(RID_PROPERTY);
      if (rid == null)
        return Optional.empty();
      if (rid instanceof RID r)
        return Optional.of(r);
      return Optional.of(RID.create(database, rid.toString()));
    }
    return Optional.empty();
  }

  @Override
  public boolean isProjection() {
    return this.element == null;
  }

  @Override
  public Optional<Record> getRecord() {
    return Optional.ofNullable(this.element);
  }

  @Override
  public Object getMetadata(final String key) {
    if (key == null)
      return null;

    return metadata == null ? null : metadata.get(key);
  }

  public void setMetadata(final String key, final Object value) {
    if (key == null)
      return;

    if (metadata == null)
      metadata = new HashMap<>();

    metadata.put(key, value);
  }

  @Override
  public Set<String> getMetadataKeys() {
    return metadata == null ? Collections.emptySet() : metadata.keySet();
  }

  public ResultInternal setElement(final Document element) {
    this.element = element;
    return this;
  }

  /**
   * Points a row that {@link #ResultInternal(Identifiable)} built at {@code identifiable} instead, as that constructor
   * would, so a filtered scan can evaluate its WHERE clause on one row for every record the clause rejects rather than
   * on a new one per record (issue #10655). A row that carries anything besides its element - a property, a removed
   * property, a temporary property, metadata, a value - is left alone and the answer is {@code false}: what was
   * written belongs to the record it was written on, and the caller builds a new row instead.
   */
  boolean rewrapElement(final Identifiable identifiable) {
    if (content != null || temporaryContent != null || metadata != null || tombstones != null || value != null || database != null
        || projectionSourceType != null || projectionSourceColumns != null || projectionExcludes != null)
      return false;
    final Record record = identifiable.getRecord();
    this.element = record instanceof Document doc ? doc : null;
    return true;
  }

  /**
   * Rebinds the row's one binding: the invariant is that the row holds exactly the binding {@code name} and no other state.
   * Then {@code name} is bound to {@code newValue} in place and the answer is {@code true}; otherwise the row is left alone
   * and the answer is {@code false}, so the caller builds a new row.
   * <p>
   * An openCypher scan uses it to evaluate its pushed predicate on one row for every vertex the predicate rejects, rather
   * than on a new row and map per vertex (issue #10818). "No other state" means no other binding, removed property,
   * temporary property, metadata, element or value, on a plain {@link #ResultInternal()} row: whatever was written to the
   * row belongs to the vertex it was written for.
   * <p>
   * Engine-internal: public only because the openCypher operators live in another package.
   */
  public boolean rebindSingleProperty(final String name, final Object newValue) {
    if (getClass() != ResultInternal.class || content == null || content.size() != 1 || !content.containsKey(name)
        || temporaryContent != null || metadata != null || tombstones != null || element != null || value != null || database != null
        || projectionSourceType != null || projectionSourceColumns != null || projectionExcludes != null)
      return false;
    // AN EXISTING KEY OF A LINKEDHASHMAP IS OVERWRITTEN IN PLACE: NO ENTRY IS ALLOCATED
    content.put(name, toStoredValue(null, newValue));
    return true;
  }

  @Override
  public String toString() {
    if (value != null)
      return value.toString();
    else if (element != null) {
      try {
        return element.toJSON(true).toString();
      } catch (final Exception e) {
        return element.toString();
      }
    }
    else if (content != null)
      return "{" + content.entrySet().stream().map(x -> x.getKey() + ": " + x.getValue())
              .collect(Collectors.joining(", ")) + "}";
    return "{}";
  }

  @Override
  public boolean equals(final Object other) {
    if (this == other)
      return true;

    if (!(other instanceof final ResultInternal otherResult))
      return false;

    if (element != null) {
      if (otherResult.getElement().isEmpty())
        return false;
      return element.equals(otherResult.getElement().get());
    } else if (value != null)
      return value.equals(otherResult.value);
    else {
      if (otherResult.getElement().isPresent())
        return false;
      return this.content != null && this.content.equals(otherResult.content);
    }
  }

  @Override
  public int hashCode() {
    if (element != null)
      return element.hashCode();
    else if (content != null)
      return content.hashCode();
    else if (value != null)
      return value.hashCode();
    return super.hashCode();
  }

  public ResultInternal setPropertiesFromMap(final Map<String, Object> stats) {
    content.putAll(stats);
    // Like setProperty(): re-setting a removed property lifts its tombstone
    if (tombstones != null)
      tombstones.removeAll(stats.keySet());
    return this;
  }
}
