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
package com.arcadedb.database;

import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.LocalProperty;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.security.HiddenProperties;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.CollectionUtils;

import java.lang.reflect.Array;
import java.time.Duration;
import java.time.Period;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;

import static com.arcadedb.schema.Property.CAT_PROPERTY;
import static com.arcadedb.schema.Property.RID_PROPERTY;
import static com.arcadedb.schema.Property.TYPE_PROPERTY;

/**
 * Mutable document implementation. Nested objects are not tracked, so if you update any embedded objects, you need
 * to call {@link #save()} to mark the record
 * as dirty in the current transaction.
 *
 * @author Luca Garulli
 */
public class MutableDocument extends BaseDocument implements RecordInternal {
  protected Map<String, Object> map;
  protected boolean             dirty = false;
  // #8610: set by every call that assigns or removes a property (or moves an edge endpoint), never by a write to a vertex
  // edge list, so that a save can tell a property write computed from an earlier read from an edge-list-only change. An
  // in-place change to a container got from this record is not tracked: it changes this record's own, reloaded content
  protected boolean             propertiesAssigned;
  // #11751: the same assignments, counted from the last save() the transaction queued this record with. That save diffs the indexes
  // against the values the record holds then, and the commit writes the record as it is THEN, so what is assigned after it reaches the
  // record and not the indexes unless the commit indexes it: the commit asks this flag which records to look at. Cleared by that save
  // (LocalDatabase.applyUpdate), whereas propertiesAssigned stays set for the whole transaction. A change made in place to a container got
  // from this record assigns nothing, exactly as for propertiesAssigned: it has to be saved
  private   boolean             assignedAfterSave;
  // #8610: built by modify() from content reloaded because a concurrent commit changed it after this transaction read it.
  // Deliberately not reset by a save: an edge-list-only save leaves the read just as stale for a later property write
  private   boolean             basedOnStaleRead;
  // #10955: set when the properties were loaded from stored content that did not fully decode, so the map lacks what could not be
  // read. Saving such a record would rewrite it without that data: the update is refused instead. Null when nothing was lost
  private   String              undecodableContent;
  // THE ID (see HiddenProperties) OF THE SET OF PROPERTIES A READ PRIVILEGE HIDES FROM THE USER THIS RECORD WAS MODIFIED FOR, 0 WHEN NONE
  private   char                hiddenSet;
  private   boolean             writtenWithRulesLifted;

  /** The mask of the record an {@link #unmasked()} copy stands for: used by {@link #toString()} only, so a message never prints it. */
  private   char                printMask;
  // What the running transaction accounts this record for, see TransactionHeap: it means nothing once that transaction ended
  int                           transactionHeap;

  protected MutableDocument(final Database database, final DocumentType type, final RID rid) {
    super(database, type, rid, null);
    // Optimized: initial capacity 16 to handle typical documents (5-20 properties) without resize
    this.map = new LinkedHashMap<>(16);
  }

  protected MutableDocument(final Database database, final DocumentType type, final RID rid, final Binary buffer) {
    super(database, type, rid, buffer);
    buffer.position(buffer.position() + 1); // SKIP RECORD TYPE
  }

  /**
   * Builds a document that can never hold properties, skipping the property map the other constructors allocate
   * eagerly. Used by {@link com.arcadedb.graph.MutableLightEdge}, which is created once per edge on the write path
   * and would otherwise pay for a 16-entry {@link LinkedHashMap} it can never fill. The immutable empty map is a
   * second line of defence: a write that slipped past the overridden mutators fails loudly rather than silently
   * accumulating properties that will never be stored.
   */
  protected MutableDocument(final Database database, final DocumentType type, final RID rid,
                            final boolean withoutProperties) {
    super(database, type, rid, null);
    this.map = withoutProperties ? Collections.emptyMap() : new LinkedHashMap<>(16);
  }

  /**
   * Assigns every entry of {@code other}, with the same rules as {@link #set(Map)}: a name starting with {@code @} is
   * skipped as metadata, except the names the record type gives a meaning to (an edge's {@code @in}/{@code @out}).
   */
  public void merge(final Map<String, Object> other) {
    set(other);
  }

  public boolean isDirty() {
    return dirty;
  }

  /**
   * Whether a property was assigned or removed since this record was last loaded or saved (issue #8610).
   */
  public boolean arePropertiesAssigned() {
    return propertiesAssigned;
  }

  /**
   * Whether the properties were decoded into this instance. Reading a property and changing one both decode them first, so an
   * instance that has not has them exactly as its buffer holds them: a write of it that moved only an edge-list head changes nothing
   * a validation, an index or the serialization of the properties has to look at, and the vertex update leaves them alone.
   */
  public boolean arePropertiesLoaded() {
    return map != null;
  }

  /**
   * Whether a property was assigned or removed since the last {@code save()} that queued this record for its transaction's commit, or
   * since the record was loaded when there was none (issue #11751). Such a change is written by the commit but was not seen by the
   * indexes, which follow the {@code save()}: the commit indexes it.
   */
  boolean isAssignedAfterSave() {
    return assignedAfterSave;
  }

  /**
   * Called by the save that has just brought the indexes to what this record holds (issue #11751).
   */
  void clearAssignedAfterSave() {
    assignedAfterSave = false;
  }

  /**
   * Whether this record was built by {@code modify()} from content reloaded because a concurrent transaction committed
   * a change to it after this transaction read it (issue #8610). Assigning a property then is refused at save as a
   * retryable conflict: the value is presumably computed from the older read.
   */
  public boolean isBasedOnStaleRead() {
    return basedOnStaleRead;
  }

  public void markBasedOnStaleRead() {
    basedOnStaleRead = true;
  }

  /**
   * For a caller that computes the values it assigns from THIS record, i.e. from the content {@code modify()} reloaded,
   * and not from the record it read before (a query engine evaluating its assignments after {@code modify()}): there is
   * no stale read left for the save to refuse.
   */
  public void clearBasedOnStaleRead() {
    basedOnStaleRead = false;
  }

  /**
   * Forces the next save to re-serialize this record even if no property has changed. Used by maintenance commands
   * like `REBUILD TYPE` to apply schema layout changes (e.g. EXTERNAL flag toggles) to existing records on disk.
   */
  public MutableDocument markDirty() {
    dirty = true;
    return this;
  }

  @Override
  public void setBuffer(final Binary buffer) {
    super.setBuffer(buffer);
    dirty = false;
    propertiesAssigned = false;
    assignedAfterSave = false;
    //map = null; // AVOID RESETTING HERE FOR INDEXES THAT CAN LOOKUP UP FOR FIELDS CAUSING AN UNMARSHALLING
  }

  @Override
  public void unsetDirty() {
    //map = null;
    dirty = false;
    propertiesAssigned = false;
    assignedAfterSave = false;
  }

  public MutableDocument fromMap(final Map<String, Object> map) {
    if (hiddenSet != 0) {
      // refused whatever the record holds, so the answer tells nothing about the hidden properties
      for (final String name : map.keySet())
        requireNotHidden(name);
      checkForLazyLoadingProperties();
    }
    final Map<String, Object> kept = hiddenSet != 0 ? this.map : null;
    this.map = new LinkedHashMap<>(map.size());
    // AN EXPLICIT OVERWRITE OF THE WHOLE CONTENT: WHAT COULD NOT BE READ IS REPLACED ON PURPOSE
    this.undecodableContent = null;
    for (final Map.Entry<String, Object> entry : map.entrySet())
      putFromMap(entry.getKey(), entry.getValue());
    // what the user may not read is not theirs to replace: it stays as it is stored
    if (kept != null)
      for (final Map.Entry<String, Object> entry : kept.entrySet())
        if (HiddenProperties.hides(hiddenSet, entry.getKey()))
          this.map.put(entry.getKey(), entry.getValue());

    dirty = true;
    propertiesAssigned = assignedAfterSave = true;
    return this;
  }

  @Override
  public Map<String, Object> propertiesAsMap() {
    checkForLazyLoadingProperties();
    return Collections.unmodifiableMap(visibleMap());
  }

  @Override
  public Map<String, Object> toMap(final boolean includeMetadata) {
    checkForLazyLoadingProperties();
    // LinkedHashMap (not HashMap) so iteration order matches getPropertyNames()/map's own
    // insertion order — SQL methods keys()/values() rely on this to stay index-aligned, and
    // ImmutableDocument.toMap() already gives this ordering guarantee (#6472).
    final Map<String, Object> result = new LinkedHashMap<>(map.size() + (includeMetadata ? 3 : 0));
    result.putAll(visibleMap());
    if (includeMetadata) {
      result.put(CAT_PROPERTY, "d");
      result.put(TYPE_PROPERTY, type.getName());
      if (getIdentity() != null)
        result.put(RID_PROPERTY, getIdentity().toString());
    }
    return result;
  }

  public MutableDocument fromJSON(final JSONObject json) {
    return fromMap(new JsonSerializer(database).json2map(json));
  }

  @Override
  public JSONObject toJSON(final boolean includeMetadata) {
    checkForLazyLoadingProperties();
    final JSONObject result = new JsonSerializer(database).map2json(visibleMap(), type, includeMetadata);
    if (includeMetadata) {
      result.put(CAT_PROPERTY, "d");
      result.put(TYPE_PROPERTY, type.getName());
      if (getIdentity() != null)
        result.put(RID_PROPERTY, getIdentity().toString());
    }
    return result;
  }

  /** The map as the user may see it: the whole one unless a mask hides some of it. */
  private Map<String, Object> visibleMap() {
    if (hiddenSet == 0)
      return map;
    final Map<String, Object> visible = new LinkedHashMap<>(map);
    HiddenProperties.removeFrom(hiddenSet, visible);
    return visible;
  }

  /**
   * Validates the document following the declared constraints defined in schema such as mandatory,
   * notNull, min, max, regexp, etc. If the schema is not defined for the current class or there are
   * not constraints then the validation is ignored.
   *
   * @throws ValidationException if the document breaks some validation constraints defined in the
   *                             schema
   * @see LocalProperty
   */
  public void validate() throws ValidationException {
    if (hiddenSet == 0) {
      DocumentValidator.validate(this);
      return;
    }
    // THE CONSTRAINTS ARE CHECKED ON THE WHOLE CONTENT, NOT ON WHAT THE MASK LEAVES OF IT: the mask is lifted from this very instance
    // for the check, and not replaced by a copy, because the validator reads what only this instance holds - whether it is dirty, the
    // buffer it was read with (READONLY compares with it) and the deferral scope opened for it. The messages still keep the hidden
    // values out, see hidesFromValidationMessage
    final char mask = hiddenSet;
    hiddenSet = 0;
    printMask = mask;
    try {
      DocumentValidator.validate(this);
    } finally {
      hiddenSet = mask;
      printMask = 0;
    }
  }

  @Override
  public boolean has(final String propertyName) {
    checkForLazyLoadingProperties();
    return map.containsKey(propertyName) && (hiddenSet == 0 || !HiddenProperties.hides(hiddenSet, propertyName));
  }

  public Object get(final String propertyName) {
    checkForLazyLoadingProperties();
    if (hiddenSet != 0 && HiddenProperties.hides(hiddenSet, propertyName))
      return null;
    return map.get(propertyName);
  }

  @Override
  public Object getIfPresent(final String propertyName, final Object absentValue) {
    checkForLazyLoadingProperties();
    if (hiddenSet != 0 && HiddenProperties.hides(hiddenSet, propertyName))
      return absentValue;
    final Object value = map.get(propertyName);
    return value != null || map.containsKey(propertyName) ? value : absentValue;
  }

  /**
   * Sets the property value in the document. If the property has been defined in the schema, the value is converted
   * according to the property type.
   */
  public MutableDocument set(final String name, final Object value) {
    checkPropertyName(name);
    checkForLazyLoadingProperties();
    dirty = true;
    propertiesAssigned = assignedAfterSave = true;
    putProperty(name, value);
    return this;
  }

  /**
   * Optimized overload for setting 2 properties - avoids varargs array allocation.
   */
  public MutableDocument set(final String name1, final Object value1, final String name2, final Object value2) {
    checkPropertyName(name1);
    checkPropertyName(name2);
    checkForLazyLoadingProperties();
    dirty = true;
    propertiesAssigned = assignedAfterSave = true;
    putProperty(name1, value1);
    putProperty(name2, value2);
    return this;
  }

  /**
   * Optimized overload for setting 3 properties - avoids varargs array allocation.
   */
  public MutableDocument set(final String name1, final Object value1, final String name2, final Object value2,
                             final String name3, final Object value3) {
    checkPropertyName(name1);
    checkPropertyName(name2);
    checkPropertyName(name3);
    checkForLazyLoadingProperties();
    dirty = true;
    propertiesAssigned = assignedAfterSave = true;
    putProperty(name1, value1);
    putProperty(name2, value2);
    putProperty(name3, value3);
    return this;
  }

  /**
   * Sets the property values in the document. If any properties has been defined in the schema, the value is
   * converted according to the property type.
   *
   * @param properties Array containing pairs of name (String) and value (Object)
   */
  public MutableDocument set(final Object... properties) {
    if (properties == null || properties.length == 0)
      throw new IllegalArgumentException("Empty list of properties");

    if (properties.length % 2 != 0)
      throw new IllegalArgumentException("Properties must be an even pair of key/values");

    for (int p = 0; p < properties.length; p += 2)
      if (properties[p] instanceof String name)
        checkPropertyName(name);
      else
        throw new IllegalArgumentException("Property name at position " + p + " must be a String, found: " + properties[p]);

    checkForLazyLoadingProperties();
    dirty = true;
    propertiesAssigned = assignedAfterSave = true;

    for (int p = 0; p < properties.length; p += 2)
      putProperty((String) properties[p], properties[p + 1]);

    return this;
  }

  /**
   * Creates a new embedded document attached to the current document. If the property name already exists, and it is
   * a collection, then the embedded document
   * is added to the collection. If that collection is immutable (e.g. a {@code List.of()} the caller set), it is replaced
   * by a mutable copy that carries the new element, so a reference the caller kept to the original does not see it.
   * <p>
   * If the property holds no collection (it is absent, or holds a single value such as the embedded document of an
   * earlier call), the new embedded document is stored as the property's single value and replaces whatever was there,
   * WITHOUT an error (issue #8613). That is the case for an undeclared property, and for one declared {@code EMBEDDED}.
   * So calling this twice on the same undeclared property keeps only the second embedded document, and it is also what
   * makes a scratch property usable to build an element that is then moved elsewhere. To keep several embedded
   * documents, declare the property as {@code LIST} (the first call then stores a mutable one-element list and the
   * following ones append), or set a collection first.
   *
   * @param embeddedTypeName Embedded type name
   * @param propertyName     Current document's property name where the embedded document is stored
   * @return MutableEmbeddedDocument instance
   */
  public MutableEmbeddedDocument newEmbeddedDocument(final String embeddedTypeName, final String propertyName) {
    final Object old = get(propertyName);

    final MutableEmbeddedDocument emb = createEmbeddedDocument(embeddedTypeName, propertyName);
    if (old instanceof Collection<?> collection) {
      try {
        ((Collection<EmbeddedDocument>) old).add(emb);
        dirty = true;
        propertiesAssigned = assignedAfterSave = true;
      } catch (final UnsupportedOperationException e) {
        // THE STORED COLLECTION IS IMMUTABLE (E.G. A List.of() THE CALLER SET, WHICH A LIST PROPERTY KEEPS AS-IS BECAUSE
        // IT IS ALREADY A List): REPLACE IT WITH A MUTABLE COPY THAT CARRIES THE NEW ELEMENT (ISSUE #7777). TRY/CATCH
        // RATHER THAN A CHECK UP FRONT BECAUSE THE JDK EXPOSES NO "IS IT MUTABLE" QUERY, AND IT COSTS NOTHING ON THE
        // COMMON PATH WHERE add() SUCCEEDS
        final Collection<Object> copy = old instanceof Set ? new LinkedHashSet<>(collection) : new ArrayList<>(collection);
        copy.add(emb);
        set(propertyName, copy);
      }
    } else
      set(propertyName, emb);

    return emb;
  }

  /**
   * Creates a new embedded document attached to the current document. If the property name already exists, and it is
   * a map, then the embedded document
   * is added to the collection.
   *
   * @param embeddedTypeName Embedded type name
   * @param propertyName     Current document's property name where the embedded document is stored
   * @param mapKey           key for the map to assign the embedded document
   * @return MutableEmbeddedDocument instance
   */
  public MutableEmbeddedDocument newEmbeddedDocument(final String embeddedTypeName, final String propertyName,
                                                     final String mapKey) {
    final Object old = get(propertyName);

    final MutableEmbeddedDocument emb = createEmbeddedDocument(embeddedTypeName, propertyName);

    if (old == null) {
      final Map<String, EmbeddedDocument> embMap = new HashMap<>();
      embMap.put(mapKey, emb);
      set(propertyName, embMap);
    } else if (old instanceof Map)
      putInStoredMap(propertyName, (Map<Object, EmbeddedDocument>) old, mapKey, emb);
    else
      throw new IllegalArgumentException(
          "Property '" + propertyName + "' is '" + old.getClass() + "', but null or Map was expected");

    return emb;
  }

  /**
   * Creates a new embedded document attached to the current document inside a map that must be previously created
   * and set.
   *
   * @param embeddedTypeName Embedded type name
   * @param propertyName     Current document's property name where the embedded document is stored
   * @param propertyMapKey   Key to use when storing the embedded document in the map
   * @return MutableEmbeddedDocument instance
   */
  public MutableEmbeddedDocument newEmbeddedDocument(final String embeddedTypeName, final String propertyName,
                                                     final Object propertyMapKey) {
    final Object old = get(propertyName);

    if (old == null)
      throw new IllegalArgumentException("""
          Cannot store an embedded document in a null map. Create and set the map \
          first""");

    if (old instanceof Collection)
      throw new IllegalArgumentException("Cannot store an embedded document in a map because a collection was found");

    if (!(old instanceof Map))
      throw new IllegalArgumentException(
          "Cannot store an embedded document in a map because another value was found instead of a Map");

    final MutableEmbeddedDocument emb = createEmbeddedDocument(embeddedTypeName, propertyName);
    putInStoredMap(propertyName, (Map<Object, EmbeddedDocument>) old, propertyMapKey, emb);

    return emb;
  }

  /**
   * Creates the embedded document the {@code newEmbeddedDocument()} methods store in {@code propertyName}. A record with no
   * {@link Database} behind it, the remote client's, builds it itself (issue #12190).
   */
  protected MutableEmbeddedDocument createEmbeddedDocument(final String embeddedTypeName, final String propertyName) {
    return database.newEmbeddedDocument(new EmbeddedModifierProperty(this, propertyName), embeddedTypeName);
  }

  /**
   * Adds the embedded document to the map stored in the property, healing a caller-set immutable map the way the
   * collection arm of {@link #newEmbeddedDocument(String, String)} does (issues #7777, #8712).
   */
  private void putInStoredMap(final String propertyName, final Map<Object, EmbeddedDocument> stored, final Object key,
      final EmbeddedDocument emb) {
    try {
      stored.put(key, emb);
      dirty = true;
      propertiesAssigned = assignedAfterSave = true;
    } catch (final UnsupportedOperationException e) {
      // THE STORED MAP IS IMMUTABLE (E.G. A Map.of() THE CALLER SET): REPLACE IT WITH A MUTABLE COPY THAT CARRIES THE
      // NEW ENTRY. TRY/CATCH RATHER THAN A CHECK UP FRONT BECAUSE THE JDK EXPOSES NO "IS IT MUTABLE" QUERY
      final Map<Object, EmbeddedDocument> copy = new LinkedHashMap<>(stored);
      copy.put(key, emb);
      set(propertyName, copy);
    }
  }

  /**
   * Sets the property values in the document from a map. If any properties has been defined in the schema, the value
   * is converted according to the property type.
   *
   * @param properties {@literal Map<String,Object>} containing pairs of name (String) and value (Object)
   */
  public MutableDocument set(final Map<String, Object> properties) {
    if (properties == null || properties.isEmpty())
      return this;

    checkForLazyLoadingProperties();
    dirty = true;
    propertiesAssigned = assignedAfterSave = true;

    for (final Map.Entry<String, Object> entry : properties.entrySet())
      putFromMap(entry.getKey(), entry.getValue());

    return this;
  }

  /**
   * Whether {@code name} is one of the record's metadata names ({@code @rid}, {@code @type}, {@code @cat}, {@code @in},
   * {@code @out}, {@code @props}, {@code @this}) rather than a property name. No reader can return a property stored
   * under such a name - {@code toMap(true)}, {@code toJSON(true)} and every query projection answer the real metadata
   * instead - so no setter stores one (issue #9799). Any other name, {@code @}-prefixed or not, is an ordinary property:
   * {@code `@special`} is a legal key in Cypher as in Neo4j, and reads back like any other.
   */
  public static boolean isReservedName(final String name) {
    return name != null && !name.isEmpty() && name.charAt(0) == '@'
        && (Property.METADATA_PROPERTIES.contains(name) || Property.THIS_PROPERTY.equals(name));
  }

  /**
   * Whether this record type gives a meaning to assigning the reserved {@code name}: an edge re-points itself on
   * {@code @in}/{@code @out}. Every setter consults this, so overriding it together with {@link #setMetadata} is
   * enough to make the behaviour uniform across the positional setters, {@link #set(Map)}, {@link #fromMap} and
   * {@link #merge}.
   */
  protected boolean isAssignableMetadata(final String name) {
    return false;
  }

  /**
   * Applies the assignment of a reserved name {@link #isAssignableMetadata} accepted. The caller has already marked
   * the record dirty.
   */
  protected void setMetadata(final String name, final Object value) {
    throw new IllegalArgumentException("Cannot assign '" + name + "': it is record metadata, not a property");
  }

  /**
   * The positional setters refuse a reserved name the record type does not assign, BEFORE touching the record, so a
   * refused call leaves no partial write behind. Refusing (rather than skipping, as the map-based setters do) is what
   * turns {@code UPDATE ... SET `@type` = ...} into an error instead of a write the statement counts and discards.
   */
  private void checkPropertyName(final String name) {
    if (name == null)
      throw new IllegalArgumentException("Property name cannot be null");
    if (isReservedName(name) && !isAssignableMetadata(name))
      throw new IllegalArgumentException(
          "Cannot set property '" + name + "' on a record of type '" + getTypeName()
              + "': it is record metadata, not a property");
  }

  /**
   * The one place a property assigned by name is stored. Positional names were already validated by
   * {@link #checkPropertyName}, map keys by {@link #putFromMap}.
   */
  private void putProperty(final String name, final Object value) {
    requireNotHidden(name);
    if (isReservedName(name))
      setMetadata(name, value);
    else {
      // the value is converted to the type the property is declared as now (issue #16329)
      useCurrentType();
      // a primitive array nested in a list or a map (what the HTTP params parser leaves at any depth) is stored as the list it
      // stands for, like the same value written as a literal or from Java (issue #10488); a query Result, as the value or nested
      // in it, as the record or the map it stands for, before the schema conversion sees it, so a declared property takes what an
      // undeclared one takes (issue #10737)
      map.put(name, convertValueToSchemaType(name, setTransformValue(Type.toRecordValue(value), name), type));
    }
  }

  /**
   * The map-based setters are fed metadata-bearing maps by design ({@code toMap(true)}, a JSON payload that may carry
   * another system's {@code @class} or {@code @version}), so EVERY {@code @}-prefixed key is skipped as metadata, as it
   * always was, except the ones the record type assigns.
   */
  private void putFromMap(final String name, final Object value) {
    if (name == null)
      throw new IllegalArgumentException("Property name cannot be null");
    if (name.isEmpty() || name.charAt(0) != '@' || isAssignableMetadata(name))
      putProperty(name, value);
  }

  /**
   * A property the mask hides can be neither set nor removed, whether or not the record holds it: accepting a write that leaves the
   * stored value as it is would tell the user whether a guess was right.
   */
  private void requireNotHidden(final String name) {
    if (hiddenSet != 0 && HiddenProperties.hides(hiddenSet, name))
      throw new SecurityException("The current user may not change property '" + getTypeName() + "." + name + "'");
  }

  public Object remove(final String name) {
    requireNotHidden(name);
    checkForLazyLoadingProperties();
    dirty = true;
    propertiesAssigned = assignedAfterSave = true;
    return map.remove(name);
  }

  public MutableDocument save() {
    saveReportingVeto();
    return this;
  }

  public MutableDocument save(final String bucketName) {
    saveReportingVeto(bucketName);
    return this;
  }

  /**
   * Saves the document exactly as {@link #save()} does, but answers whether the engine applied the write, which {@link #save()}
   * throws away. A caller that COUNTS the records it wrote - the integer a protocol or a statement replies - must use this one, or a
   * write a {@code BeforeRecordCreateListener} / {@code BeforeRecordUpdateListener} vetoed is counted as done (issue #9974).
   *
   * @return {@code true} when the record was created or updated (in a transaction: queued for the commit), {@code false} when a
   * before-create or before-update listener vetoed it, or the record was already deleted by this transaction. Every other refusal is
   * thrown, as by {@link #save()}.
   */
  public boolean saveReportingVeto() {
    dirty = true;
    if (rid != null)
      return database.updateRecordReportingVeto(this);
    return database.createRecordReportingVeto(this, null);
  }

  /**
   * {@link #saveReportingVeto()} into a specific bucket, as {@link #save(String)}.
   */
  public boolean saveReportingVeto(final String bucketName) {
    dirty = true;
    if (rid != null) {
      // UPDATE
      if (rid.bucketId != database.getSchema().getBucketByName(bucketName).getFileId())
        throw new IllegalStateException("Cannot update a record in a custom bucket");

      return database.updateRecordReportingVeto(this);
    }
    // CREATE
    return database.createRecordReportingVeto(this, bucketName);
  }

  @Override
  public void setIdentity(final RID rid) {
    this.rid = upgradeRID(rid);
  }

  @Override
  public String toString() {
    final StringBuilder result = new StringBuilder(256);
    if (rid != null)
      result.append(rid);
    if (type != null) {
      result.append('@');
      result.append(type.getName());
    }
    result.append('[');
    if (map == null) {
      result.append('?');
    } else {
      int i = 0;
      for (final Map.Entry<String, Object> entry : map.entrySet()) {
        if (hidesFromValidationMessage(entry.getKey()))
          continue;
        if (i > 0)
          result.append(',');

        result.append(entry.getKey());
        result.append('=');

        final Object v = entry.getValue();
        if (v != null && v.getClass().isArray()) {
          result.append('[');
          result.append(Array.getLength(v));
          result.append(']');
        } else
          appendValue(result, v);
        i++;
      }
    }
    result.append(']');
    return result.toString();
  }

  /**
   * Appends a property value to the text of the record. A record held in a property is a link and is named by its identity,
   * also inside a list, a set or a map, which are written here in the format of the JDK collections because their own
   * {@code toString()} would print the record whole: a record that refers to itself (SET n.z = n, SET n.z = [n]) recursed
   * without end and ended in a StackOverflowError (issue #14031). A record not saved yet has no identity and is named by its
   * type. An embedded document never has one: it is content of its owner and is printed whole.
   */
  private static void appendValue(final StringBuilder result, final Object value) {
    if (value instanceof Document nested) {
      final RID identity = nested.getIdentity();
      if (identity != null)
        result.append(identity);
      else if (nested instanceof EmbeddedDocument)
        result.append(nested);
      else
        result.append("<unsaved ").append(nested.getTypeName()).append('>');
    } else if (value instanceof Collection<?> collection) {
      result.append('[');
      boolean first = true;
      for (final Object element : collection) {
        if (!first)
          result.append(", ");
        first = false;
        if (element == collection)
          result.append("(this Collection)");
        else
          appendValue(result, element);
      }
      result.append(']');
    } else if (value instanceof Map<?, ?> nestedMap) {
      result.append('{');
      boolean first = true;
      for (final Map.Entry<?, ?> entry : nestedMap.entrySet()) {
        if (!first)
          result.append(", ");
        first = false;
        result.append(entry.getKey() == nestedMap ? "(this Map)" : entry.getKey()).append('=');
        if (entry.getValue() == nestedMap)
          result.append("(this Map)");
        else
          appendValue(result, entry.getValue());
      }
      result.append('}');
    } else
      result.append(value);
  }

  /**
   * {@inheritDoc}
   * <p>
   * A copy, not {@code map.keySet()}: see {@link Document#getPropertyNames()} for why the contract has to be a
   * snapshot. {@link LinkedHashSet} rather than {@code Set.copyOf} because the insertion order is part of the
   * contract - {@link #toMap(boolean)} and the SQL {@code keys()}/{@code values()} methods stay index-aligned with
   * it.
   */
  @Override
  public Set<String> getPropertyNames() {
    checkForLazyLoadingProperties();
    final Set<String> names = new LinkedHashSet<>(map.keySet());
    if (hiddenSet != 0)
      names.removeIf(name -> HiddenProperties.hides(hiddenSet, name));
    return Collections.unmodifiableSet(names);
  }

  /**
   * Installs the {@link HiddenProperties} id of the mask of the properties the user this record was read for may not read (0 for
   * none), see {@code ImmutableDocument.setHiddenSet}. The properties stay in the record, which is saved with them, and are hidden
   * from every accessor, so a hidden value is neither returned by a statement that updates the record nor copied by one into a
   * property the user can read. The engine's own consumers of the content (serialization, indexes, validation) read it through
   * {@link #propertiesAsMapForStorage()} and {@link #unmasked()}.
   */
  void setHiddenSet(final char hiddenSet) {
    this.hiddenSet = hiddenSet;
  }

  /**
   * Whether the engine wrote this record, as it sits in the transaction's cache, with the read rules of the bound user lifted (see
   * {@code SecurityHelper.suspendReadPolicy}): a rewrite of something the user may not be allowed to read, which the read path must
   * judge when it serves the record back, where the rules judge a record the user wrote itself when it was written.
   */
  boolean isWrittenWithRulesLifted() {
    return writtenWithRulesLifted;
  }

  void setWrittenWithRulesLifted(final boolean writtenWithRulesLifted) {
    this.writtenWithRulesLifted = writtenWithRulesLifted;
  }

  public boolean hasHiddenProperties() {
    return hiddenSet != 0;
  }

  /** The whole content, hidden properties included: for the engine's own writers, never for a caller on behalf of a user. */
  public Map<String, Object> propertiesAsMapForStorage() {
    checkForLazyLoadingProperties();
    return Collections.unmodifiableMap(map);
  }

  /** {@code propertyName} of the whole content, whatever the mask hides. */
  boolean storedHas(final String propertyName) {
    checkForLazyLoadingProperties();
    return map.containsKey(propertyName);
  }

  /** The value of {@code propertyName} in the whole content, whatever the mask hides. */
  Object storedGet(final String propertyName) {
    checkForLazyLoadingProperties();
    return map.get(propertyName);
  }

  /**
   * This record when no mask hides any of its properties, otherwise a copy that holds the whole content and answers every property:
   * what the engine's own consumers of the content (indexes, validation) are given in place of a masked record.
   */
  public MutableDocument unmasked() {
    if (hiddenSet == 0)
      return this;
    checkForLazyLoadingProperties();
    final MutableDocument copy = newUnmaskedShell();
    copy.map = new LinkedHashMap<>(map);
    copy.printMask = hiddenSet;
    return copy;
  }

  /** True when a mask hides the property from the user this record (or the record an {@link #unmasked()} copy stands for) was read for. */
  boolean hidesFromValidationMessage(final String name) {
    return hiddenSet != 0 && HiddenProperties.hides(hiddenSet, name) || printMask != 0 && HiddenProperties.hides(printMask, name);
  }

  /** An empty record of this kind, with the identity {@link #unmasked()} gives its copy; an edge keeps its endpoints, which key indexes. */
  protected MutableDocument newUnmaskedShell() {
    return new MutableDocument(database, type, rid);
  }

  public MutableDocument modify() {
    return this;
  }

  /**
   * This record as it is now, in an immutable record of the same identity that no later change of this one reaches: for who has to
   * answer the content of this moment while the transaction goes on writing its working copy (issue #16124). The values of the EXTERNAL
   * properties are in it too, not in a record of the paired bucket a later write can rewrite.
   * <p>
   * It is the same record to whoever compares identities, reads its edges or writes to it: {@link #modify()} on it answers the working
   * copy of the transaction, and never builds on this content, which its bucket may never have held. It is neither cached by the
   * transaction nor saved.
   */
  public ImmutableDocument snapshot() {
    final boolean dirtyBefore = dirty;
    final Binary content;
    try {
      if (type instanceof LocalDocumentType localType && localType.hasExternalProperties()) {
        // The buffer names the records of the paired bucket: rendering the decoded properties writes the values instead
        checkForLazyLoadingProperties();
        dirty = true;
      }
      content = database.getSerializer().serializeForRead(database, this).getNotReusable();
    } finally {
      dirty = dirtyBefore;
    }
    content.rewind();
    final ImmutableDocument snapshot = (ImmutableDocument) database.getRecordFactory()
        .newImmutableRecord(database, type, rid, ListenerRewrittenBinary.of(content, null), null);
    snapshot.markNotStoredContent();
    return snapshot;
  }

  @Override
  public void reload() {
    dirty = false;
    // #11751: the content is replaced by what the page holds, which is not what the last save() brought the indexes to when this record
    // is queued for the commit: the commit compares the two
    assignedAfterSave = true;
    map = null;
    undecodableContent = null;
    buffer = null;
    super.reload();
  }

  /**
   * Gives this record back the content a snapshot of it held, in place (issue #10346). A statement that changed the object the
   * transaction queued for its commit, and was taken back, leaves it with content that never reached a page and that nothing can
   * be reloaded from: the object IS the only copy of what the earlier statements did to the record. The snapshot is what
   * {@code serializeForRead} rendered before the statement could change it, installed the way a reload installs the buffer it read.
   *
   * @param snapshot       the content of the record before the statement
   * @param dirtyBefore    whether the record was dirty then
   * @param assignedBefore whether a property had been assigned or removed then
   */
  void restoreContent(final Binary snapshot, final boolean dirtyBefore, final boolean assignedBefore) {
    map = null;
    undecodableContent = null;
    buffer = snapshot;
    parseRecordPrefix(snapshot);
    dirty = dirtyBefore;
    propertiesAssigned = assignedBefore;
    // #11751: the content from before the statement can hold assignments no save brought to the indexes, and which ones is not kept:
    // the commit compares the record with what the indexes hold, which finds nothing to queue when they agree
    assignedAfterSave = true;
  }

  /**
   * Gives a record an earlier statement of the transaction queued for its commit the content it held before a statement that changed it
   * was taken back (issue #10346), and keeps the buffer it was read with. That buffer is the image of the record the transaction
   * started from: it stays frozen until the commit because the write is deferred, and everything that asks "what was this record read
   * as" compares with it - the delete refusing a record changed by a concurrent commit since its read (#12472), the pre-update image
   * the indexes are diffed against, the commit's own checks. Installing the snapshot as the buffer, as {@link #restoreContent} does,
   * made the record look read from a slot that never held that content, and a later delete of it was refused as a conflict with a
   * transaction that does not exist (issue #12747). The properties are decoded from the snapshot here, the record having no
   * buffer to decode them from afterwards.
   * <p>
   * The buffer given back is the one the record held when the snapshot was taken, not the one it holds now: the failed statement may
   * have replaced it (a reload against a slot a concurrent commit has changed since), and that newer image would silently become
   * "what the record was read as". The prefix of the snapshot has the length of the one of the read image (a vertex prefix has a fixed
   * length, the endpoints of an edge never change), so the offset of the properties parsed from it describes both.
   *
   * @param snapshot       the content of the record before the statement
   * @param readBuffer     the buffer the record held when the snapshot was taken, null if it held none
   * @param dirtyBefore    whether the record was dirty then
   * @param assignedBefore whether a property had been assigned or removed then
   * @param assignedAfterSaveBefore whether that had happened since the last save. One that had not is as its save left it, and so are the
   *                                indexes, which the statement gave back: the commit has nothing to compare
   */
  void restoreQueuedContent(final Binary snapshot, final Binary readBuffer, final boolean dirtyBefore, final boolean assignedBefore,
      final boolean assignedAfterSaveBefore) {
    // The prefix (the heads of a vertex, the endpoints of an edge) and the properties are read from the snapshot
    restoreContent(snapshot, dirtyBefore, assignedBefore);
    if (readBuffer == null)
      // A record with no image it was read with: the snapshot is the only content it has
      return;

    try {
      checkForLazyLoadingProperties();
    } catch (final RuntimeException e) {
      // The snapshot stays the buffer: the record keeps the content of the earlier statements, at worst a later delete of it is refused
      // as a conflict. Giving the read image back with no decoded properties would make the next read decode the image from before
      // the transaction and silently drop those changes
      map = null;
      return;
    }
    if (map != null && undecodableContent == null) {
      buffer = readBuffer;
      assignedAfterSave = assignedAfterSaveBefore;
    }
  }

  protected void checkForLazyLoadingProperties() {
    if (this.map == null) {
      if (buffer == null) {
        if (this instanceof EmbeddedDocument)
          return;

        reload();
      }

      // READ THE FIELD ONCE AND WORK ON THE LOCAL, LIKE EVERY OTHER BUFFER DEREFERENCE: A CONCURRENT reload() ON A
      // SHARED RECORD INSTANCE NULLS IT, AND RE-READING IT AFTER THE CHECK IS WHAT MAKES THAT AN NPE
      final Binary content = buffer;
      if (content == null)
        return;

      content.position(propertiesStartingPosition);
      // THE FLAG IS KEPT AS IS WHEN THE MAP IS ALREADY LOADED (SEE THE CHECK ABOVE): IT DESCRIBES THE CONTENT THE MAP CAME FROM
      final String[] damage = new String[1];
      this.map = this.database.getSerializer().deserializePropertiesReportingDamage(this.database, content,
          new EmbeddedModifierObject(this), rid, damage);
      this.undecodableContent = damage[0];
    }
  }

  /**
   * Refuses to write back a record whose stored content did not fully decode (issue #10955): the properties that could not be
   * read are missing from this instance, so saving it would erase them for good, turning a read-time corruption that may be
   * recoverable from the stored bytes into silent data loss.
   * <p>
   * An EXTERNAL value that is gone because a concurrent transaction deleted the record, or removed the value, is no damage: the image
   * this record was read as, from a page the transaction holds, still points to it. The caller can retry that one (issue #15897).
   *
   * @throws SerializationException          naming the record and the property that cannot be decoded
   * @throws ConcurrentModificationException when the committed record is no longer the one that was read
   */
  void checkContentIsComplete() {
    final String damage = undecodableContent;
    if (damage == null)
      return;
    if (isCommittedRecordChanged())
      throw new ConcurrentModificationException("Record " + rid + " was modified by a concurrent transaction after it was read ("
          + damage + "). Please retry the operation");
    throw new SerializationException("Cannot save the record: " + damage
        + ": saving would erase what could not be read. Restore the record from its source or overwrite its whole content");
  }

  /**
   * Whether another transaction deleted this record, or changed it, since it was read. The committed page is asked, not the one the
   * transaction holds, which can be as old as the image. A slot this transaction wrote itself proves nothing about the others.
   */
  private boolean isCommittedRecordChanged() {
    final Binary readImage = getStoredBuffer();
    if (rid == null || readImage == null)
      return false;
    final TransactionContext tx = ((DatabaseInternal) database).getTransactionIfExists();
    if (tx != null && tx.isSlotWrittenInTransaction(rid))
      return false;
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketByIdIfExists(rid.getBucketId());
    if (bucket == null)
      return false;

    final Binary committed;
    try {
      committed = bucket.getRecordFromCommittedPage(rid);
    } catch (final ConcurrentModificationException e) {
      throw e;
    } catch (final RuntimeException e) {
      // THE STORED RECORD CANNOT BE READ EITHER: THAT IS THE DAMAGE THE CALLER REPORTS
      LogManager.instance().log(this, Level.FINE, "Cannot read the committed record %s", e, rid);
      return false;
    }
    if (committed == null)
      return true;
    final int size = committed.size();
    return size != readImage.size() || !readImage.isSameRegionAs(0, committed, 0, size);
  }

  protected Object convertValueToSchemaType(final String name, final Object value, final DocumentType type) {
    if (value == null || value == JSONObject.NULL)
      return null;

    final Property property = type.getPolymorphicPropertyIfExists(name);
    if (property != null) {
      // A TIMESERIES column is converted once, by ColumnDefinition.storableValue at the append, the contract every ingestion
      // surface shares: converting it here first would hand that contract a value already coerced to the declared class
      // (issue #10137)
      if (type instanceof LocalTimeSeriesType tsType && tsType.skipsDocumentConversion(name))
        return value;
      try {
        final Type propType = property.getType();

        // The same mapping the partitioned bucket strategy replays to hash a lookup key the way this write path
        // hashed the stored one (issue #5595), hence the shared helper rather than an inline switch.
        final Class javaImplementation = propType.getJavaImplementation(database);

        // A MAP DESTINED FOR AN EMBEDDED PROPERTY NEVER REACHES HERE: setTransformValue(), WHICH EVERY CALLER RUNS
        // FIRST, HAS ALREADY MATERIALISED IT INTO A MutableEmbeddedDocument (OR REFUSED IT), SO THE TYPE RESOLUTION
        // AND THE "ofType" CONSTRAINT LIVE IN ONE PLACE RATHER THAN IN TWO THAT COULD ONLY EVER DISAGREE (#6819).
        return Type.convert(database, value, javaImplementation, property);
      } catch (final Exception e) {
        throw new IllegalArgumentException(
            "Cannot convert type '" + value.getClass() + "' to '" + property.getType().name() + "' found in property " +
                "'" + name
                + "'", e);
      }
    }

    // An undeclared property stores a java.time.Duration or Period as the CypherDuration a declared DURATION property converts it
    // to (issue #13935): converting it here, where the declared one is converted, keeps the record and the keys of an index on the
    // property (a STRING key is the text of the value) what is stored, instead of "P12M" indexed for a record that reads "P1Y"
    if (value instanceof Duration || value instanceof Period)
      return Type.convert(database, value, CypherDuration.class);

    return value;
  }

  /**
   * The value an element written in place into the {@code LIST OF} or {@code MAP OF} property {@code name} (SQL
   * {@code SET l[0] = v}, {@code SET m.k = v}) is stored as. That write lands in the collection the record already holds and never
   * reaches {@link #set}, so the element is converted here, through the same path as an element of a whole-value write: a
   * LIST OF DATE element at its precision, a number widened or narrowed to the declared one, a map into an embedded document of the
   * declared type (issue #14979). Only the written element is converted, never the rest of the collection.
   */
  public Object convertCollectionElement(final String name, final Object element) {
    useCurrentType();
    final Property property = type != null ? type.getPolymorphicPropertyIfExists(name) : null;
    if (element == null || property == null || property.getOfType() == null)
      return element;

    if (property.getType() == Type.LIST) {
      final List<Object> wrapper = new ArrayList<>(1);
      wrapper.add(Type.toRecordValue(element));
      return ((List<?>) convertValueToSchemaType(name, setTransformValue(wrapper, name), type)).getFirst();
    }
    if (property.getType() == Type.MAP) {
      // the key is a placeholder: only the value is converted, and "" cannot be read as the map's own "@type" entry
      final Map<String, Object> wrapper = new LinkedHashMap<>(1);
      wrapper.put("", Type.toRecordValue(element));
      return ((Map<?, ?>) convertValueToSchemaType(name, setTransformValue(wrapper, name), type)).get("");
    }
    return element;
  }

  private Object setTransformValue(final Object value, final String propertyName) {
    if (value instanceof EmbeddedDocument document) {
      if (fromAnotherDatabase(document)) {
        // SET DIRTY TO FORCE RE-MARSHALL. IF THE RECORD COMES FROM ANOTHER DATABASE WITHOUT A FULL RE-MARSHALL, IT
        // WILL HAVE THE DICTIONARY IDS OF THE OTHER DATABASE
        ((BaseDocument) value).buffer.rewind();
        final MutableDocument newRecord = (MutableDocument) database.getRecordFactory()
            .newMutableRecord(database, document.getType(), null, ((BaseDocument) value).buffer,
                new EmbeddedModifierProperty(this, propertyName));
        newRecord.buffer = null;
        newRecord.map = new LinkedHashMap<>();
        newRecord.dirty = true;
        newRecord.set(((BaseDocument) value).propertiesAsMap());
        return newRecord;
      }
    } else if (value instanceof List) {
      final List<Object> list = (List<Object>) value;
      for (int i = 0; i < list.size(); i++) {
        final Object v = list.get(i);
        if (v instanceof Document document && fromAnotherDatabase(document)) {
          ((BaseDocument) v).buffer.rewind();
          final MutableDocument newRecord = (MutableDocument) database.getRecordFactory()
              .newMutableRecord(database, ((EmbeddedDocument) v).getType(), null, ((BaseDocument) v).buffer,
                  new EmbeddedModifierProperty(this, propertyName));
          newRecord.buffer = null;
          newRecord.map = new LinkedHashMap<>();
          newRecord.dirty = true;
          newRecord.set(((BaseDocument) v).toMap());
          list.set(i, newRecord);
        }
      }
      return materialiseListElements(list, propertyName);
    } else if (value instanceof Map) {
      final Map<String, Object> map = (Map<String, Object>) value;
      for (final Map.Entry<String, Object> entry : map.entrySet()) {
        final Object v = entry.getValue();
        if (v instanceof Document document && fromAnotherDatabase(document)) {
          ((BaseDocument) v).buffer.rewind();
          final MutableDocument newRecord = (MutableDocument) database.getRecordFactory()
              .newMutableRecord(database, ((EmbeddedDocument) v).getType(), null, ((BaseDocument) v).buffer,
                  new EmbeddedModifierProperty(this, propertyName));
          newRecord.buffer = null;
          newRecord.map = new LinkedHashMap<>();
          newRecord.dirty = true;
          newRecord.set(((BaseDocument) v).toMap());
          map.put(entry.getKey(), newRecord);
        }
      }

      return transformMapToEmbedded(materialiseMapValues(map, propertyName), propertyName);
    }
    return value;
  }

  /**
   * Whether {@code document} was read from another database than this record's, so it has to be re-marshalled with the dictionary
   * of this one. A record with no {@link Database} behind it, the remote client's, holds no dictionary ids (issue #12190).
   */
  private boolean fromAnotherDatabase(final Document document) {
    return database != null && !document.getDatabase().getName().equals(database.getName());
  }

  /**
   * For a {@code LIST OF <document type>} or {@code MAP OF <document type>} property, the declared document type name;
   * null for any other property, including one whose {@code ofType} is a scalar type (#9111).
   */
  private String documentTypeOfCollectionElements(final String propertyName) {
    if (database == null || type == null)
      return null;

    final Property property = type.getPolymorphicPropertyIfExists(propertyName);
    if (property == null || (property.getType() != Type.LIST && property.getType() != Type.MAP))
      return null;

    final String ofType = property.getOfType();
    return ofType == null || Type.getTypeByName(ofType) != null ? null : ofType;
  }

  /**
   * Turns the plain map elements of a {@code LIST OF <document type>} into embedded documents of the declared type,
   * honouring an explicit {@code "@type"} entry, exactly as {@link #transformMapToEmbedded} does for
   * {@code EMBEDDED OF <type>} (#9111). Elements that are not maps are left for the validator, which refuses them.
   *
   * @return the list itself when nothing had to change, otherwise a copy (the caller's list may be immutable)
   */
  @SuppressWarnings("unchecked")
  private List<Object> materialiseListElements(final List<Object> list, final String propertyName) {
    final String ofType = list.isEmpty() ? null : documentTypeOfCollectionElements(propertyName);
    if (ofType == null)
      return list;

    List<Object> result = list;
    boolean copied = false;
    for (int i = 0; i < list.size(); i++)
      if (list.get(i) instanceof Map<?, ?> element) {
        if (!copied) {
          result = new ArrayList<>(list);
          copied = true;
        }
        result.set(i, mapToEmbedded((Map<String, Object>) element, propertyName, ofType));
      }
    return result;
  }

  /**
   * Same as {@link #materialiseListElements} for the values of a {@code MAP OF <document type>}.
   */
  @SuppressWarnings("unchecked")
  private <K> Map<K, Object> materialiseMapValues(final Map<K, Object> map, final String propertyName) {
    final String ofType = map.isEmpty() ? null : documentTypeOfCollectionElements(propertyName);
    if (ofType == null)
      return map;

    // GENERIC IN THE KEY ON PURPOSE: THE KEYS ARE THE CALLER'S AND ARE NOT ALWAYS STRINGS (A Character IS STORED AS ITS TEXT, #12021),
    // SO THEY MUST NEVER BE READ AS ONE HERE (#12590)
    Map<K, Object> result = map;
    boolean copied = false;
    for (final Map.Entry<K, Object> entry : map.entrySet())
      if (entry.getValue() instanceof Map<?, ?> element) {
        if (!copied) {
          result = new LinkedHashMap<>(map);
          copied = true;
        }
        result.put(entry.getKey(), mapToEmbedded((Map<String, Object>) element, propertyName, ofType));
      }
    return result;
  }

  /**
   * Materialises a plain {@link Map} assigned to a property into a {@link MutableEmbeddedDocument}, resolving the
   * embedded type name from the map's own {@code "@type"} entry or, failing that, from the {@code ofType} the schema
   * declares for the property.
   * <p>
   * The {@code ofType} fallback is issue #6819: the type name used to come from {@code "@type"} exclusively, so
   * {@code set("address", Map.of("city", "Rome"))} on a property declared {@code EMBEDDED OF Address} failed with
   * {@code "Type with name 'null' was not found"} wrapped in a convert error that named neither the missing key nor
   * the declared type - a requirement both undiscoverable and, since the schema already pins the type, redundant.
   * <p>
   * The two sources are <em>not</em> symmetric, and deliberately so:
   * <ul>
   * <li>An explicit {@code "@type"} materialises an embedded document <b>whatever the property is declared as</b>,
   * including a property the schema says nothing about. That is long-standing behaviour and the idiom by which a
   * nested typed object survives a JSON round-trip onto a schemaless type - {@code toMap()}/{@code toJSON()} write
   * the {@code "@type"} back out, and this is what reads it. Narrowing it to declared {@code EMBEDDED} properties
   * would silently store those nested objects as plain maps.</li>
   * <li>The {@code ofType} fallback applies only to a property declared {@code EMBEDDED}, because that is the only
   * declaration that says a map <em>is</em> an embedded document. On a {@code MAP} property {@code ofType} names the
   * type of the values, not of the map, so a map there stays a map.</li>
   * </ul>
   *
   * @param map          the map to convert; also the source of the embedded document's properties
   * @param propertyName the property the map is being assigned to
   *
   * @return the embedded document, or {@code map} itself when neither source names an embedded type
   */
  private Object transformMapToEmbedded(final Map<String, Object> map, final String propertyName) {
    if (database == null)
      // A REMOTE DOCUMENT HAS NO LOCAL DATABASE TO MATERIALISE AN EMBEDDED RECORD IN, AND WANTS NONE: the remote
      // client ships the map as JSON and lets the server do the schema conversion, which is why the three Remote*
      // subclasses override convertValueToSchemaType() to a pass-through
      return map;

    // A MAP THAT CANNOT BE ASKED FOR A STRING KEY (A SORTED MAP OF Character OR Integer KEYS) CANNOT CARRY THE "@type" ENTRY: IT IS A PLAIN
    // MAP, AS THE SAME ENTRIES IN A LinkedHashMap ARE (#12590)
    final Object explicitType = CollectionUtils.getOrNullIfKeyRefused(map, TYPE_PROPERTY);

    final Property property = type != null ? type.getPolymorphicPropertyIfExists(propertyName) : null;
    final boolean embeddedProperty = property != null && property.getType() == Type.EMBEDDED;
    final String ofType = embeddedProperty ? property.getOfType() : null;

    final String embType;
    if (explicitType != null) {
      embType = explicitType.toString();
      requireEmbeddedTypeCompatible(embType, ofType, propertyName);
    } else if (ofType != null)
      embType = ofType;
    else if (embeddedProperty)
      throw new ValidationException(ValidationException.Kind.TYPE, "Cannot determine the type of the embedded document to store in property '"
          + propertyName + "': the map carries no '@type' entry and the property declares no 'ofType'. Either add "
          + "an \"@type\" entry to the map, or declare the embedded type on the property with `ofType`");
    else
      // NEITHER SOURCE NAMES AN EMBEDDED TYPE: THE MAP IS THE VALUE
      return map;

    final MutableEmbeddedDocument embedded = newEmbeddedDocument(embType, propertyName);
    embedded.fromMap(map);
    return embedded;
  }

  private MutableEmbeddedDocument mapToEmbedded(final Map<String, Object> map, final String propertyName, final String ofType) {
    final Object explicitType = CollectionUtils.getOrNullIfKeyRefused(map, TYPE_PROPERTY);
    final String embType = explicitType != null ? explicitType.toString() : ofType;
    requireEmbeddedTypeCompatible(embType, ofType, propertyName);
    // created, not attached: the caller places it in the collection it is building. newEmbeddedDocument() would also add it to
    // the collection the property holds now, which an in-place SET l[0] = {...} writes into too (issue #14979)
    final MutableEmbeddedDocument embedded = createEmbeddedDocument(embType, propertyName);
    embedded.fromMap(map);
    return embedded;
  }

  /**
   * VALIDATES THE SCHEMA CONSTRAINT HERE, WHERE THE PROPERTY NAME IS STILL IN HAND, RATHER THAN LEAVING IT ALL TO
   * DocumentValidator AT SAVE TIME
   */
  private void requireEmbeddedTypeCompatible(final String embType, final String ofType, final String propertyName) {
    if (ofType == null || ofType.equals(embType))
      return;

    final DocumentType embSchemaType = database.getSchema().getType(embType);
    if (!embSchemaType.instanceOf(ofType))
      throw new ValidationException(ValidationException.Kind.TYPE,
          "Embedded type '" + embType + "' is not compatible with the type defined in the schema constraint '" + ofType
              + "' for property '" + propertyName + "'");
  }
}
