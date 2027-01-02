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
package com.arcadedb.mongo;

import com.arcadedb.database.Database;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.DerivedProperties;
import com.arcadedb.schema.DocumentType;
import de.bwaldvogel.mongo.bson.BinData;
import de.bwaldvogel.mongo.bson.BsonJavaScript;
import de.bwaldvogel.mongo.bson.BsonRegularExpression;
import de.bwaldvogel.mongo.bson.BsonTimestamp;
import de.bwaldvogel.mongo.bson.Decimal128;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.bson.LegacyUUID;
import de.bwaldvogel.mongo.bson.MaxKey;
import de.bwaldvogel.mongo.bson.MinKey;
import de.bwaldvogel.mongo.bson.ObjectId;
import de.bwaldvogel.mongo.exception.ErrorCode;
import de.bwaldvogel.mongo.exception.MongoServerError;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/**
 * The keys the unique indexes of a collection are built on (issue #12073). An engine index converts every key to the one type it
 * holds, so a unique index straight on {@code _id} (or on a field of a {@code createIndexes} with {@code unique: true}) made the
 * values 1 and "1", true and "true", or an ObjectId and its hex string the same key. Instead each such index is on a derived
 * property holding the value's BSON type and canonical form as text, written by every write of the record: the
 * engine enforces uniqueness on it, with no locking of its own, and two values collide exactly when mongod's unique index makes
 * them collide. Numbers compare by value whatever their type (1, 1L, 1.0 and NumberDecimal("1.00") are one key), a missing field
 * is a null, a document compares field by field in order.
 * <ul>
 *   <li>the {@code _id} key, {@link #ID_KEY}, is one text: mongod refuses an array {@code _id};</li>
 *   <li>the key of a {@code createIndexes} unique index, {@link #multikeyPropertyOf}, is the LIST of the keys mongod's multikey index
 *   makes of the document, indexed {@code BY ITEM}: one per element of an array (an empty array is mongod's {@code undefined}, an
 *   array inside the array is one value), one per element of an array a path goes through ({@code items.sku}), the cartesian product
 *   with the other fields of a compound index, each key once. Two fields that reach two different arrays are refused, as mongod
 *   refuses to index parallel arrays. So {@code {a: [1, 2]}} then {@code {a: 2}} is refused, {@code {a: [1, 1]}} is accepted;</li>
 *   <li>a unique index of {@code createIndexes} built by 26.12.1 is on {@link #propertyOf}, one text for the whole value, an array
 *   included. It is kept working as it was until the plugin replaces it with the list form ({@code MongoDBCollectionWrapper}), which a
 *   collection whose documents already hold duplicates under the list form cannot get.</li>
 * </ul>
 * The engine writes the keys of a type that has such an index on every create and every update of its records, whatever the protocol
 * or the API that writes them ({@link #keepOnEveryWrite}, issue #12592): the plugin asks for it on every database the server registers.
 * What an earlier release stored through another protocol has no key, or an old one, until the first write of the collection through
 * this plugin ({@code MongoDBCollectionWrapper.reconcileKeys}).
 */
final class MongoKeys {
  static final String PREFIX = "$unique:";
  static final String ID_KEY = PREFIX + "_id";

  /**
   * What starts the name of a list key property: a backslash followed by a star, which the escaping of {@link #propertyOf} never
   * writes, so no field list of the single text form has the name of a list form.
   */
  static final String MULTIKEY_PREFIX = PREFIX + "\\*";

  /** The modifier of the engine index that keys each item of a list. */
  static final String BY_ITEM = " by item";

  /**
   * One entry of a key of a multikey index: the {@code undefined} mongod keys an empty array with, a value of its own that is
   * neither null nor a missing field.
   */
  private static final Object UNDEFINED = new Object();

  /**
   * A unique index of {@code createIndexes} on derived keys: the property its keys are in, the fields they are made of, and whether
   * the property holds the list of the multikey keys or the single text of the form built before.
   */
  record UniqueKey(String property, String[] paths, boolean multikey) {
  }

  /** Which types have keys to keep, for the engine to write them: one instance, so setting it again changes nothing. */
  private static final DerivedProperties.Provider KEYS_OF_TYPES = MongoKeys::keysOf;

  /**
   * The keys of the records of one type: the one of the {@code _id} when the type has its index, and the ones of its {@code
   * createIndexes} unique indexes.
   *
   * @param properties the top-level properties the {@code unique} keys are made of: no other one of a wide record is converted
   */
  record TypeKeys(boolean id, List<UniqueKey> unique, Set<String> properties) implements DerivedProperties {
    @Override
    public void apply(final MutableDocument record) {
      try {
        update(record);
      } catch (final MongoServerError e) {
        // the record cannot have the keys (parallel arrays): an invalid record to whoever writes it, see save() for this plugin
        throw new ValidationException(e.getMessageWithoutErrorCode(), e);
      }
    }

    @Override
    public boolean derives(final String property) {
      return isKeyProperty(property);
    }

    /** Sets the keys the content of the record gives, and tells whether one was not the key it had. */
    boolean update(final MutableDocument record) {
      boolean changed = false;
      if (id)
        changed = record.has("_id") ?
            setKey(record, ID_KEY, key(MongoDBToSqlTranslator.convertIdToMongoDB(record.get("_id")))) :
            record.has(ID_KEY) && record.remove(ID_KEY) != null;
      if (!unique.isEmpty()) {
        final Document bson = MongoDBToSqlTranslator.toMatchDocument(record, properties);
        for (final UniqueKey key : unique)
          changed |= setKey(record, key.property(), key.multikey() ? keys(bson, key.paths()) : key(bson, key.paths()));
      }
      return changed;
    }

    /**
     * Removes the keys that are not the ones the content of the record gives, and tells whether there was one. A key the content cannot
     * have (parallel arrays) is removed too.
     */
    boolean removeWrong(final MutableDocument record) {
      boolean changed = false;
      if (id)
        changed = removeUnless(record, ID_KEY,
            record.has("_id") ? key(MongoDBToSqlTranslator.convertIdToMongoDB(record.get("_id"))) : null);
      if (!unique.isEmpty()) {
        final Document bson = MongoDBToSqlTranslator.toMatchDocument(record, properties);
        for (final UniqueKey key : unique) {
          Object right = null;
          try {
            right = key.multikey() ? keys(bson, key.paths()) : key(bson, key.paths());
          } catch (final MongoServerError e) {
            // no key at all
          }
          changed |= removeUnless(record, key.property(), right);
        }
      }
      return changed;
    }

    /** These keys one by one, for a record that cannot have them all. */
    List<TypeKeys> each() {
      final List<TypeKeys> each = new ArrayList<>(unique.size() + 1);
      if (id)
        each.add(new TypeKeys(true, List.of(), Set.of()));
      for (final UniqueKey key : unique)
        each.add(new TypeKeys(false, List.of(key), properties));
      return each;
    }

    private static boolean removeUnless(final MutableDocument record, final String property, final Object right) {
      final Object key = record.get(property);
      return key != null && !key.equals(right) && record.remove(property) != null;
    }

    private static boolean setKey(final MutableDocument record, final String property, final Object key) {
      if (key.equals(record.get(property)))
        return false;
      record.set(property, key);
      return true;
    }
  }

  private MongoKeys() {
  }

  /**
   * Has the engine write the keys on every create and update of a record of {@code database} (issue #12592), for as long as this
   * instance of the database is open. Costs nothing on a type without an index on derived keys.
   */
  static void keepOnEveryWrite(final Database database) {
    database.getSchema().getEmbedded().setDerivedPropertiesProvider(KEYS_OF_TYPES);
  }

  /**
   * The keys the records of a type hold, {@code null} for none: those of its own indexes and of the ones it inherits, which cover its
   * records too.
   */
  static TypeKeys keysOf(final DocumentType type) {
    boolean id = false;
    List<UniqueKey> unique = null;
    for (final TypeIndex index : type.getAllIndexes(true))
      if (isIdKeyIndex(index))
        id = true;
      else {
        final UniqueKey key = uniqueKeyOf(index);
        if (key != null) {
          if (unique == null)
            unique = new ArrayList<>();
          unique.add(key);
        }
      }
    if (unique == null)
      return id ? new TypeKeys(true, List.of(), Set.of()) : null;

    final Set<String> properties = new HashSet<>();
    for (final UniqueKey key : unique)
      for (final String path : key.paths()) {
        final int dot = path.indexOf('.');
        properties.add(dot < 0 ? path : path.substring(0, dot));
      }
    return new TypeKeys(id, unique, properties);
  }

  /**
   * Saves a record for this plugin: a record that cannot have its keys is refused with mongod's own error, which the engine reports
   * to the other protocols as an invalid record.
   *
   * @return false when a listener vetoed the write
   */
  static boolean save(final MutableDocument record) {
    try {
      return record.saveReportingVeto();
    } catch (final ValidationException e) {
      if (e.getCause() instanceof MongoServerError refused)
        throw refused;
      throw e;
    }
  }

  static boolean isKeyProperty(final String name) {
    return name.startsWith(PREFIX);
  }

  static boolean isMultikeyProperty(final String name) {
    return name.startsWith(MULTIKEY_PREFIX);
  }

  /**
   * A client field may not take the name of a key property: it would stand for the key of another value.
   */
  static void checkNotKey(final String field) {
    if (isKeyProperty(field))
      throw new MongoServerError(ErrorCode.BadValue.getValue(), ErrorCode.BadValue.getName(),
          "The field name prefix '" + PREFIX + "' is reserved");
  }

  /**
   * The name of the single text key property of a field list (the {@code _id} key, and the {@code createIndexes} keys of 26.12.1):
   * the fields joined with commas, a comma or a backslash in a field name escaped
   * with a backslash, so that {@code ["a,b"]} and {@code ["a", "b"]} are two properties and {@link #pathsOf} reads either back.
   */
  static String propertyOf(final String[] paths) {
    final StringBuilder buffer = new StringBuilder(PREFIX);
    for (int i = 0; i < paths.length; i++) {
      if (i > 0)
        buffer.append(',');
      for (int c = 0; c < paths[i].length(); c++) {
        final char ch = paths[i].charAt(c);
        if (ch == ',' || ch == '\\')
          buffer.append('\\');
        buffer.append(ch);
      }
    }
    return buffer.toString();
  }

  /**
   * The name of the list key property of a field list ({@link #MULTIKEY_PREFIX}): escaped as {@link #propertyOf} does, a dot written
   * as a backslash and an underscore, because the engine reads the name of a {@code BY ITEM} property up to its first dot as the list
   * it indexes, and a space escaped with a backslash, so that no name ends with the {@link #BY_ITEM} its index adds.
   */
  static String multikeyPropertyOf(final String[] paths) {
    final StringBuilder buffer = new StringBuilder(MULTIKEY_PREFIX);
    for (int i = 0; i < paths.length; i++) {
      if (i > 0)
        buffer.append(',');
      for (int c = 0; c < paths[i].length(); c++) {
        final char ch = paths[i].charAt(c);
        if (ch == '.')
          buffer.append("\\_");
        else {
          if (ch == ',' || ch == '\\' || ch == ' ')
            buffer.append('\\');
          buffer.append(ch);
        }
      }
    }
    return buffer.toString();
  }

  /** The property of the engine index of a field list: its list key property, keyed by item. */
  static String multikeyIndexPropertyOf(final String[] paths) {
    return multikeyPropertyOf(paths) + BY_ITEM;
  }

  /**
   * The fields of a key property of either form ({@link #propertyOf}, {@link #multikeyPropertyOf}), or of the property of its
   * engine index.
   */
  static String[] pathsOf(final String property) {
    final boolean multikey = isMultikeyProperty(property);
    final int end = property.endsWith(BY_ITEM) && multikey ? property.length() - BY_ITEM.length() : property.length();
    final List<String> paths = new ArrayList<>();
    final StringBuilder path = new StringBuilder();
    for (int c = multikey ? MULTIKEY_PREFIX.length() : PREFIX.length(); c < end; c++) {
      final char ch = property.charAt(c);
      if (ch == '\\' && c + 1 < end) {
        final char escaped = property.charAt(++c);
        path.append(multikey && escaped == '_' ? '.' : escaped);
      } else if (ch == ',') {
        paths.add(path.toString());
        path.setLength(0);
      } else
        path.append(ch);
    }
    paths.add(path.toString());
    return paths.toArray(new String[0]);
  }

  /**
   * The unique indexes on derived keys of a type, but the {@code _id} one.
   */
  static List<UniqueKey> uniquePaths(final DocumentType type) {
    List<UniqueKey> result = null;
    for (final TypeIndex index : type.getAllIndexes(false)) {
      final UniqueKey key = uniqueKeyOf(index);
      if (key != null) {
        if (result == null)
          result = new ArrayList<>();
        result.add(key);
      }
    }
    return result != null ? result : List.of();
  }

  /**
   * The unique key a {@code createIndexes} index is on, {@code null} for any other index (the {@code _id} one included).
   */
  static UniqueKey uniqueKeyOf(final TypeIndex index) {
    final String indexed = keyIndexPropertyOf(index);
    if (indexed == null || ID_KEY.equals(indexed))
      return null;
    if (isMultikeyProperty(indexed)) {
      final String property = indexed.substring(0, indexed.length() - BY_ITEM.length());
      return new UniqueKey(property, pathsOf(property), true);
    }
    return new UniqueKey(indexed, pathsOf(indexed), false);
  }

  /**
   * The property of an index of the plugin on a derived key, {@code null} for any other index. Asked by the write of any protocol, which
   * a concurrent DDL can run next to: an index that is being dropped is none.
   */
  private static String keyIndexPropertyOf(final TypeIndex index) {
    final String property = uniquePropertyOf(index);
    // a list key property is only ever indexed by item: a plain index on one is not the plugin's
    return property != null && isKeyProperty(property) && (!isMultikeyProperty(property) || property.endsWith(BY_ITEM)) ? property : null;
  }

  /**
   * The property of a unique index on one property, {@code null} for any other index. The indexes of a type are walked outside the lock
   * of the schema, next to a concurrent DDL of any protocol: an index that is being dropped is none, and not the failure of the write
   * that looks at it (issue #16071).
   */
  static String uniquePropertyOf(final TypeIndex index) {
    if (!index.isUniqueIfPresent())
      return null;
    final List<String> properties;
    try {
      properties = index.getPropertyNames();
    } catch (final IndexException e) {
      return null;
    }
    return properties.size() == 1 ? properties.getFirst() : null;
  }

  /** The properties of the indexes on derived keys that are on the records of a type, its own and the ones it inherits. */
  static List<String> keyIndexProperties(final DocumentType type) {
    final Set<String> properties = new TreeSet<>();
    for (final TypeIndex index : type.getAllIndexes(true)) {
      final String property = keyIndexPropertyOf(index);
      if (property != null)
        properties.add(property);
    }
    return new ArrayList<>(properties);
  }

  /** Whether {@code properties} has the {@link #keyIndexProperties} of a type: asked by every write command. */
  static boolean areKeyIndexesIn(final DocumentType type, final Collection<?> properties) {
    for (final TypeIndex index : type.getAllIndexes(true)) {
      final String property = keyIndexPropertyOf(index);
      if (property != null && !properties.contains(property))
        return false;
    }
    return true;
  }

  /** Whether the {@code _id} of the records of a type is unique by an index on its key, its own or one it inherits. */
  static boolean isIdKeyIndexed(final DocumentType type) {
    for (final TypeIndex index : type.getAllIndexes(true))
      if (isIdKeyIndex(index))
        return true;
    return false;
  }

  static boolean hasIdKeyIndex(final DocumentType type) {
    return findIdKeyIndex(type) != null;
  }

  static TypeIndex findIdKeyIndex(final DocumentType type) {
    for (final TypeIndex index : type.getAllIndexes(false))
      if (isIdKeyIndex(index))
        return index;
    return null;
  }

  private static boolean isIdKeyIndex(final TypeIndex index) {
    return ID_KEY.equals(keyIndexPropertyOf(index));
  }

  /**
   * The keys mongod's multikey index makes of a document for the fields {@code paths}, each once, in the order they are met: a field
   * whose value is an array gives one key per element (an empty array gives {@code undefined}, an array element is one value), a path
   * that goes through an array gives what each element holds at the rest of the path (null for an element that holds nothing there),
   * a numeric segment on an array takes the element at that position, and the fields of a compound index make the cartesian product.
   * Fields that reach the same array (the {@code a.x} and {@code a.y} of {@code a: [{x, y}]}) take it element by element together;
   * two fields that reach two different arrays are refused, as mongod refuses to index parallel arrays.
   */
  static List<String> keys(final Document document, final String[] paths) {
    final String[][] segments = new String[paths.length][];
    final Object[] current = new Object[paths.length];
    for (int i = 0; i < paths.length; i++) {
      segments[i] = paths[i].split("\\.", -1);
      current[i] = document;
    }
    final Set<String> keys = new LinkedHashSet<>();
    collectKeys(paths, segments, current, new int[paths.length], new boolean[paths.length], keys);
    return new ArrayList<>(keys);
  }

  /**
   * Walks each field not {@code done} from {@code current} at its segment {@code next} to its value or to the first array on its way,
   * then expands that array, one element at a time, into the keys of the document. The arrays given are this call's own.
   */
  private static void collectKeys(final String[] paths, final String[][] segments, final Object[] current, final int[] next,
      final boolean[] done, final Set<String> keys) {
    List<?> array = null;
    int arrayField = -1;
    for (int i = 0; i < current.length; i++) {
      if (done[i])
        continue;
      Object value = current[i];
      int segment = next[i];
      while (segment < segments[i].length) {
        if (value instanceof Document embedded)
          value = embedded.get(segments[i][segment++]);
        else if (value instanceof List<?> list && isPosition(segments[i][segment])) {
          final int position = Integer.parseInt(segments[i][segment++]);
          value = position < list.size() ? list.get(position) : null;
        } else
          break;
      }
      current[i] = value;
      next[i] = segment;
      if (value instanceof List<?> list) {
        if (array == null) {
          array = list;
          arrayField = i;
        } else if (array != list) // NOPMD: identity is the point, two fields that reach the same array expand it together
          throw new MongoServerError(ErrorCode.CannotIndexParallelArrays.getValue(), ErrorCode.CannotIndexParallelArrays.getName(),
              "cannot index parallel arrays [" + paths[i] + "] [" + paths[arrayField] + "]");
      } else {
        // a value the rest of the path cannot go into (a scalar, a missing field) holds nothing there: a null
        if (segment < segments[i].length)
          current[i] = null;
        done[i] = true;
      }
    }

    if (array == null) {
      keys.add(tupleKey(current));
      return;
    }

    // every field left reaches this array
    if (array.isEmpty()) {
      for (int i = 0; i < current.length; i++)
        if (!done[i]) {
          // the array itself is mongod's undefined, a path that goes on through it holds nothing there
          current[i] = next[i] == segments[i].length ? UNDEFINED : null;
          done[i] = true;
        }
      keys.add(tupleKey(current));
      return;
    }

    for (final Object element : array) {
      final Object[] elementCurrent = current.clone();
      final boolean[] elementDone = done.clone();
      for (int i = 0; i < current.length; i++)
        if (!done[i]) {
          if (next[i] == segments[i].length) {
            // an element is the value, an array in the array included: only one level is expanded
            elementCurrent[i] = element;
            elementDone[i] = true;
          } else if (element instanceof Document)
            elementCurrent[i] = element;
          else {
            elementCurrent[i] = null;
            elementDone[i] = true;
          }
        }
      collectKeys(paths, segments, elementCurrent, next.clone(), elementDone, keys);
    }
  }

  private static boolean isPosition(final String segment) {
    if (segment.isEmpty() || segment.length() > 9)
      return false;
    for (int c = 0; c < segment.length(); c++)
      if (segment.charAt(c) < '0' || segment.charAt(c) > '9')
        return false;
    return true;
  }

  /** The key of one combination of values: the value of a single field, the values of a compound index in brackets. */
  private static String tupleKey(final Object[] values) {
    final StringBuilder buffer = new StringBuilder();
    if (values.length == 1)
      append(buffer, values[0]);
    else {
      buffer.append('[');
      for (final Object value : values)
        append(buffer, value);
      buffer.append(']');
    }
    return buffer.toString();
  }

  /**
   * The single text key of the form built by 26.12.1 ({@link #propertyOf}): an array is one value. Kept for a collection whose index
   * of that form could not be replaced with the multikey one, which goes on comparing what it always compared.
   */
  static String key(final Document document, final String[] paths) {
    if (paths.length == 1)
      return key(valueAt(document, paths[0]));
    final StringBuilder buffer = new StringBuilder().append('[');
    for (final String path : paths)
      append(buffer, valueAt(document, path));
    return buffer.append(']').toString();
  }

  static String key(final Object value) {
    final StringBuilder buffer = new StringBuilder();
    append(buffer, value);
    return buffer.toString();
  }

  /**
   * The value at a dotted path through embedded documents, {@code null} for a missing one (a unique index takes a missing field
   * as null). A path that goes through an array reads each of its elements: the value is the list of what they hold, so that
   * {@code items.sku} of two documents with different items is two keys, not the same missing field.
   */
  private static Object valueAt(final Document document, final String path) {
    if (path.indexOf('.') < 0)
      return document.get(path);
    return valueAt(document, path.split("\\."), 0);
  }

  private static Object valueAt(final Object current, final String[] segments, final int index) {
    if (index == segments.length)
      return current;
    if (current instanceof Document embedded)
      return valueAt(embedded.get(segments[index]), segments, index + 1);
    if (current instanceof List<?> list) {
      final List<Object> collected = new ArrayList<>(list.size());
      for (final Object element : list)
        collected.add(valueAt(element, segments, index));
      return collected;
    }
    return null;
  }

  /**
   * One letter for the BSON type, then the value; a string is prefixed with its length, so the text of a document or an array is
   * unambiguous.
   */
  private static void append(final StringBuilder buffer, final Object value) {
    if (value == null)
      buffer.append('z');
    else if (value == UNDEFINED)
      buffer.append('U');
    else if (value instanceof Boolean bool)
      buffer.append('b').append(bool ? '1' : '0');
    else if (value instanceof Number number)
      buffer.append('n').append(numberText(number)).append(';');
    else if (value instanceof String string)
      appendText(buffer.append('s'), string);
    else if (value instanceof ObjectId objectId)
      buffer.append('o').append(objectId.getHexData());
    else if (value instanceof Date date)
      buffer.append('d').append(date.getTime()).append(';');
    else if (value instanceof Instant instant)
      // a BSON date: the decoder and the stored form both read it as an Instant, a client document may hold a Date
      buffer.append('d').append(instant.toEpochMilli()).append(';');
    else if (value instanceof Document document) {
      buffer.append('{');
      for (final Map.Entry<String, Object> entry : document.entrySet()) {
        appendText(buffer, entry.getKey());
        append(buffer, entry.getValue());
      }
      buffer.append('}');
    } else if (value instanceof List<?> list) {
      buffer.append('[');
      for (final Object element : list)
        append(buffer, element);
      buffer.append(']');
    } else if (value instanceof BinData binary)
      buffer.append('x').append(Base64.getEncoder().encodeToString(binary.getData())).append(';');
    else if (value instanceof BsonTimestamp timestamp)
      buffer.append('t').append(timestamp.getValue()).append(';');
    else if (value instanceof MinKey)
      buffer.append('<');
    else if (value instanceof MaxKey)
      buffer.append('>');
    else if (value instanceof BsonJavaScript script)
      appendText(buffer.append('j'), script.getCode());
    else if (value instanceof LegacyUUID uuid)
      buffer.append('l').append(uuid.getUuid()).append(';');
    else if (value instanceof UUID uuid)
      buffer.append('u').append(uuid).append(';');
    else if (value instanceof BsonRegularExpression regex) {
      appendText(buffer.append('r'), regex.getPattern());
      // the options are a set: /a/ix and /a/xi are the same expression
      final char[] options = regex.getOptions() != null ? regex.getOptions().toCharArray() : new char[0];
      Arrays.sort(options);
      appendText(buffer, new String(options));
    } else
      // a type the plugin does not store: its text, which the classes of the BSON library that have none make an object identity
      appendText(buffer.append('?').append(value.getClass().getName()).append(':'), value.toString());
  }

  private static void appendText(final StringBuilder buffer, final String text) {
    buffer.append(text.length()).append(':').append(text);
  }

  /**
   * A number as mongod compares it: by value, whatever its type. NaN equals NaN, -0 equals 0.
   */
  private static String numberText(final Number number) {
    final BigDecimal exact;
    if (number instanceof Double || number instanceof Float) {
      final double value = number.doubleValue();
      if (Double.isNaN(value))
        return "NaN";
      if (Double.isInfinite(value))
        return value > 0 ? "Inf" : "-Inf";
      // the exact value of the double, not its shortest text: 1.0 is the 1 of an int, 0.1 is the double nearest to a tenth
      exact = new BigDecimal(value); // NOPMD: the exact binary value is the point
    } else if (number instanceof Decimal128 decimal) {
      // the combination field of the high word: 11111 is NaN, 11110 an infinity
      final long combination = (decimal.getHigh() >>> 58) & 0x1F;
      if (combination == 0x1F)
        return "NaN";
      if (combination == 0x1E)
        return decimal.getHigh() < 0 ? "-Inf" : "Inf";
      try {
        exact = decimal.toBigDecimal();
      } catch (final ArithmeticException | IllegalArgumentException e) {
        // a negative zero, which BigDecimal has no form for
        return "0";
      }
    } else if (number instanceof BigDecimal decimal)
      exact = decimal;
    else
      exact = BigDecimal.valueOf(number.longValue());
    return exact.signum() == 0 ? "0" : exact.stripTrailingZeros().toString();
  }
}
