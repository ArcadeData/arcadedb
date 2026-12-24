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

import com.arcadedb.database.Identifiable;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.parser.Identifier;
import de.bwaldvogel.mongo.backend.Utils;
import de.bwaldvogel.mongo.bson.BinData;
import de.bwaldvogel.mongo.bson.Bson;
import de.bwaldvogel.mongo.bson.BsonRegularExpression;
import de.bwaldvogel.mongo.bson.Decimal128;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.bson.ObjectId;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

public class MongoDBToSqlTranslator {
  private static final Set<String> FIELD_OPERATORS = Set.of("$in", "$nin", "$eq", "$ne", "$lt", "$lte", "$gt", "$gte", "$exists", "$size");

  // an unmapped class is reported once: see toBsonValue
  private static final AtomicBoolean UNMAPPED_CLASS_WARNED = new AtomicBoolean();

  protected static void buildExpression(final StringBuilder buffer, final Map<String, Object> params, final Document query) {
    int expressionCount = 0;
    for (final Map.Entry<String, Object> entry : query.entrySet()) {
      if (expressionCount++ > 0)
        buffer.append(" AND ");

      final Object key = entry.getKey();
      // a filter on _id takes the stored form of the _id (see MongoBsonValues.idFilter); any other field the one of toBound
      final Object value = "_id".equals(key) ? MongoBsonValues.idFilter(entry.getValue()) : entry.getValue();

      if (key instanceof String string && string.startsWith("$"))
        buildExpression(buffer, params, null, string, value);
      else if (value instanceof Document) {
        buildAnd(buffer, params, key, value);
      } else if (value instanceof List list) {
        if ("$or".equals(key)) {
          buildOr(buffer, params, list);
        } else
          throw new IllegalArgumentException("Invalid operator " + key);
      } else if (value instanceof BsonRegularExpression regex) {
        buildRegex(buffer, params, quoteFieldPath(entry.getKey()), regex.getPattern(), regex.getOptions());
      } else
        buildEquality(buffer, params, quoteFieldPath(entry.getKey()), true, value);
    }
  }

  protected static void buildAnd(final StringBuilder sql, final Map<String, Object> params, final Object key, final Object value) {
    sql.append("(");

    if (value instanceof List) {
      int expressionCount = 0;
      for (final Document o : (List<Document>) value) {
        if (expressionCount++ > 0)
          sql.append(" AND ");

        buildExpression(sql, params, o);
      }
    } else if (value instanceof Document document)
      appendOperators(sql, params, key != null ? quoteFieldPath(key.toString()) : null, document, true);

    sql.append(")");
  }

  /**
   * Appends the operators applied to one field, e.g. {@code {$gt: 1, $lt: 5}}, joined with AND. {@code $regex} and its sibling
   * {@code $options} form ONE condition, so {@code $options} is consumed together with {@code $regex}.
   * <p>
   * A field-scoped {@code $not} is built here, where the field is still known: MongoDB's {@code $not} also matches a document
   * whose field is null or missing, whereas SQL's {@code NOT (field > :p)} is unknown (so the row is dropped) when the field is
   * null. The negation is therefore {@code (field IS NULL OR NOT (...))} for every operator that can be unknown on a null.
   * A multi-operator operand needs the field re-emitted for EACH operator, joined with AND.
   */
  private static void appendOperators(final StringBuilder sql, final Map<String, Object> params, final String field,
      final Document operators, final boolean allowNot) {
    if (field == null)
      throw new IllegalArgumentException("The operators " + operators.keySet() + " need a field to apply to");

    int expressionCount = 0;
    for (final Map.Entry<String, Object> subEntry : operators.entrySet()) {
      final String subKey = subEntry.getKey();
      final Object subValue = subEntry.getValue();

      if ("$options".equals(subKey)) {
        if (!operators.containsKey("$regex"))
          throw new IllegalArgumentException("$options needs a $regex");
        continue;
      }

      if (expressionCount++ > 0)
        sql.append(" AND ");

      if ("$not".equals(subKey)) {
        // real MongoDB does not accept $not nested inside $not; rejecting it here avoids silently falling
        // through to the top-level $not branch with no field in scope, which produces invalid SQL
        if (!allowNot)
          throw new IllegalArgumentException("Nested $not is not supported");

        final Document notOperand = subValue instanceof BsonRegularExpression regex ? regex.toDocument() :
            subValue instanceof Document document ? document : null;
        if (notOperand == null)
          throw new IllegalArgumentException("$not needs a regex or a document");
        if (notOperand.isEmpty())
          throw new IllegalArgumentException("$not requires a non-empty operator expression");

        boolean nullSensitive = false;
        for (final Map.Entry<String, Object> operator : notOperand.entrySet())
          if (!isTwoValued(operator.getKey(), operator.getValue()))
            nullSensitive = true;

        if (nullSensitive)
          sql.append("(").append(field).append(" IS NULL OR ");
        sql.append("NOT (");
        appendOperators(sql, params, field, notOperand, false);
        sql.append(")");
        if (nullSensitive)
          sql.append(")");
      } else if ("$regex".equals(subKey)) {
        if (subValue instanceof BsonRegularExpression regex)
          buildRegex(sql, params, field, regex.getPattern(), regex.getOptions());
        else
          buildRegex(sql, params, field, String.valueOf(subValue),
              operators.get("$options") != null ? operators.get("$options").toString() : null);
      } else
        buildExpression(sql, params, field, subKey, subValue);
    }
  }

  /**
   * @param field the already quoted field reference the operator applies to, or {@code null} for a top-level operator
   *              ({@code $or}, {@code $and}, {@code $not}) which has none
   */
  protected static void buildExpression(final StringBuilder sql, final Map<String, Object> params, final String field,
      final String key, final Object value) {
    // the operators applied to a field are meaningless without one: a clear error instead of malformed SQL
    if (field == null && FIELD_OPERATORS.contains(key))
      throw new IllegalArgumentException("The operator " + key + " needs a field to apply to");

    if ("$in".equals(key)) {
      if (value instanceof Collection<?> collection) {
        // MongoDB's {$in: [.., null]} matches a null or missing field too, which SQL's IN never does (unknown)
        if (containsNull(collection)) {
          final Collection<?> withoutNull = withoutNull(collection);
          sql.append('(');
          appendField(sql, field);
          sql.append(" IS NULL");
          if (!withoutNull.isEmpty()) {
            sql.append(" OR ");
            appendField(sql, field);
            sql.append(" IN ");
            buildCollection(sql, params, withoutNull);
          }
          sql.append(')');
        } else {
          appendField(sql, field);
          sql.append(" IN ");
          buildCollection(sql, params, collection);
        }
      } else
        throw new IllegalArgumentException("Operator $in was expecting a collection");
    } else if ("$nin".equals(key)) {
      if (value instanceof Collection<?> collection) {
        // the exact complement of $in: a null or missing field is NOT in the list unless the list holds null itself
        if (containsNull(collection)) {
          final Collection<?> withoutNull = withoutNull(collection);
          sql.append('(');
          appendField(sql, field);
          sql.append(" IS NOT NULL");
          if (!withoutNull.isEmpty()) {
            sql.append(" AND ");
            appendField(sql, field);
            sql.append(" NOT IN ");
            buildCollection(sql, params, withoutNull);
          }
          sql.append(')');
        } else {
          sql.append('(');
          appendField(sql, field);
          sql.append(" IS NULL OR ");
          appendField(sql, field);
          sql.append(" NOT IN ");
          buildCollection(sql, params, collection);
          sql.append(')');
        }
      } else
        throw new IllegalArgumentException("Operator $nin was expecting a collection");
    } else if ("$eq".equals(key)) {
      buildEquality(sql, params, field, true, value);
    } else if ("$ne".equals(key)) {
      buildEquality(sql, params, field, false, value);
    } else if ("$lt".equals(key)) {
      appendField(sql, field);
      sql.append(" < ");
      buildValue(sql, params, value);
    } else if ("$lte".equals(key)) {
      appendField(sql, field);
      sql.append(" <= ");
      buildValue(sql, params, value);
    } else if ("$gt".equals(key)) {
      appendField(sql, field);
      sql.append(" > ");
      buildValue(sql, params, value);
    } else if ("$gte".equals(key)) {
      appendField(sql, field);
      sql.append(" >= ");
      buildValue(sql, params, value);
    } else if ("$exists".equals(key)) {
      appendField(sql, field);
      sql.append(Utils.isTrue(value) ? " IS DEFINED " : " IS NOT DEFINED ");
    } else if ("$size".equals(key)) {
      appendField(sql, field);
      sql.append(".size() = ");
      buildValue(sql, params, value);
    } else if ("$or".equals(key)) {
      if (!(value instanceof List list) || list.isEmpty())
        throw new IllegalArgumentException("Operator $or requires a non-empty array");
      buildOr(sql, params, list);
    } else if ("$and".equals(key)) {
      if (!(value instanceof List list) || list.isEmpty())
        throw new IllegalArgumentException("Operator $and requires a non-empty array");
      buildAnd(sql, params, key, list);
    } else if ("$not".equals(key)) {
      // Reached only for a top-level "$not" (no preceding field), whose operand is a nested {field: {...}} query
      // fragment - buildExpression(Document) below re-enters buildAnd for it and emits its own field name, so this
      // recursion is self-contained. The field-scoped "$not" is handled by appendOperators, where the field is known.
      sql.append(" NOT ");
      buildExpression(sql, params, (Document) value);
    } else
      throw new IllegalArgumentException("Unknown operator " + key);
  }

  /**
   * Whether the SQL emitted for an operator is never "unknown", so negating it with NOT needs no extra care for a null field:
   * {@code $exists}, the null-aware {@code $ne}/{@code $nin}, an equality with null and an {@code $in} that lists null.
   */
  private static boolean isTwoValued(final String operator, final Object operand) {
    return switch (operator) {
      case "$exists", "$ne", "$nin" -> true;
      case "$eq" -> operand == null;
      case "$in" -> operand instanceof Collection<?> collection && containsNull(collection);
      default -> false;
    };
  }

  private static void appendField(final StringBuilder sql, final String field) {
    if (field != null)
      sql.append(field);
  }

  private static boolean containsNull(final Collection<?> collection) {
    for (final Object element : collection)
      if (element == null)
        return true;
    return false;
  }

  private static Collection<?> withoutNull(final Collection<?> collection) {
    final List<Object> result = new ArrayList<>(collection.size());
    for (final Object element : collection)
      if (element != null)
        result.add(element);
    return result;
  }

  /**
   * Emits a regular-expression match. MongoDB's regex FINDS the pattern anywhere in the string, whereas SQL {@code MATCHES}
   * must match the whole string, so the pattern is surrounded by {@code (?s:.*)} and the options become an inline flag group
   * of their own, which applies to the user's pattern only. The engine's {@code MATCHES} caches the compiled pattern per
   * command and bounds the evaluation time, so a hostile expression cannot pin a thread.
   */
  protected static void buildRegex(final StringBuilder sql, final Map<String, Object> params, final String field,
      final String pattern, final String options) {
    final StringBuilder flags = new StringBuilder("u");
    if (options != null)
      for (int i = 0; i < options.length(); i++) {
        final char flag = options.charAt(i);
        switch (flag) {
        case 'i', 'm', 's', 'x' -> {
          if (flags.indexOf(String.valueOf(flag)) < 0)
            flags.append(flag);
        }
        case 'u' -> {
          // already always on
        }
        default -> throw new IllegalArgumentException("Unknown regular expression option '" + flag + "'");
        }
      }

    // the user's pattern alone must be valid: validating only the wrapped text would accept a pattern that closes the wrapper
    // itself (e.g. "a)|(b") and silently change its meaning
    try {
      Pattern.compile("(?" + flags + ")" + pattern);
    } catch (final PatternSyntaxException e) {
      throw new IllegalArgumentException("Invalid regular expression '" + pattern + "': " + e.getDescription(), e);
    }

    // in comments mode (x, set by the options or inline by the pattern) a trailing "# comment" would swallow the wrapper's
    // closing parenthesis, hence the line break; a pattern that still breaks the wrapper fails to compile here, as a clean error
    // instead of at query time
    final String wrapped = "(?s:.*)(?" + flags + ":" + pattern + (flags.indexOf("x") >= 0 ? "\n" : "") + ")(?s:.*)";
    try {
      Pattern.compile(wrapped);
    } catch (final PatternSyntaxException e) {
      throw new IllegalArgumentException("Invalid regular expression '" + pattern + "': " + e.getDescription(), e);
    }
    appendField(sql, field);
    sql.append(" MATCHES ");
    buildValue(sql, params, wrapped);
  }

  protected static void buildOr(final StringBuilder buffer, final Map<String, Object> params, final List list) {
    buffer.append("(");

    int i = 0;
    for (final Object o : list) {
      if (i++ > 0)
        buffer.append(" OR ");

      if (o instanceof Document document) {
        buildExpression(buffer, params, document);
      }
    }

    buffer.append(")");
  }

  /**
   * Binds the whole collection to a single parameter. The SQL grammar accepts an input parameter between the parentheses of an
   * {@code IN} list, so there is no need to emit one placeholder per element.
   * <p>
   * Each element is normalized the same way a scalar value is in {@link #buildValue}: binding the collection as-is would leave
   * an {@code ObjectId} element comparing as its {@code toString()} rather than the stored hex string, so {@code $in}/{@code
   * $nin} on {@code _id} would never match even though the scalar (equality) case does.
   */
  protected static void buildCollection(final StringBuilder buffer, final Map<String, Object> params, final Collection coll) {
    // avoid the copy on the common case where nothing needs normalizing
    boolean needsConversion = false;
    for (final Object element : coll)
      if (MongoBsonValues.needsConversion(element)) {
        needsConversion = true;
        break;
      }

    Collection<?> normalized = coll;
    if (needsConversion) {
      final List<Object> converted = new ArrayList<>(coll.size());
      for (final Object element : coll)
        converted.add(MongoBsonValues.toBound(element));
      normalized = converted;
    }

    buffer.append('(');
    bindStored(buffer, params, normalized);
    buffer.append(')');
  }

  /**
   * Emits an (in)equality comparison, special-casing a {@code null} operand as {@code IS [NOT] NULL} rather than a
   * bound {@code = null} / {@code <> null} parameter. SQL equality against a bound {@code null} never matches a
   * stored {@code null} (or absent) property, whereas MongoDB's {@code {field: null}} does - it matches a missing
   * field as well as a stored {@code null} - so binding it as an ordinary parameter would silently match nothing.
   * <p>
   * {@code {field: {$ne: null}}} is not the exact negation of that: per MongoDB's own semantics it matches only a
   * field that exists and is not null, excluding a missing field too (rather than including it, the way negating
   * {@code {field: null}} might suggest). {@code IS NOT NULL} matches that: ArcadeDB also evaluates a missing
   * property as {@code null}, so it is excluded here exactly as MongoDB excludes it.
   */
  protected static void buildEquality(final StringBuilder buffer, final Map<String, Object> params, final String field,
      final boolean positive, final Object value) {
    if (field == null)
      throw new IllegalArgumentException("The operator " + (positive ? "$eq" : "$ne") + " needs a field to apply to");

    if (value == null)
      buffer.append(field).append(positive ? " IS NULL" : " IS NOT NULL");
    else if (positive) {
      buffer.append(field).append(" = ");
      buildValue(buffer, params, value);
    } else {
      // MongoDB's $ne matches a document whose field is null or missing; SQL's "<>" is unknown for it, so the row would be lost
      buffer.append('(').append(field).append(" IS NULL OR ").append(field).append(" <> ");
      buildValue(buffer, params, value);
      buffer.append(')');
    }
  }

  /**
   * Binds a value taken off the wire as a named parameter and appends only its placeholder. Nothing the client sent reaches the
   * statement text, so a value can no longer close a quoted literal and append clauses of its own - the injection is
   * unreachable by construction instead of by remembering to escape at each call site. Binding also preserves the value's Java
   * type: spelling it went through {@code String.valueOf}, which renders a {@code Date} as text no SQL parser accepts.
   * <p>
   * The value is bound in the form it is stored in ({@link MongoBsonValues#toBound}): ArcadeDB has no dedicated ObjectId type, so an
   * {@link ObjectId} is bound as the prefixed string a field stores it as, and the bound of a filter on the {@code _id} already
   * carries the stored form of the {@code _id} ({@link MongoBsonValues.Stored}).
   * <p>
   * The parameter name is derived from the map's current size, so names are unique and assigned in the order the values are
   * met. That holds only while the map contains nothing but names this method generated: {@code params} must start empty and
   * carry no caller-supplied entries, otherwise a generated name can collide with one already there and silently overwrite it.
   */
  protected static void buildValue(final StringBuilder buffer, final Map<String, Object> params, final Object value) {
    final String name = "p" + params.size();
    params.put(name, MongoBsonValues.toBound(value));
    buffer.append(':').append(name);
  }

  /**
   * Binds a payload that is already in its stored form (see {@link MongoBsonValues#toStored}) as a named parameter, converting
   * nothing: converting it again would take its type tags for a client-supplied reserved field.
   */
  protected static void bindStored(final StringBuilder buffer, final Map<String, Object> params, final Object value) {
    final String name = "p" + params.size();
    params.put(name, value);
    buffer.append(':').append(name);
  }

  /**
   * Quotes a field reference for embedding in a statement. A MongoDB field name is a dot-separated path, so each segment is quoted
   * on its own: quoting the whole path would turn navigation into a single property whose name contains a dot.
   */
  protected static String quoteFieldPath(final String field) {
    final int dot = field.indexOf('.');
    if (dot < 0)
      return Identifier.quote(field);

    final StringBuilder buffer = new StringBuilder(field.length() + 8);
    int start = 0;
    for (int i = dot; i >= 0; i = field.indexOf('.', start)) {
      if (start > 0)
        buffer.append('.');
      buffer.append(Identifier.quote(field.substring(start, i)));
      start = i + 1;
    }
    return buffer.append('.').append(Identifier.quote(field.substring(start))).toString();
  }

  protected static Document convertDocumentToMongoDB(final com.arcadedb.database.Document doc) {
    return convertMapToMongoDB(doc.toMap(), true);
  }

  protected static Document convertDocumentToMongoDB(final Result doc) {
    return convertMapToMongoDB(doc.toMap(), true);
  }

  /**
   * A BSON field name is DERIVED from a map key, it is not the key: a {@code MAP} property stores and returns its keys with their
   * own class (an Integer, a Long, a Date, a {@code null}), and a BSON document can only name a field by text. The key's text is
   * taken exactly as the shared {@code JSONObject(Map)} constructor takes it, a {@code null} key named {@code "null"}, so the same
   * record reads the same through every protocol (issue #9973).
   *
   * @param document whether the map is the document itself: only its {@code _id} is the one that reads as an ObjectId when it spells
   *                 one (see {@link #convertIdToMongoDB}), an {@code _id} inside an embedded document is a field like any other, a
   *                 String that spells an ObjectId is the String it was written as (issue #12073)
   */
  private static Document convertMapToMongoDB(final Map<?, ?> map, final boolean document) {
    final Document result = new Document();
    for (final Map.Entry<?, ?> entry : map.entrySet()) {
      final String p = String.valueOf(entry.getKey());
      // the record's own metadata is not part of a MongoDB document: a client would see fields it never wrote
      // (the derived keys of the unique indexes are properties of the record, not of an embedded document)
      if (document ? isRecordMetadata(p) : isEngineMetadata(p))
        continue;
      final Object value = entry.getValue();
      result.put(p, document && "_id".equals(p) ? convertIdToMongoDB(value) : toBsonValue(value));
    }
    return result;
  }

  /**
   * A stored record as the filter matcher (and the sort) sees it: every value with its BSON type, the {@code _id} as a client reads
   * it, so that an ObjectId and the String with the same hex are two values (issue #12073).
   */
  static Document toMatchDocument(final Map<String, Object> map, final Set<String> properties) {
    final Document result = new Document();
    for (final Map.Entry<String, Object> entry : map.entrySet()) {
      final String p = entry.getKey();
      // only the properties the filter reads are converted: the rest of a wide record never reaches the matcher
      if (properties.contains(p) && !isRecordMetadata(p))
        result.put(p, "_id".equals(p) ? convertIdToMongoDB(entry.getValue()) : toBsonValue(entry.getValue()));
    }
    return result;
  }

  /**
   * As {@link #toMatchDocument(Map, Set)}, reading only the {@code properties} off the record: the others are not even copied.
   * {@code com.arcadedb.database.Document} is spelled out in full: its simple name is the one of the MongoDB Document imported here.
   */
  static Document toMatchDocument(final com.arcadedb.database.Document record, final Set<String> properties) {
    final Document result = new Document();
    for (final String p : properties)
      if (record.has(p) && !isRecordMetadata(p))
        result.put(p, "_id".equals(p) ? convertIdToMongoDB(record.get(p)) : toBsonValue(record.get(p)));
    return result;
  }

  /**
   * The properties of a record that are not fields of the MongoDB document: the record's own metadata, and the derived keys the
   * unique indexes are built on ({@link MongoKeys}).
   */
  static boolean isRecordMetadata(final String property) {
    return isEngineMetadata(property) || MongoKeys.isKeyProperty(property);
  }

  /**
   * The metadata the engine puts in the map of a record or of an embedded document.
   */
  private static boolean isEngineMetadata(final String property) {
    return "@rid".equals(property) || "@type".equals(property) || "@cat".equals(property);
  }

  /**
   * A stored {@code _id} as the client wrote it. MongoDB allows any BSON value as {@code _id}, not just an ObjectId: an ObjectId is
   * stored as its bare hex string, so only a bare 24-char hex string is decoded as one. A String {@code _id} that reads as such a hex
   * string is stored escaped (see {@link MongoBsonValues#toStored(String, Object)}) and reads back as the String it was (issues
   * #6955, #12073); one stored bare before that still reads back as an ObjectId, the form it always had. Anything else (an integer,
   * any other string, ...) is converted like the value of any field.
   */
  static Object convertIdToMongoDB(final Object value) {
    if (value instanceof String s && isObjectIdHex(s))
      return getObjectId(s);
    return toBsonValue(value);
  }

  static boolean isObjectIdHex(final String s) {
    if (s.length() != 24)
      return false;
    for (int i = 0; i < s.length(); i++)
      if (Character.digit(s.charAt(i), 16) < 0)
        return false;
    return true;
  }

  /**
   * Maps a stored value onto a type the BSON encoder accepts. A temporal property is held as a {@code java.time} value, and
   * the encoder handles exactly one of those, {@link Instant}, rejecting the rest outright and failing the whole response.
   * The engine anchors a stored date to UTC, so the conversion uses the same offset and is exact. The encoder takes no
   * {@code Float}, {@code Short} or {@code Byte}, no primitive array, no record identity and no embedded document either, and
   * the value it rejects closes the connection (issue #12796): each of those is converted to the BSON value that carries it,
   * and any other class to its text. The conversion is total: whatever it answers, the encoder takes.
   * <p>
   * {@code com.arcadedb.database.Document} is spelled out in full: its simple name is the one of the MongoDB Document imported here.
   */
  private static Object toBsonValue(final Object value) {
    // the classes the encoder takes as they are and that nearly every value has: answered before the chain of conversions
    if (value == null || value instanceof Integer || value instanceof Long || value instanceof Double || value instanceof Boolean)
      return value;
    else if (value instanceof String string)
      return MongoBsonValues.isEncodedString(string) ? MongoBsonValues.toBson(value) : value;
    else if (value instanceof Instant)
      return value;
    else if (value instanceof BigDecimal)
      return MongoBsonValues.toBson(value);
    else if (MongoBsonValues.isTagged(value)) {
      final Object bson = MongoBsonValues.toBson(value);
      // a malformed tag stays a plain map and is converted like any other embedded document
      if (bson != value)
        return bson;
      return convertMapToMongoDB((Map<?, ?>) value, false);
    } else if (value instanceof LocalDateTime dateTime)
      return dateTime.toInstant(ZoneOffset.UTC);
    else if (value instanceof LocalDate date)
      return date.atStartOfDay().toInstant(ZoneOffset.UTC);
    else if (value instanceof ZonedDateTime dateTime)
      return dateTime.toInstant();
    else if (value instanceof Date date)
      return date.toInstant();
    else if (value instanceof Calendar calendar)
      // the fifth class a DATE or DATETIME property can be configured to read as
      return calendar.toInstant();
    else if (value instanceof Float number)
      return floatToDouble(number);
    else if (value instanceof Short || value instanceof Byte)
      return ((Number) value).intValue();
    else if (value instanceof BigInteger integer)
      // a number stays a number: the same Decimal128 (or double, beyond its 34 digits) a DECIMAL of that value reads as
      return MongoBsonValues.toBson(new BigDecimal(integer));
    else if (value instanceof com.arcadedb.database.Document embedded && embedded.getIdentity() == null)
      // an embedded document has no identity of its own; its @type and @cat are dropped like the ones of the record
      return convertMapToMongoDB(embedded.toMap(false), false);
    else if (value instanceof Identifiable identifiable)
      return identifiable.getIdentity().toString();
    else if (value instanceof Result row)
      // a row nested in a row (a sub-query in a projection) is a sub-document, as a map is
      return convertMapToMongoDB(row.toMap(), false);
    else if (value instanceof Map<?, ?> map)
      // an embedded document can hold a temporal property of its own
      return convertMapToMongoDB(map, false);
    else if (value instanceof Collection<?> collection) {
      final List<Object> converted = new ArrayList<>(collection.size());
      for (final Object item : collection)
        converted.add(toBsonValue(item));
      return converted;
    } else if (value instanceof byte[] bytes)
      return new BinData(bytes);
    else if (value instanceof float[] array) {
      // the arrays a vector is held in are read directly; the reflective loop below is for the ones nobody stores by the thousand
      final List<Object> converted = new ArrayList<>(array.length);
      for (final float item : array)
        converted.add(floatToDouble(item));
      return converted;
    } else if (value instanceof double[] array) {
      final List<Object> converted = new ArrayList<>(array.length);
      for (final double item : array)
        converted.add(item);
      return converted;
    } else if (value instanceof int[] array) {
      final List<Object> converted = new ArrayList<>(array.length);
      for (final int item : array)
        converted.add(item);
      return converted;
    } else if (value instanceof long[] array) {
      final List<Object> converted = new ArrayList<>(array.length);
      for (final long item : array)
        converted.add(item);
      return converted;
    } else if (value.getClass().isArray()) {
      // short[], boolean[], char[] and any array of objects: each element is converted like a value of its own
      final int length = Array.getLength(value);
      final List<Object> converted = new ArrayList<>(length);
      for (int i = 0; i < length; i++)
        converted.add(toBsonValue(Array.get(value, i)));
      return converted;
    } else if (value instanceof Bson || value instanceof Decimal128 || value instanceof UUID)
      // every other class the encoder takes: ObjectId, BinData, LegacyUUID, a regular expression, a timestamp, MinKey, MaxKey
      // and JavaScript are all a Bson
      return value;

    // the encoder would refuse the value and the refusal closes the connection: its text keeps the record readable. Said once, at
    // WARNING, because the value changes type on the way out and a large result set would otherwise flood the log
    if (UNMAPPED_CLASS_WARNED.compareAndSet(false, true))
      LogManager.instance().log(MongoDBToSqlTranslator.class, Level.WARNING,
          "A value of class %s has no BSON type and is returned to the MongoDB client as its text (further ones are not reported)",
          value.getClass().getName());
    return value.toString();
  }

  /**
   * The double with the decimal text the float is written as, so that {@code 1.1f} reads {@code 1.1} as it does on every other
   * protocol, not the {@code 1.100000023841858} a widening answers.
   */
  private static double floatToDouble(final float value) {
    return Double.parseDouble(Float.toString(value));
  }

  protected static ObjectId getObjectId(final String s) {
    if (!isObjectIdHex(s))
      throw new IllegalArgumentException("'" + s + "' is not a 24-char hex ObjectId");

    final byte[] buffer = new byte[s.length() / 2];
    for (int i = 0; i < s.length(); i += 2) {
      buffer[i / 2] = (byte) ((Character.digit(s.charAt(i), 16) << 4) + Character.digit(s.charAt(i + 1), 16));
    }
    return new ObjectId(buffer);
  }
}
