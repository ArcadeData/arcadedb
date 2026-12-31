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
package com.arcadedb.postgres;

import com.arcadedb.database.Binary;
import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalTime;
import com.arcadedb.query.opencypher.temporal.CypherTime;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for PostgresType enum covering type detection, serialization, and deserialization.
 */
class PostgresTypeTest {

  // ==================== Type Detection Tests ====================

  @Test
  void getTypeForValueNull() {
    assertThat(PostgresType.getTypeForValue(null)).isEqualTo(PostgresType.VARCHAR);
  }

  @Test
  void getTypeForValueFloat() {
    assertThat(PostgresType.getTypeForValue(1.5f)).isEqualTo(PostgresType.REAL);
    assertThat(PostgresType.getTypeForValue(Float.valueOf(2.5f))).isEqualTo(PostgresType.REAL);
  }

  @Test
  void getTypeForValueDouble() {
    assertThat(PostgresType.getTypeForValue(1.5d)).isEqualTo(PostgresType.DOUBLE);
    assertThat(PostgresType.getTypeForValue(Double.valueOf(2.5d))).isEqualTo(PostgresType.DOUBLE);
  }

  @Test
  void getTypeForValueInteger() {
    assertThat(PostgresType.getTypeForValue(42)).isEqualTo(PostgresType.INTEGER);
    assertThat(PostgresType.getTypeForValue(Integer.valueOf(42))).isEqualTo(PostgresType.INTEGER);
  }

  @Test
  void getTypeForValueShort() {
    // Matches getTypeFromArcade(Type.SHORT) (issue #6447): widening to INTEGER made a column's OID depend on
    // whether the result set happened to be empty.
    assertThat(PostgresType.getTypeForValue((short) 10)).isEqualTo(PostgresType.SMALLINT);
    assertThat(PostgresType.getTypeForValue(Short.valueOf((short) 10))).isEqualTo(PostgresType.SMALLINT);
  }

  @Test
  void getTypeForValueByte() {
    // Matches getTypeFromArcade(Type.BYTE) (issue #6447): widening to INTEGER made a column's OID depend on
    // whether the result set happened to be empty.
    assertThat(PostgresType.getTypeForValue((byte) 5)).isEqualTo(PostgresType.SMALLINT);
    assertThat(PostgresType.getTypeForValue(Byte.valueOf((byte) 5))).isEqualTo(PostgresType.SMALLINT);
  }

  @Test
  void getTypeForValueLong() {
    assertThat(PostgresType.getTypeForValue(100L)).isEqualTo(PostgresType.LONG);
    assertThat(PostgresType.getTypeForValue(Long.valueOf(100L))).isEqualTo(PostgresType.LONG);
  }

  @Test
  void getTypeForValueDecimal() {
    // Matches getTypeFromArcade(Type.DECIMAL) (issue #6447): DOUBLE is lossy for arbitrary-precision
    // BigDecimal, and VARCHAR makes a client treat the column as text.
    assertThat(PostgresType.getTypeForValue(new BigDecimal("10.55"))).isEqualTo(PostgresType.NUMERIC);
  }

  @Test
  void getTypeForValueBoolean() {
    assertThat(PostgresType.getTypeForValue(true)).isEqualTo(PostgresType.BOOLEAN);
    assertThat(PostgresType.getTypeForValue(Boolean.FALSE)).isEqualTo(PostgresType.BOOLEAN);
  }

  @Test
  void getTypeForValueString() {
    assertThat(PostgresType.getTypeForValue("hello")).isEqualTo(PostgresType.VARCHAR);
    assertThat(PostgresType.getTypeForValue("")).isEqualTo(PostgresType.VARCHAR);
  }

  @Test
  void getTypeForValueCharacter() {
    assertThat(PostgresType.getTypeForValue('x')).isEqualTo(PostgresType.CHAR);
    assertThat(PostgresType.getTypeForValue(Character.valueOf('y'))).isEqualTo(PostgresType.CHAR);
  }

  @Test
  void getTypeForValueJSONObject() {
    assertThat(PostgresType.getTypeForValue(new JSONObject())).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getTypeForValue(new JSONObject("{\"key\":\"value\"}"))).isEqualTo(PostgresType.JSON);
  }

  @Test
  void getTypeForValueMap() {
    Map<String, Object> map = new HashMap<>();
    map.put("key", "value");
    assertThat(PostgresType.getTypeForValue(map)).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getTypeForValue(new HashMap<>())).isEqualTo(PostgresType.JSON);
  }

  @Test
  void jsonColumnRendersAMapWhoseKeysAreNotStrings() {
    // issue #9805: a MAP property takes an Integer key and a null key, and the constructor of the JSON object cast every key to String
    final Map<Object, Object> map = new LinkedHashMap<>();
    map.put(1, "one");
    map.put(2L, "two");
    map.put(null, "nothing");

    final JSONObject json = new JSONObject(PostgresType.JSON.toText(PostgresType.JSON, map));
    assertThat(json.keySet()).containsExactlyInAnyOrder("1", "2", "null");
    assertThat(json.getString("1")).isEqualTo("one");
    assertThat(json.getString("null")).isEqualTo("nothing");

    // the same map as an element of a json column holding an array
    final JSONArray array = new JSONArray(PostgresType.JSON.toText(PostgresType.JSON, List.of(map)));
    assertThat(array.getJSONObject(0).keySet()).containsExactlyInAnyOrder("1", "2", "null");
  }

  @Test
  void getTypeForValueDate() {
    assertThat(PostgresType.getTypeForValue(new Date())).isEqualTo(PostgresType.DATE);
  }

  @Test
  void getTypeForValueLocalDate() {
    // Matches getTypeFromArcade(Type.DATE) (issue #6447): Type.DATE's runtime representation defaults to
    // LocalDate (GlobalConfiguration.DATE_IMPLEMENTATION), not java.util.Date, so a sampled value from a
    // default-configured database used to fall through every branch here to the generic VARCHAR default.
    assertThat(PostgresType.getTypeForValue(LocalDate.now())).isEqualTo(PostgresType.DATE);
  }

  @Test
  void getTypeForValueLocalDateTime() {
    assertThat(PostgresType.getTypeForValue(LocalDateTime.now())).isEqualTo(PostgresType.TIMESTAMP);
  }

  // ==================== Collection Type Detection Tests ====================

  @Test
  void getTypeForValueCollectionOfIntegers() {
    List<Integer> list = Arrays.asList(1, 2, 3);
    assertThat(PostgresType.getTypeForValue(list)).isEqualTo(PostgresType.ARRAY_INT);
  }

  @Test
  void getTypeForValueCollectionOfLongs() {
    List<Long> list = Arrays.asList(1L, 2L, 3L);
    assertThat(PostgresType.getTypeForValue(list)).isEqualTo(PostgresType.ARRAY_LONG);
  }

  @Test
  void getTypeForValueCollectionOfFloats() {
    List<Float> list = Arrays.asList(1.0f, 2.0f, 3.0f);
    assertThat(PostgresType.getTypeForValue(list)).isEqualTo(PostgresType.ARRAY_REAL);
  }

  @Test
  void getTypeForValueCollectionOfDoubles() {
    List<Double> list = Arrays.asList(1.0d, 2.0d, 3.0d);
    assertThat(PostgresType.getTypeForValue(list)).isEqualTo(PostgresType.ARRAY_DOUBLE);
  }

  @Test
  void getTypeForValueCollectionOfBooleans() {
    List<Boolean> list = Arrays.asList(true, false, true);
    assertThat(PostgresType.getTypeForValue(list)).isEqualTo(PostgresType.ARRAY_BOOLEAN);
  }

  @Test
  void getTypeForValueCollectionOfStrings() {
    List<String> list = Arrays.asList("a", "b", "c");
    assertThat(PostgresType.getTypeForValue(list)).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  @Test
  void getTypeForValueCollectionOfJSONObjects() {
    List<JSONObject> list = Arrays.asList(new JSONObject(), new JSONObject());
    assertThat(PostgresType.getTypeForValue(list)).isEqualTo(PostgresType.JSON);
  }

  @Test
  void getTypeForValueCollectionOfMaps() {
    List<Map<String, Object>> list = Arrays.asList(new HashMap<>(), new HashMap<>());
    assertThat(PostgresType.getTypeForValue(list)).isEqualTo(PostgresType.JSON);
  }

  @Test
  void getTypeForValueEmptyCollection() {
    assertThat(PostgresType.getTypeForValue(new ArrayList<>())).isEqualTo(PostgresType.ARRAY_TEXT);
    assertThat(PostgresType.getTypeForValue(Collections.emptyList())).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  @Test
  void getTypeForValueCollectionWithNullsFirst() {
    List<Object> list = new ArrayList<>();
    list.add(null);
    list.add(42);
    assertThat(PostgresType.getTypeForValue(list)).isEqualTo(PostgresType.ARRAY_INT);
  }

  @Test
  void getTypeForValueSet() {
    Set<Integer> set = new HashSet<>(Arrays.asList(1, 2, 3));
    assertThat(PostgresType.getTypeForValue(set)).isEqualTo(PostgresType.ARRAY_INT);
  }

  // ==================== Iterable Type Detection Tests ====================

  @Test
  void getTypeForValueIterableOfIntegers() {
    Iterable<Integer> iterable = () -> Arrays.asList(1, 2, 3).iterator();
    assertThat(PostgresType.getTypeForValue(iterable)).isEqualTo(PostgresType.ARRAY_INT);
  }

  @Test
  void getTypeForValueIterableEmpty() {
    Iterable<Integer> iterable = Collections::emptyIterator;
    assertThat(PostgresType.getTypeForValue(iterable)).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  @Test
  void getTypeForValueIterableWithNullsFirst() {
    List<Object> source = new ArrayList<>();
    source.add(null);
    source.add(null);
    source.add("text");
    Iterable<Object> iterable = source::iterator;
    assertThat(PostgresType.getTypeForValue(iterable)).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  // ==================== Iterator Type Detection Tests ====================

  @Test
  void getTypeForValueIteratorOfIntegers() {
    Iterator<Integer> iterator = Arrays.asList(1, 2, 3).iterator();
    assertThat(PostgresType.getTypeForValue(iterator)).isEqualTo(PostgresType.ARRAY_INT);
  }

  @Test
  void getTypeForValueIteratorOfStrings() {
    Iterator<String> iterator = Arrays.asList("a", "b", "c").iterator();
    assertThat(PostgresType.getTypeForValue(iterator)).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  @Test
  void getTypeForValueIteratorEmpty() {
    Iterator<Object> iterator = Collections.emptyIterator();
    assertThat(PostgresType.getTypeForValue(iterator)).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  @Test
  void getTypeForValueIteratorWithNullsFirst() {
    List<Object> source = new ArrayList<>();
    source.add(null);
    source.add(100L);
    Iterator<Object> iterator = source.iterator();
    assertThat(PostgresType.getTypeForValue(iterator)).isEqualTo(PostgresType.ARRAY_LONG);
  }

  @Test
  void getTypeForValueIteratorAllNulls() {
    List<Object> source = new ArrayList<>();
    source.add(null);
    source.add(null);
    Iterator<Object> iterator = source.iterator();
    assertThat(PostgresType.getTypeForValue(iterator)).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  // ==================== Primitive Array Type Detection Tests ====================

  @Test
  void getTypeForValueByteArray() {
    // A byte[] is a blob, not an array of one-byte characters (issue #6411).
    assertThat(PostgresType.getTypeForValue(new byte[]{1, 2, 3})).isEqualTo(PostgresType.BYTEA);
  }

  @Test
  void getTypeForValueIntArray() {
    assertThat(PostgresType.getTypeForValue(new int[]{1, 2, 3})).isEqualTo(PostgresType.ARRAY_INT);
  }

  @Test
  void getTypeForValueLongArray() {
    assertThat(PostgresType.getTypeForValue(new long[]{1L, 2L, 3L})).isEqualTo(PostgresType.ARRAY_LONG);
  }

  @Test
  void getTypeForValueDoubleArray() {
    assertThat(PostgresType.getTypeForValue(new double[]{1.0, 2.0, 3.0})).isEqualTo(PostgresType.ARRAY_DOUBLE);
  }

  @Test
  void getTypeForValueFloatArray() {
    assertThat(PostgresType.getTypeForValue(new float[]{1.0f, 2.0f, 3.0f})).isEqualTo(PostgresType.ARRAY_REAL);
  }

  @Test
  void getTypeForValueBooleanArray() {
    assertThat(PostgresType.getTypeForValue(new boolean[]{true, false})).isEqualTo(PostgresType.ARRAY_BOOLEAN);
  }

  @Test
  void getTypeForValueCharArray() {
    assertThat(PostgresType.getTypeForValue(new char[]{'a', 'b', 'c'})).isEqualTo(PostgresType.ARRAY_CHAR);
  }

  @Test
  void getTypeForValueStringArray() {
    assertThat(PostgresType.getTypeForValue(new String[]{"a", "b", "c"})).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  // ==================== Arcade Type Mapping Tests ====================

  @Test
  void getTypeFromArcadeNull() {
    assertThat(PostgresType.getTypeFromArcade(null)).isEqualTo(PostgresType.VARCHAR);
  }

  @Test
  void getTypeFromArcadeBoolean() {
    assertThat(PostgresType.getTypeFromArcade(Type.BOOLEAN)).isEqualTo(PostgresType.BOOLEAN);
  }

  @Test
  void getTypeFromArcadeInteger() {
    assertThat(PostgresType.getTypeFromArcade(Type.INTEGER)).isEqualTo(PostgresType.INTEGER);
  }

  @Test
  void getTypeFromArcadeShort() {
    assertThat(PostgresType.getTypeFromArcade(Type.SHORT)).isEqualTo(PostgresType.SMALLINT);
  }

  @Test
  void getTypeFromArcadeLong() {
    assertThat(PostgresType.getTypeFromArcade(Type.LONG)).isEqualTo(PostgresType.LONG);
  }

  @Test
  void getTypeFromArcadeFloat() {
    assertThat(PostgresType.getTypeFromArcade(Type.FLOAT)).isEqualTo(PostgresType.REAL);
  }

  @Test
  void getTypeFromArcadeDouble() {
    assertThat(PostgresType.getTypeFromArcade(Type.DOUBLE)).isEqualTo(PostgresType.DOUBLE);
  }

  @Test
  void getTypeFromArcadeByte() {
    assertThat(PostgresType.getTypeFromArcade(Type.BYTE)).isEqualTo(PostgresType.SMALLINT);
  }

  @Test
  void getTypeFromArcadeString() {
    assertThat(PostgresType.getTypeFromArcade(Type.STRING)).isEqualTo(PostgresType.VARCHAR);
  }

  @Test
  void getTypeFromArcadeDatetime() {
    assertThat(PostgresType.getTypeFromArcade(Type.DATETIME)).isEqualTo(PostgresType.TIMESTAMP);
  }

  @Test
  void getTypeFromArcadeDate() {
    assertThat(PostgresType.getTypeFromArcade(Type.DATE)).isEqualTo(PostgresType.DATE);
  }

  @Test
  void getTypeFromArcadeBinary() {
    assertThat(PostgresType.getTypeFromArcade(Type.BINARY)).isEqualTo(PostgresType.BYTEA);
  }

  @Test
  void getTypeFromArcadeList() {
    assertThat(PostgresType.getTypeFromArcade(Type.LIST)).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  @Test
  void getTypeFromArcadeListOfEmbeddedDocumentType() {
    // An ofType that names no scalar Type refers to an embedded document type: issue #5289.
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "Product")).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "EMBEDDED")).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "MAP")).isEqualTo(PostgresType.JSON);
  }

  @Test
  void getTypeFromArcadeListOfScalar() {
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, null)).isEqualTo(PostgresType.ARRAY_TEXT);
    // A blank ofType names no type at all, so it must not be mistaken for an embedded document type.
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "")).isEqualTo(PostgresType.ARRAY_TEXT);
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "   ")).isEqualTo(PostgresType.ARRAY_TEXT);
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "STRING")).isEqualTo(PostgresType.ARRAY_TEXT);
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "LONG")).isEqualTo(PostgresType.ARRAY_LONG);
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "INTEGER")).isEqualTo(PostgresType.ARRAY_INT);
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "BOOLEAN")).isEqualTo(PostgresType.ARRAY_BOOLEAN);
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "DOUBLE")).isEqualTo(PostgresType.ARRAY_DOUBLE);
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "FLOAT")).isEqualTo(PostgresType.ARRAY_REAL);
  }

  /**
   * The declared-schema path and the value path must agree, otherwise a column's OID would depend on whether
   * its list happens to be empty. A list of BigDecimal is typed ARRAY_NUMERIC by getArrayTypeForElementType (issue
   * #9008), so LIST OF DECIMAL must resolve to ARRAY_NUMERIC too.
   */
  @Test
  void getTypeFromArcadeListOfDecimalMatchesValuePath() {
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "DECIMAL")).isEqualTo(PostgresType.ARRAY_NUMERIC);
    assertThat(PostgresType.getTypeForValue(List.of(new BigDecimal("1.23")))).isEqualTo(PostgresType.ARRAY_NUMERIC);
  }

  /** Issue #9008: a list is typed from ALL its elements, not from the first one. */
  @Test
  void aMixedListIsTypedFromEveryElement() {
    assertThat(PostgresType.getTypeForValue(List.of(1, 2.5))).isEqualTo(PostgresType.ARRAY_DOUBLE);
    assertThat(PostgresType.getTypeForValue(List.of(1, 3000000000L))).isEqualTo(PostgresType.ARRAY_LONG);
    assertThat(PostgresType.getTypeForValue(List.of(1, 2))).isEqualTo(PostgresType.ARRAY_INT);
    assertThat(PostgresType.getTypeForValue(List.of(1, "a"))).isEqualTo(PostgresType.ARRAY_TEXT);
    assertThat(PostgresType.getTypeForValue(List.of(3000000000L, 1.5))).isEqualTo(PostgresType.ARRAY_DOUBLE);
    assertThat(PostgresType.getTypeForValue(List.of(1, new BigDecimal("2.5")))).isEqualTo(PostgresType.ARRAY_NUMERIC);
    assertThat(PostgresType.getTypeForValue(List.of(true, 1))).isEqualTo(PostgresType.ARRAY_TEXT);
    assertThat(PostgresType.getTypeForValue(Arrays.asList(null, 1, 2.5))).isEqualTo(PostgresType.ARRAY_DOUBLE);
  }

  /** Issue #9009: the type of a column over several rows holds every row's value. */
  @Test
  void mergeTypesWidensToHoldBothValues() {
    assertThat(PostgresType.mergeTypes(PostgresType.INTEGER, PostgresType.LONG, false)).isEqualTo(PostgresType.LONG);
    assertThat(PostgresType.mergeTypes(PostgresType.INTEGER, PostgresType.DOUBLE, false)).isEqualTo(PostgresType.DOUBLE);
    assertThat(PostgresType.mergeTypes(PostgresType.LONG, PostgresType.DOUBLE, false)).isEqualTo(PostgresType.DOUBLE);
    assertThat(PostgresType.mergeTypes(PostgresType.INTEGER, PostgresType.VARCHAR, false)).isEqualTo(PostgresType.VARCHAR);
    assertThat(PostgresType.mergeTypes(PostgresType.ARRAY_INT, PostgresType.ARRAY_DOUBLE, false)).isEqualTo(PostgresType.ARRAY_DOUBLE);
    assertThat(PostgresType.mergeTypes(PostgresType.ARRAY_INT, PostgresType.INTEGER, false)).isEqualTo(PostgresType.VARCHAR);
    assertThat(PostgresType.stableTypeForUndeclared(PostgresType.INTEGER)).isEqualTo(PostgresType.VARCHAR);
    assertThat(PostgresType.stableTypeForUndeclared(PostgresType.ARRAY_INT)).isEqualTo(PostgresType.ARRAY_TEXT);
    assertThat(PostgresType.stableTypeForUndeclared(PostgresType.JSON)).isEqualTo(PostgresType.JSON);
  }

  @Test
  void getTypeFromArcadeNonListIgnoresOfType() {
    assertThat(PostgresType.getTypeFromArcade(Type.EMBEDDED, "Product")).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getTypeFromArcade(Type.MAP, "Product")).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getTypeFromArcade(Type.STRING, "Product")).isEqualTo(PostgresType.VARCHAR);
  }

  @Test
  void getTypeFromArcadeMap() {
    assertThat(PostgresType.getTypeFromArcade(Type.MAP)).isEqualTo(PostgresType.JSON);
  }

  @Test
  void getTypeFromArcadeEmbedded() {
    assertThat(PostgresType.getTypeFromArcade(Type.EMBEDDED)).isEqualTo(PostgresType.JSON);
  }

  @Test
  void getTypeFromArcadeLink() {
    assertThat(PostgresType.getTypeFromArcade(Type.LINK)).isEqualTo(PostgresType.VARCHAR);
  }

  @Test
  void getTypeFromArcadeDecimal() {
    // NUMERIC (issue #6447), not the lossy DOUBLE: BigDecimal's whole point is precision float64 doesn't have.
    assertThat(PostgresType.getTypeFromArcade(Type.DECIMAL)).isEqualTo(PostgresType.NUMERIC);
  }

  // ==================== Text Deserialization Tests ====================

  @Test
  void deserializeTextUnspecifiedPlainString() {
    byte[] data = "hello".getBytes();
    Object result = PostgresType.deserialize(0, 0, data);
    assertThat(result).isEqualTo("hello");
  }

  @Test
  void deserializeTextUnspecifiedArrayFormat() {
    byte[] data = "{1,2,3}".getBytes();
    Object result = PostgresType.deserialize(0, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<String> list = (ArrayList<String>) result;
    assertThat(list).containsExactly("1", "2", "3");
  }

  @Test
  void deserializeTextInteger() {
    byte[] data = "42".getBytes();
    Object result = PostgresType.deserialize(PostgresType.INTEGER.code, 0, data);
    assertThat(result).isEqualTo(42);
  }

  @Test
  void deserializeTextLong() {
    byte[] data = "9223372036854775807".getBytes();
    Object result = PostgresType.deserialize(PostgresType.LONG.code, 0, data);
    assertThat(result).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void deserializeTextSmallint() {
    byte[] data = "32767".getBytes();
    Object result = PostgresType.deserialize(PostgresType.SMALLINT.code, 0, data);
    assertThat(result).isEqualTo(Short.MAX_VALUE);
  }

  @Test
  void deserializeTextReal() {
    byte[] data = "3.14".getBytes();
    Object result = PostgresType.deserialize(PostgresType.REAL.code, 0, data);
    assertThat(result).isEqualTo(3.14f);
  }

  @Test
  void deserializeTextDouble() {
    byte[] data = "3.14159265359".getBytes();
    Object result = PostgresType.deserialize(PostgresType.DOUBLE.code, 0, data);
    assertThat(result).isEqualTo(3.14159265359d);
  }

  @Test
  void deserializeTextBoolean() {
    // Canonical Postgres text format
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "t".getBytes())).isEqualTo(true);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "f".getBytes())).isEqualTo(false);
    // Legacy / verbose forms also accepted
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "true".getBytes())).isEqualTo(true);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "TRUE".getBytes())).isEqualTo(true);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "false".getBytes())).isEqualTo(false);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "1".getBytes())).isEqualTo(true);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "0".getBytes())).isEqualTo(false);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "yes".getBytes())).isEqualTo(true);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "no".getBytes())).isEqualTo(false);
  }

  @Test
  void deserializeTextDateIsoFormat() {
    // After advertising DATE columns natively, clients send dates as "YYYY-MM-DD" text, decoded to the engine's default DATE
    // value: a java.util.Date at UTC midnight was a datetime to openCypher (issue #11956)
    final Object result = PostgresType.deserialize(PostgresType.DATE.code, 0, "2024-08-22".getBytes());
    assertThat(result).isEqualTo(LocalDate.of(2024, 8, 22));
  }

  @Test
  void deserializeBinaryTimestamp() {
    // PostgreSQL binary TIMESTAMP: int64 microseconds since 2000-01-01T00:00:00Z
    final long microsSince2000 = 777600000000L; // 2000-01-01 + 9 days
    ByteBuffer buffer = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
    buffer.putLong(microsSince2000);
    Object result = PostgresType.deserialize(PostgresType.TIMESTAMP.code, 1, buffer.array());
    assertThat(result).isInstanceOf(LocalDateTime.class);
    assertThat((LocalDateTime) result).isEqualTo(LocalDateTime.of(2000, 1, 10, 0, 0, 0));
  }

  @Test
  void deserializeTextChar() {
    byte[] data = "x".getBytes();
    Object result = PostgresType.deserialize(PostgresType.CHAR.code, 0, data);
    assertThat(result).isEqualTo('x');
  }

  @Test
  void deserializeTextVarchar() {
    byte[] data = "hello world".getBytes();
    Object result = PostgresType.deserialize(PostgresType.VARCHAR.code, 0, data);
    assertThat(result).isEqualTo("hello world");
  }

  @Test
  void deserializeTextOid25AsString() {
    // OID 25 is PostgreSQL TEXT type - must be treated the same as VARCHAR
    byte[] data = "hello world".getBytes();
    Object result = PostgresType.deserialize(PostgresType.TEXT.code, 0, data);
    assertThat(result).isEqualTo("hello world");
  }

  @Test
  void deserializeBinaryOid25AsString() {
    // OID 25 in binary format - Npgsql 10 sends strings as text OID in binary format
    byte[] data = "Alice".getBytes();
    Object result = PostgresType.deserialize(PostgresType.TEXT.code, 1, data);
    assertThat(result).isEqualTo("Alice");
  }

  @Test
  void textTypeCodeIs25() {
    assertThat(PostgresType.TEXT.code).isEqualTo(25);
  }

  @Test
  void deserializeTextText() {
    // Issue #4036: Npgsql sends string parameters with TEXT (OID 25) by default.
    // Make sure the server accepts text format text deserialization.
    byte[] data = "Keanu Reeves".getBytes();
    Object result = PostgresType.deserialize(PostgresType.TEXT.code, 0, data);
    assertThat(result).isEqualTo("Keanu Reeves");
  }

  @Test
  void deserializeTextBpchar() {
    // BPCHAR (OID 1042) is the blank-padded char type. Treat the same as VARCHAR.
    byte[] data = "value".getBytes();
    Object result = PostgresType.deserialize(PostgresType.BPCHAR.code, 0, data);
    assertThat(result).isEqualTo("value");
  }

  @Test
  void deserializeTextJson() {
    byte[] data = "{\"key\":\"value\"}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.JSON.code, 0, data);
    assertThat(result).isInstanceOf(JSONObject.class);
    assertThat(((JSONObject) result).getString("key")).isEqualTo("value");
  }

  @Test
  void deserializeTextArrayInt() {
    byte[] data = "{1,2,3}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_INT.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<Integer> list = (ArrayList<Integer>) result;
    assertThat(list).containsExactly(1, 2, 3);
  }

  @Test
  void deserializeTextArrayLong() {
    byte[] data = "{100,200,300}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_LONG.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<Long> list = (ArrayList<Long>) result;
    assertThat(list).containsExactly(100L, 200L, 300L);
  }

  @Test
  void deserializeTextArrayDouble() {
    byte[] data = "{1.1,2.2,3.3}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_DOUBLE.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<Double> list = (ArrayList<Double>) result;
    assertThat(list).containsExactly(1.1d, 2.2d, 3.3d);
  }

  @Test
  void deserializeTextArrayReal() {
    byte[] data = "{1.5,2.5,3.5}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_REAL.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<Float> list = (ArrayList<Float>) result;
    assertThat(list).containsExactly(1.5f, 2.5f, 3.5f);
  }

  @Test
  void deserializeTextArrayText() {
    byte[] data = "{\"hello\",\"world\"}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<String> list = (ArrayList<String>) result;
    assertThat(list).containsExactly("hello", "world");
  }

  @Test
  void deserializeTextArrayBoolean() {
    byte[] data = "{true,false,true}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_BOOLEAN.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<Boolean> list = (ArrayList<Boolean>) result;
    assertThat(list).containsExactly(true, false, true);
  }

  @Test
  void deserializeTextArrayChar() {
    byte[] data = "{a,b,c}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_CHAR.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<Character> list = (ArrayList<Character>) result;
    assertThat(list).containsExactly('a', 'b', 'c');
  }

  @Test
  void deserializeTextUnsupportedType() {
    byte[] data = "test".getBytes();
    assertThatThrownBy(() -> PostgresType.deserialize(99999, 0, data))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("not supported");
  }

  @Test
  void deserializeInvalidFormatCode() {
    byte[] data = "test".getBytes();
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.VARCHAR.code, 2, data))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("Invalid format code");
  }

  // ==================== Binary Deserialization Tests ====================

  @Test
  void deserializeBinarySmallint() {
    ByteBuffer buffer = ByteBuffer.allocate(2).order(ByteOrder.BIG_ENDIAN);
    buffer.putShort((short) 12345);
    Object result = PostgresType.deserialize(PostgresType.SMALLINT.code, 1, buffer.array());
    assertThat(result).isEqualTo((short) 12345);
  }

  @Test
  void deserializeBinaryInteger() {
    ByteBuffer buffer = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN);
    buffer.putInt(123456789);
    Object result = PostgresType.deserialize(PostgresType.INTEGER.code, 1, buffer.array());
    assertThat(result).isEqualTo(123456789);
  }

  @Test
  void deserializeBinaryLong() {
    ByteBuffer buffer = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
    buffer.putLong(9876543210L);
    Object result = PostgresType.deserialize(PostgresType.LONG.code, 1, buffer.array());
    assertThat(result).isEqualTo(9876543210L);
  }

  @Test
  void deserializeBinaryReal() {
    ByteBuffer buffer = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN);
    buffer.putFloat(3.14f);
    Object result = PostgresType.deserialize(PostgresType.REAL.code, 1, buffer.array());
    assertThat(result).isEqualTo(3.14f);
  }

  @Test
  void deserializeBinaryDouble() {
    ByteBuffer buffer = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
    buffer.putDouble(3.14159265359);
    Object result = PostgresType.deserialize(PostgresType.DOUBLE.code, 1, buffer.array());
    assertThat(result).isEqualTo(3.14159265359);
  }

  @Test
  void deserializeBinaryBoolean() {
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 1, new byte[]{1})).isEqualTo(true);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 1, new byte[]{0})).isEqualTo(false);
  }

  @Test
  void deserializeBinaryChar() {
    // PostgreSQL "char" (OID 18) is a single byte on the wire.
    Object result = PostgresType.deserialize(PostgresType.CHAR.code, 1, new byte[]{(byte) 'X'});
    assertThat(result).isEqualTo('X');
  }

  @Test
  void serializeAsBinaryCharRoundTrip() {
    final Binary buffer = new Binary();
    PostgresType.CHAR.serializeAsBinary(PostgresType.CHAR, buffer, 'Z');
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(1);
    final byte b = buffer.getByte();
    final Object decoded = PostgresType.deserialize(PostgresType.CHAR.code, 1, new byte[]{b});
    assertThat(decoded).isEqualTo('Z');
  }

  /**
   * Round-trips a representative spread of BigDecimal values (issue #6447) through NUMERIC's binary codec:
   * plain integers, values needing leading-zero-group stripping (0.5), trailing-zero-group stripping (100.5),
   * fractional leading zeros wider than the significant digits (0.00001005), negatives, zero itself, and a
   * value whose declared BigDecimal scale is negative (1E+2). {@link BigDecimal#equals} is scale-sensitive, so
   * both the numeric value and the exact scale are asserted.
   */
  @Test
  void serializeAsBinaryNumericRoundTrip() {
    for (final BigDecimal value : List.of(
        new BigDecimal("10.55"), new BigDecimal("0.5"), new BigDecimal("100.5"),
        new BigDecimal("0.00001005"), new BigDecimal("100"), BigDecimal.ZERO,
        new BigDecimal("-42.42"), new BigDecimal("123456789.987654321"), new BigDecimal("0.0001"),
        new BigDecimal("1000000"), new BigDecimal("-0.5"), new BigDecimal("3.14159265358979323846"),
        new BigDecimal("1E+2"), new BigDecimal("0.00"))) {
      final Binary buffer = new Binary();
      PostgresType.NUMERIC.serializeAsBinary(PostgresType.NUMERIC, buffer, value);
      buffer.flip();
      final int length = buffer.getInt();
      final byte[] data = new byte[length];
      buffer.getByteArray(data);

      final Object decoded = PostgresType.deserialize(PostgresType.NUMERIC.code, 1, data);
      assertThat(decoded).as("value of %s", value).isInstanceOf(BigDecimal.class);
      final BigDecimal decimal = (BigDecimal) decoded;
      assertThat(decimal).as("value of %s", value).isEqualByComparingTo(value.scale() < 0 ? value.setScale(0) : value);
      assertThat(decimal.scale()).as("scale of %s", value).isEqualTo(Math.max(value.scale(), 0));
    }
  }

  @Test
  void numericTextOfAScaleBeyondTheDecimalBoundIsRefusedAndTheRestIsRead() {
    for (final String text : new String[] { "1e999999999", "-1E+999999999", "1e-999999999", "1e100000000", "1e2001", "1e-2001" }) {
      assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.NUMERIC.code, 0, text.getBytes(StandardCharsets.UTF_8))).as(text)
          .isInstanceOf(NumberFormatException.class);
      assertThatThrownBy(
          () -> PostgresType.deserialize(PostgresType.ARRAY_NUMERIC.code, 0, ("{1.5," + text + "}").getBytes(StandardCharsets.UTF_8)))
          .as("array of " + text).isInstanceOf(NumberFormatException.class);
    }

    assertThat(PostgresType.deserialize(PostgresType.NUMERIC.code, 0, "12.50".getBytes(StandardCharsets.UTF_8)))
        .isEqualTo(new BigDecimal("12.50"));
    assertThat(PostgresType.deserialize(PostgresType.NUMERIC.code, 0, "1e2000".getBytes(StandardCharsets.UTF_8)))
        .isEqualTo(new BigDecimal("1e2000"));
    assertThat(PostgresType.deserialize(PostgresType.ARRAY_NUMERIC.code, 0, "{1.5,-3}".getBytes(StandardCharsets.UTF_8)))
        .isEqualTo(List.of(new BigDecimal("1.5"), new BigDecimal("-3")));
  }

  @Test
  void serializeAsBinaryNumericMatchesKnownEncoding() {
    // Hand-computed against PostgreSQL's own numeric.c layout: header of four int16s (ndigits, weight, sign,
    // dscale) then ndigits base-10000 digits, most significant first.
    final Binary buffer = new Binary();
    PostgresType.NUMERIC.serializeAsBinary(PostgresType.NUMERIC, buffer, new BigDecimal("10.55"));
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(12); // 4 header shorts + 2 digit shorts
    assertThat(buffer.getShort()).isEqualTo((short) 2);      // ndigits
    assertThat(buffer.getShort()).isEqualTo((short) 0);      // weight
    assertThat(buffer.getShort()).isEqualTo((short) 0x0000); // sign: positive
    assertThat(buffer.getShort()).isEqualTo((short) 2);      // dscale
    assertThat(buffer.getShort()).isEqualTo((short) 10);
    assertThat(buffer.getShort()).isEqualTo((short) 5500);
  }

  @Test
  void deserializeBinaryNumericZero() {
    final ByteBuffer buf = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
    buf.putShort((short) 0);      // ndigits
    buf.putShort((short) 0);      // weight
    buf.putShort((short) 0x0000); // sign: positive
    buf.putShort((short) 2);      // dscale
    final Object decoded = PostgresType.deserialize(PostgresType.NUMERIC.code, 1, buf.array());
    assertThat(decoded).isEqualTo(new BigDecimal("0.00"));
  }

  @Test
  void deserializeBinaryNumericRejectsNaN() {
    final ByteBuffer buf = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
    buf.putShort((short) 0);
    buf.putShort((short) 0);
    buf.putShort((short) 0xC000); // sign: NaN
    buf.putShort((short) 0);
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.NUMERIC.code, 1, buf.array()))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("NaN");
  }

  @Test
  void deserializeBinaryNumericRejectsInvalidSign() {
    final ByteBuffer buf = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
    buf.putShort((short) 0);
    buf.putShort((short) 0);
    buf.putShort((short) 0x1234); // not one of NUMERIC_{POS,NEG,NAN}_SIGN
    buf.putShort((short) 0);
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.NUMERIC.code, 1, buf.array()))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("Invalid NUMERIC sign");
  }

  @Test
  void deserializeBinaryNumericRejectsOversizedDigitCount() {
    // A declared digit count this codec never produces and the (short) buffer cannot possibly back - must be
    // rejected rather than read out of bounds.
    final ByteBuffer buf = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
    buf.putShort(Short.MAX_VALUE); // ndigits: absurd
    buf.putShort((short) 0);
    buf.putShort((short) 0x0000);
    buf.putShort((short) 0);
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.NUMERIC.code, 1, buf.array()))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("exceeds");
  }

  @Test
  void deserializeBinaryNumericRejectsOversizedScale() {
    // dscale is checked against the same bound the encode side rejects at (issue #6447 review), even though
    // being an unsigned 16-bit field already caps it - a declared scale this codec could never have produced
    // is still a malformed payload, not a value setScale should be asked to pad a BigInteger out to.
    final ByteBuffer buf = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
    buf.putShort((short) 0);              // ndigits
    buf.putShort((short) 0);              // weight
    buf.putShort((short) 0x0000);         // sign: positive
    buf.putShort(Short.MAX_VALUE);        // dscale: absurd
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.NUMERIC.code, 1, buf.array()))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("scale exceeds");
  }

  @Test
  void deserializeBinaryNumericRejectsOversizedWeight() {
    // ndigits, dscale and sign are each individually bounded (issue #6447 review), but weight wasn't: a
    // payload with an extreme weight - within its own short range - combined with a small ndigits and the
    // max-allowed dscale derives a `scale` far apart from dscale, and setScale would materialize a BigInteger
    // to bridge that gap. Smaller blast radius than the encode-side DoS this PR already fixed (weight is
    // capped by its wire width), but the same class of bug the decode side is supposed to defend against.
    // A digit follows the header only so the buffer-remaining check (ndigits * 2 <= remaining) doesn't reject
    // this payload first; the weight check itself throws before that digit is ever read.
    final ByteBuffer buf = ByteBuffer.allocate(10).order(ByteOrder.BIG_ENDIAN);
    buf.putShort((short) 1);          // ndigits
    buf.putShort(Short.MAX_VALUE);    // weight: absurd
    buf.putShort((short) 0x0000);     // sign: positive
    buf.putShort((short) 0);          // dscale
    buf.putShort((short) 1);          // digit
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.NUMERIC.code, 1, buf.array()))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("weight exceeds");
  }

  @Test
  void deserializeBinaryNumericRejectsDscaleThatDoesNotMatchTheEncodedPrecision() {
    // ndigits=1, weight=-1, digit=9999 encodes 0.9999 (issue #6447 review): a declared dscale of 0 does not
    // match that precision, so the final setScale(dscale, UNNECESSARY) has no exact answer. This must surface
    // as the same PostgresProtocolException every other rejection in this codec uses, not a bare JDK
    // ArithmeticException the caller has no reason to expect from a "deserialize" call.
    final ByteBuffer buf = ByteBuffer.allocate(10).order(ByteOrder.BIG_ENDIAN);
    buf.putShort((short) 1);      // ndigits
    buf.putShort((short) -1);     // weight
    buf.putShort((short) 0x0000); // sign: positive
    buf.putShort((short) 0);      // dscale: does not match 0.9999's precision
    buf.putShort((short) 9999);   // digit
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.NUMERIC.code, 1, buf.array()))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("does not match");
  }

  @Test
  void serializeAsBinaryNumericRejectsExcessiveScale() {
    // Unlike deserialize, which only has to reject bytes an attacker sent, serializeAsBinary also has to reject
    // a BigDecimal ArcadeDB itself produced: an unbounded DECIMAL property scale would otherwise wrap silently
    // through the header fields' (short) casts and write a self-inconsistent NUMERIC payload.
    final BigDecimal absurdScale = new BigDecimal(BigInteger.ONE, 16001);
    final Binary buffer = new Binary();
    assertThatThrownBy(() -> PostgresType.NUMERIC.serializeAsBinary(PostgresType.NUMERIC, buffer, absurdScale))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("scale exceeds");
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.SECONDS)
  void serializeAsBinaryNumericRejectsExtremeNegativeScaleWithoutMaterializingIt() {
    // A DECIMAL property has no configured precision limit, and BigDecimal(String) parsing scientific notation
    // is O(1) - new BigDecimal("1E2000000000") just stores unscaledValue=1, scale=-2000000000, no digits
    // materialized - so a value with an extreme negative scale reaches this codec from a plain SQL literal.
    // BigDecimal.setScale(0) from that scale is NOT O(1): it has to build unscaledValue * 10^|scale| as a real
    // BigInteger. The @Timeout is a hang/OOM detector, not a latency bound: an unfixed version of this check
    // (bounding the scale only after normalizing) would try to allocate that BigInteger and this test would
    // hang or run the JVM out of heap rather than fail fast.
    final BigDecimal extremeNegativeScale = new BigDecimal(BigInteger.ONE, -1_000_000_000);
    final Binary buffer = new Binary();
    assertThatThrownBy(() -> PostgresType.NUMERIC.serializeAsBinary(PostgresType.NUMERIC, buffer, extremeNegativeScale))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("scale exceeds");
  }

  @Test
  @Timeout(value = 10, unit = TimeUnit.SECONDS)
  void serializeAsBinaryNumericRejectsExtremeMagnitudeWithoutMaterializingItsDigitString() {
    // The scale check above closes the amplification vector a short scientific-notation literal opens - that
    // pattern always implies a very negative scale - but says nothing about a value that is simply a great many
    // literal digits at a small/zero scale, reachable from a compact SQL expression rather than a giant literal.
    // BigInteger.ONE.shiftLeft(...) builds a value with a huge bitLength in O(1) (it is one set bit), the same
    // way scientific-notation parsing was O(1) for the scale case - so the @Timeout here is, again, a hang/OOM
    // detector: an unfixed version of this check would call toString() on the several-hundred-thousand-digit
    // unscaled value this decodes to and build a proportionally huge digit string before ever reaching the
    // ndigits check.
    final BigDecimal extremeMagnitude = new BigDecimal(BigInteger.ONE.shiftLeft(2_500_000), 0);
    final Binary buffer = new Binary();
    assertThatThrownBy(() -> PostgresType.NUMERIC.serializeAsBinary(PostgresType.NUMERIC, buffer, extremeMagnitude))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("precision exceeds");
  }

  @Test
  void deserializeBinaryVarchar() {
    byte[] data = "hello binary".getBytes();
    Object result = PostgresType.deserialize(PostgresType.VARCHAR.code, 1, data);
    assertThat(result).isEqualTo("hello binary");
  }

  @Test
  void deserializeBinaryText() {
    // Issue #4036: Npgsql may send TEXT (OID 25) parameters in binary format.
    byte[] data = "Keanu Reeves".getBytes();
    Object result = PostgresType.deserialize(PostgresType.TEXT.code, 1, data);
    assertThat(result).isEqualTo("Keanu Reeves");
  }

  @Test
  void deserializeBinaryBpchar() {
    byte[] data = "value".getBytes();
    Object result = PostgresType.deserialize(PostgresType.BPCHAR.code, 1, data);
    assertThat(result).isEqualTo("value");
  }

  @Test
  void deserializeBinaryDate() {
    // PostgreSQL binary DATE: int32 days since 2000-01-01 UTC
    final int daysSince2000 = 9000; // 2000-01-01 + 9000 days = 2024-08-22
    ByteBuffer buffer = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN);
    buffer.putInt(daysSince2000);
    final Object result = PostgresType.deserialize(PostgresType.DATE.code, 1, buffer.array());
    assertThat(result).isEqualTo(LocalDate.of(2000, 1, 1).plusDays(daysSince2000));
  }

  @Test
  void deserializeBinaryJson() {
    // issue #6929: PostgreSQL's json_send emits the raw UTF-8 text with no inner length prefix,
    // so the wire payload is just the text bytes (the Bind message carries the length separately).
    final String jsonStr = "{\"key\":\"value\"}";
    final Object result = PostgresType.deserialize(PostgresType.JSON.code, 1, jsonStr.getBytes());
    assertThat(result).isInstanceOf(JSONObject.class);
    assertThat(((JSONObject) result).getString("key")).isEqualTo("value");
  }

  @Test
  void deserializeBinaryArrayText() {
    // PostgreSQL binary format for text[] {'foo','bar'}:
    // ndim=1, hasnull=0, elemOid=25 (text), dim=2, lb=1, then two elements
    ByteBuffer buf = ByteBuffer.allocate(256).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);        // ndim
    buf.putInt(0);        // hasnull
    buf.putInt(25);       // elemOid: text
    buf.putInt(2);        // dim size
    buf.putInt(1);        // lower bound
    byte[] foo = "foo".getBytes();
    buf.putInt(foo.length);
    buf.put(foo);
    byte[] bar = "bar".getBytes();
    buf.putInt(bar.length);
    buf.put(bar);
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    Object result = PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 1, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<String> list = (ArrayList<String>) result;
    assertThat(list).containsExactly("foo", "bar");
  }

  @Test
  void deserializeBinaryArrayLong() {
    // PostgreSQL binary format for int8[] {100, 200, 300}
    ByteBuffer buf = ByteBuffer.allocate(256).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);        // ndim
    buf.putInt(0);        // hasnull
    buf.putInt(20);       // elemOid: int8
    buf.putInt(3);        // dim size
    buf.putInt(1);        // lower bound
    for (long v : new long[]{100L, 200L, 300L}) {
      buf.putInt(8);
      buf.putLong(v);
    }
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    Object result = PostgresType.deserialize(PostgresType.ARRAY_LONG.code, 1, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<Long> list = (ArrayList<Long>) result;
    assertThat(list).containsExactly(100L, 200L, 300L);
  }

  @Test
  void deserializeBinaryArrayInt() {
    // PostgreSQL binary format for int4[] {1, 2, 3}
    ByteBuffer buf = ByteBuffer.allocate(256).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);        // ndim
    buf.putInt(0);        // hasnull
    buf.putInt(23);       // elemOid: int4
    buf.putInt(3);        // dim size
    buf.putInt(1);        // lower bound
    for (int v : new int[]{1, 2, 3}) {
      buf.putInt(4);
      buf.putInt(v);
    }
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    Object result = PostgresType.deserialize(PostgresType.ARRAY_INT.code, 1, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<Integer> list = (ArrayList<Integer>) result;
    assertThat(list).containsExactly(1, 2, 3);
  }

  @Test
  void deserializeBinaryArrayEmpty() {
    // ndim=0 should return an empty list
    ByteBuffer buf = ByteBuffer.allocate(12).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(0);   // ndim
    buf.putInt(0);   // hasnull
    buf.putInt(25);  // elemOid: text
    Object result = PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 1, buf.array());
    assertThat(result).isInstanceOf(ArrayList.class);
    assertThat((ArrayList<?>) result).isEmpty();
  }

  @Test
  void deserializeBinaryArrayBool() {
    // bool[] {true, false, true}
    ByteBuffer buf = ByteBuffer.allocate(64).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);   // ndim
    buf.putInt(0);   // hasnull
    buf.putInt(16);  // elemOid: bool
    buf.putInt(3);   // dim size
    buf.putInt(1);   // lower bound
    for (boolean v : new boolean[]{true, false, true}) {
      buf.putInt(1);
      buf.put((byte) (v ? 1 : 0));
    }
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    @SuppressWarnings("unchecked")
    ArrayList<Boolean> list = (ArrayList<Boolean>) PostgresType.deserialize(PostgresType.ARRAY_BOOLEAN.code, 1, data);
    assertThat(list).containsExactly(true, false, true);
  }

  @Test
  void deserializeBinaryArrayInt2() {
    // int2[] (smallint) {10, 20, 30}
    ByteBuffer buf = ByteBuffer.allocate(64).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);   // ndim
    buf.putInt(0);   // hasnull
    buf.putInt(21);  // elemOid: int2
    buf.putInt(3);   // dim size
    buf.putInt(1);   // lower bound
    for (short v : new short[]{10, 20, 30}) {
      buf.putInt(2);
      buf.putShort(v);
    }
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    @SuppressWarnings("unchecked")
    ArrayList<Short> list = (ArrayList<Short>) PostgresType.deserialize(PostgresType.ARRAY_INT.code, 1, data);
    assertThat(list).containsExactly((short) 10, (short) 20, (short) 30);
  }

  @Test
  void deserializeBinaryArrayFloat4() {
    // float4[] {1.5, 2.5, 3.5}
    ByteBuffer buf = ByteBuffer.allocate(64).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);   // ndim
    buf.putInt(0);   // hasnull
    buf.putInt(700); // elemOid: float4
    buf.putInt(3);   // dim size
    buf.putInt(1);   // lower bound
    for (float v : new float[]{1.5f, 2.5f, 3.5f}) {
      buf.putInt(4);
      buf.putFloat(v);
    }
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    @SuppressWarnings("unchecked")
    ArrayList<Float> list = (ArrayList<Float>) PostgresType.deserialize(PostgresType.ARRAY_REAL.code, 1, data);
    assertThat(list).containsExactly(1.5f, 2.5f, 3.5f);
  }

  @Test
  void deserializeBinaryArrayFloat8() {
    // float8[] {1.1, 2.2, 3.3}
    ByteBuffer buf = ByteBuffer.allocate(96).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);   // ndim
    buf.putInt(0);   // hasnull
    buf.putInt(701); // elemOid: float8
    buf.putInt(3);   // dim size
    buf.putInt(1);   // lower bound
    for (double v : new double[]{1.1, 2.2, 3.3}) {
      buf.putInt(8);
      buf.putDouble(v);
    }
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    @SuppressWarnings("unchecked")
    ArrayList<Double> list = (ArrayList<Double>) PostgresType.deserialize(PostgresType.ARRAY_DOUBLE.code, 1, data);
    assertThat(list).containsExactly(1.1, 2.2, 3.3);
  }

  @Test
  void deserializeBinaryArray2D() {
    // int4[][] {{1, 2}, {3, 4}}: ndim=2, dims 2x2, four elements row-major.
    // Multi-dimensional arrays are flattened into a single List - the query engine consumes
    // the result as a flat collection for IN-parameter binding, so the dimensionality is
    // intentionally not preserved.
    ByteBuffer buf = ByteBuffer.allocate(96).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(2);   // ndim
    buf.putInt(0);   // hasnull
    buf.putInt(23);  // elemOid: int4
    buf.putInt(2);   // dim1 size
    buf.putInt(1);   // dim1 lb
    buf.putInt(2);   // dim2 size
    buf.putInt(1);   // dim2 lb
    for (int v : new int[]{1, 2, 3, 4}) {
      buf.putInt(4);
      buf.putInt(v);
    }
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    @SuppressWarnings("unchecked")
    ArrayList<Integer> list = (ArrayList<Integer>) PostgresType.deserialize(PostgresType.ARRAY_INT.code, 1, data);
    assertThat(list).containsExactly(1, 2, 3, 4);
  }

  @Test
  void deserializeBinaryArrayRejectsNegativeDimension() {
    // ndim header with a negative dimension size must be rejected, not silently mis-read.
    ByteBuffer buf = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);    // ndim
    buf.putInt(0);    // hasnull
    buf.putInt(25);   // elemOid: text
    buf.putInt(-1);   // negative dim size
    buf.putInt(1);    // lb
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 1, data))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("Negative array dimension");
  }

  @Test
  void deserializeBinaryArrayRejectsTooManyDimensions() {
    // PostgreSQL caps ndim at 6 (MAXDIM). Anything larger is rejected without allocating.
    ByteBuffer buf = ByteBuffer.allocate(16).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(7);    // ndim > MAXDIM
    buf.putInt(0);    // hasnull
    buf.putInt(25);   // elemOid: text
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 1, data))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("Invalid array dimension count");
  }

  @Test
  void deserializeBinaryArrayRejectsOversizedElementCount() {
    // dim_size large enough that totalElements*4 exceeds remaining buffer bytes - rejected
    // before the result ArrayList is over-allocated.
    ByteBuffer buf = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);                 // ndim
    buf.putInt(0);                 // hasnull
    buf.putInt(25);                // elemOid: text
    buf.putInt(Integer.MAX_VALUE); // absurd dim size
    buf.putInt(1);                 // lb
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 1, data))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("exceeds remaining buffer");
  }

  @Test
  void deserializeBinaryArrayRejectsAnElementLongerThanTheRestOfTheValue() {
    // one element that declares 64MB while the value ends right after its length prefix: refused before a buffer is sized for it
    ByteBuffer buf = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);                 // ndim
    buf.putInt(0);                 // hasnull
    buf.putInt(25);                // elemOid: text
    buf.putInt(1);                 // dim size
    buf.putInt(1);                 // lb
    buf.putInt(64 * 1024 * 1024);  // element length, no element bytes behind it
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 1, data))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("Invalid array element length");
  }

  @Test
  void deserializeBinaryArrayRejectsAnElementLengthBelowTheNullMarker() {
    // -1 is the null element; any other negative length is not a length at all
    ByteBuffer buf = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);                 // ndim
    buf.putInt(0);                 // hasnull
    buf.putInt(25);                // elemOid: text
    buf.putInt(1);                 // dim size
    buf.putInt(1);                 // lb
    buf.putInt(-2);                // element length
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 1, data))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("Invalid array element length");
  }

  @Test
  void deserializeBinaryArrayKeepsAnElementThatFillsTheRestOfTheValueAndANullElement() {
    ByteBuffer buf = ByteBuffer.allocate(64).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);                 // ndim
    buf.putInt(1);                 // hasnull
    buf.putInt(25);                // elemOid: text
    buf.putInt(3);                 // dim size
    buf.putInt(1);                 // lb
    buf.putInt(-1);                // null element
    buf.putInt(0);                 // empty element
    final byte[] last = "tail".getBytes();
    buf.putInt(last.length);       // the last element ends exactly where the value ends
    buf.put(last);
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    @SuppressWarnings("unchecked")
    final List<Object> elements = (List<Object>) PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 1, data);
    assertThat(elements).containsExactly(null, "", "tail");
  }

  @Test
  void deserializeBinaryArrayRejectsOverflowAcrossDimensions() {
    // Two dimensions of ~65000 each: product overflows Integer.MAX_VALUE. Must be rejected
    // instead of silently wrapping to a small loop count (the original bug class).
    ByteBuffer buf = ByteBuffer.allocate(40).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(2);      // ndim
    buf.putInt(0);      // hasnull
    buf.putInt(23);     // elemOid: int4
    buf.putInt(65000);  // dim1 size
    buf.putInt(1);      // dim1 lb
    buf.putInt(65000);  // dim2 size: 65000 * 65000 = 4.225e9 > Integer.MAX_VALUE
    buf.putInt(1);      // dim2 lb
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.ARRAY_INT.code, 1, data))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("exceeds Integer.MAX_VALUE");
  }

  @Test
  void deserializeBinaryArrayWithNullElement() {
    // text[] {'foo', NULL, 'baz'} - null elements have elemLen == -1
    ByteBuffer buf = ByteBuffer.allocate(256).order(ByteOrder.BIG_ENDIAN);
    buf.putInt(1);   // ndim
    buf.putInt(1);   // hasnull
    buf.putInt(25);  // elemOid: text
    buf.putInt(3);   // dim size
    buf.putInt(1);   // lower bound
    byte[] foo = "foo".getBytes();
    buf.putInt(foo.length);
    buf.put(foo);
    buf.putInt(-1);  // null element
    byte[] baz = "baz".getBytes();
    buf.putInt(baz.length);
    buf.put(baz);
    byte[] data = Arrays.copyOf(buf.array(), buf.position());
    Object result = PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 1, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<String> list = (ArrayList<String>) result;
    assertThat(list).hasSize(3);
    assertThat(list.get(0)).isEqualTo("foo");
    assertThat(list.get(1)).isNull();
    assertThat(list.get(2)).isEqualTo("baz");
  }

  @Test
  void deserializeBinaryUnsupportedType() {
    byte[] data = new byte[10];
    assertThatThrownBy(() -> PostgresType.deserialize(99999, 1, data))
        .isInstanceOf(PostgresProtocolException.class)
        .hasMessageContaining("not supported");
  }

  // ==================== Array Parsing Edge Cases ====================

  @Test
  void parseArrayFromStringEmpty() {
    byte[] data = "{}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_INT.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    assertThat((Collection<?>) result).isEmpty();
  }

  @Test
  void parseArrayFromStringNull() {
    byte[] data = "".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    assertThat((Collection<?>) result).isEmpty();
  }

  @Test
  void parseArrayFromStringWithQuotedStrings() {
    byte[] data = "{\"hello world\",\"foo bar\"}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<String> list = (ArrayList<String>) result;
    assertThat(list).containsExactly("hello world", "foo bar");
  }

  @Test
  void parseArrayFromStringWithMixedQuotedUnquoted() {
    byte[] data = "{simple,\"with spaces\",another}".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<String> list = (ArrayList<String>) result;
    assertThat(list).containsExactly("simple", "with spaces", "another");
  }

  @Test
  void parseArrayFromStringWithoutBraces() {
    byte[] data = "1,2,3".getBytes();
    Object result = PostgresType.deserialize(PostgresType.ARRAY_INT.code, 0, data);
    assertThat(result).isInstanceOf(ArrayList.class);
    @SuppressWarnings("unchecked")
    ArrayList<Integer> list = (ArrayList<Integer>) result;
    assertThat(list).containsExactly(1, 2, 3);
  }

  // ==================== Serialization Tests ====================

  @Test
  void serializeAsTextNull() {
    Binary buffer = new Binary();
    PostgresType.VARCHAR.serializeAsText(PostgresType.VARCHAR, buffer, null);
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(-1);
  }

  @Test
  void serializeAsTextNullBoolean() {
    // A null BOOLEAN must use the SQL-NULL sentinel (length -1) in text format, exactly like every
    // other type, not the 1-byte value "0" (which a client would read back as false) - issue #6674
    Binary buffer = new Binary();
    PostgresType.BOOLEAN.serializeAsText(PostgresType.BOOLEAN, buffer, null);
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(-1);
  }

  @Test
  void serializeAsTextString() {
    Binary buffer = new Binary();
    PostgresType.VARCHAR.serializeAsText(PostgresType.VARCHAR, buffer, "hello");
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("hello");
  }

  @Test
  void serializeAsTextInteger() {
    Binary buffer = new Binary();
    PostgresType.INTEGER.serializeAsText(PostgresType.INTEGER, buffer, 42);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("42");
  }

  @Test
  void serializeAsTextNumericAvoidsScientificNotation() {
    // BigDecimal.toString() switches to scientific notation outside a small exponent range (issue #6447):
    // "1E+10" is not a NUMERIC text value PostgreSQL would emit or a client would expect to parse.
    Binary buffer = new Binary();
    PostgresType.NUMERIC.serializeAsText(PostgresType.NUMERIC, buffer, new BigDecimal("1E+10"));
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("10000000000");
  }

  @Test
  void serializeAsTextDate() {
    Binary buffer = new Binary();
    Date date = new Date(1716138311000L); // 2024-05-19 17:05:11 UTC
    PostgresType.DATE.serializeAsText(PostgresType.DATE, buffer, date);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    String result = new String(data);
    // DATE (OID 1082) must be serialized as "YYYY-MM-DD" only
    assertThat(result).matches("\\d{4}-\\d{2}-\\d{2}");
    assertThat(result).isEqualTo("2024-05-19");
  }

  @Test
  void serializeAsTextTimestampBackedByDate() {
    // With arcadedb.dateTimeImplementation = java.util.Date, a DATETIME property announced as
    // TIMESTAMP (OID 1114) must keep its time-of-day in text format, not truncate to a date-only
    // value the way DATE (OID 1082) does - issue #6675
    Binary buffer = new Binary();
    Date date = new Date(1716138311000L); // 2024-05-19 17:05:11 UTC
    PostgresType.TIMESTAMP.serializeAsText(PostgresType.TIMESTAMP, buffer, date);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("2024-05-19 17:05:11.000000");
  }

  @Test
  void serializeAsTextBoolean() {
    final Binary t = new Binary();
    PostgresType.BOOLEAN.serializeAsText(PostgresType.BOOLEAN, t, Boolean.TRUE);
    t.flip();
    final byte[] tData = new byte[t.getInt()];
    t.getByteBuffer().get(tData);
    assertThat(new String(tData)).isEqualTo("t");

    final Binary f = new Binary();
    PostgresType.BOOLEAN.serializeAsText(PostgresType.BOOLEAN, f, Boolean.FALSE);
    f.flip();
    final byte[] fData = new byte[f.getInt()];
    f.getByteBuffer().get(fData);
    assertThat(new String(fData)).isEqualTo("f");
  }

  @Test
  void serializeAsBinaryInteger() {
    Binary buffer = new Binary();
    PostgresType.INTEGER.serializeAsBinary(PostgresType.INTEGER, buffer, 12345);
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(4);
    assertThat(buffer.getInt()).isEqualTo(12345);
  }

  @Test
  void serializeAsBinaryDouble() {
    Binary buffer = new Binary();
    PostgresType.DOUBLE.serializeAsBinary(PostgresType.DOUBLE, buffer, 3.14159d);
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(8);
    assertThat(Double.longBitsToDouble(buffer.getLong())).isEqualTo(3.14159d);
  }

  @Test
  void serializeAsBinaryBoolean() {
    final Binary t = new Binary();
    PostgresType.BOOLEAN.serializeAsBinary(PostgresType.BOOLEAN, t, Boolean.TRUE);
    t.flip();
    assertThat(t.getInt()).isEqualTo(1);
    assertThat(t.getByte()).isEqualTo((byte) 1);

    final Binary f = new Binary();
    PostgresType.BOOLEAN.serializeAsBinary(PostgresType.BOOLEAN, f, Boolean.FALSE);
    f.flip();
    assertThat(f.getInt()).isEqualTo(1);
    assertThat(f.getByte()).isEqualTo((byte) 0);
  }

  @Test
  void serializeAsBinaryDateRoundTrip() {
    // Round-trip: binary serialize -> binary deserialize must preserve the date portion
    final LocalDate ld = LocalDate.of(2024, 8, 22);
    final Date input = Date.from(ld.atStartOfDay(ZoneOffset.UTC).toInstant());

    final Binary buffer = new Binary();
    PostgresType.DATE.serializeAsBinary(PostgresType.DATE, buffer, input);
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(4);

    final byte[] bytes = new byte[4];
    buffer.getByteBuffer().get(bytes);
    final Object decoded = PostgresType.deserialize(PostgresType.DATE.code, 1, bytes);
    assertThat(decoded).isEqualTo(ld);
  }

  @Test
  void serializeAsBinaryTimestampRoundTrip() {
    final LocalDateTime ldt = LocalDateTime.of(2024, 8, 22, 14, 30, 45, 123_456_000);
    final Binary buffer = new Binary();
    PostgresType.TIMESTAMP.serializeAsBinary(PostgresType.TIMESTAMP, buffer, ldt);
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(8);

    final byte[] bytes = new byte[8];
    buffer.getByteBuffer().get(bytes);
    final Object decoded = PostgresType.deserialize(PostgresType.TIMESTAMP.code, 1, bytes);
    assertThat(decoded).isEqualTo(ldt);
  }

  @Test
  void serializeAsTextLocalDateTime() {
    Binary buffer = new Binary();
    LocalDateTime ldt = LocalDateTime.of(2024, 5, 19, 17, 5, 11);
    PostgresType.DATE.serializeAsText(PostgresType.DATE, buffer, ldt);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    String result = new String(data);
    assertThat(result).startsWith("2024-05-19 17:05:11");
  }

  @Test
  void serializeAsTextJSONObject() {
    Binary buffer = new Binary();
    JSONObject json = new JSONObject("{\"key\":\"value\"}");
    PostgresType.JSON.serializeAsText(PostgresType.JSON, buffer, json);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).contains("\"key\"").contains("\"value\"");
  }

  @Test
  void serializeAsTextMap() {
    Binary buffer = new Binary();
    Map<String, Object> map = new HashMap<>();
    map.put("key", "value");
    PostgresType.JSON.serializeAsText(PostgresType.JSON, buffer, map);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).contains("\"key\"").contains("\"value\"");
  }

  @Test
  void serializeAsTextCollectionOfIntegers() {
    Binary buffer = new Binary();
    List<Integer> list = Arrays.asList(1, 2, 3);
    PostgresType.ARRAY_INT.serializeAsText(PostgresType.ARRAY_INT, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{1,2,3}");
  }

  @Test
  void serializeAsTextCollectionOfFloats() {
    Binary buffer = new Binary();
    List<Float> list = Arrays.asList(1.5f, 2.5f);
    PostgresType.ARRAY_REAL.serializeAsText(PostgresType.ARRAY_REAL, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{1.5,2.5}");
  }

  @Test
  void serializeAsTextCollectionOfDoubles() {
    Binary buffer = new Binary();
    List<Double> list = Arrays.asList(1.5d, 2.5d);
    PostgresType.ARRAY_DOUBLE.serializeAsText(PostgresType.ARRAY_DOUBLE, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{1.5,2.5}");
  }

  @Test
  void serializeAsTextCollectionOfBooleans() {
    Binary buffer = new Binary();
    List<Boolean> list = Arrays.asList(true, false);
    PostgresType.ARRAY_BOOLEAN.serializeAsText(PostgresType.ARRAY_BOOLEAN, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{t,f}");
  }

  @Test
  void serializeAsTextBooleanArrayWritesTheNullElementAndOnlyBoolArraysUseTf() {
    // issue #12994: PostgreSQL writes a bool[] as {t,f} (a NULL element stays NULL); a Boolean inside text[] or json[] keeps its own text
    assertThat(PostgresType.ARRAY_BOOLEAN.toText(PostgresType.ARRAY_BOOLEAN, Arrays.asList(true, null, false))).isEqualTo("{t,NULL,f}");
    assertThat(PostgresType.ARRAY_TEXT.toText(PostgresType.ARRAY_TEXT, Arrays.asList(true, false))).isEqualTo("{true,false}");
    assertThat(PostgresType.ARRAY_JSON.toText(PostgresType.ARRAY_JSON, Arrays.asList(true, false))).isEqualTo("{true,false}");
    // and what is written is read back
    final String text = PostgresType.ARRAY_BOOLEAN.toText(PostgresType.ARRAY_BOOLEAN, Arrays.asList(true, null, false));
    assertThat((List<Object>) PostgresType.deserialize(PostgresType.ARRAY_BOOLEAN.code, 0, text.getBytes())).containsExactly(true, null, false);
  }

  @Test
  void serializeAsTextCollectionOfStrings() {
    Binary buffer = new Binary();
    List<String> list = Arrays.asList("hello", "world");
    PostgresType.ARRAY_TEXT.serializeAsText(PostgresType.ARRAY_TEXT, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{\"hello\",\"world\"}");
  }

  @Test
  void serializeAsTextCollectionOfCharacters() {
    Binary buffer = new Binary();
    List<Character> list = Arrays.asList('a', 'b');
    PostgresType.ARRAY_CHAR.serializeAsText(PostgresType.ARRAY_CHAR, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{\"a\",\"b\"}");
  }

  @Test
  void serializeAsTextCollectionAllNonNull() {
    Binary buffer = new Binary();
    List<Object> list = new ArrayList<>();
    list.add(1);
    list.add(2);
    list.add(3);
    PostgresType.ARRAY_INT.serializeAsText(PostgresType.ARRAY_INT, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{1,2,3}");
  }

  @Test
  void serializeAsTextCollectionWithNullElement() {
    // issue #6928: a null element must not throw NPE, it must render as the Postgres NULL literal
    Binary buffer = new Binary();
    List<Object> list = new ArrayList<>();
    list.add("a");
    list.add(null);
    PostgresType.ARRAY_TEXT.serializeAsText(PostgresType.ARRAY_TEXT, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{\"a\",NULL}");
  }

  @Test
  void serializeAsTextCollectionAllNullElements() {
    // issue #6928: a list with only null elements falls back to ARRAY_TEXT and must not throw
    Binary buffer = new Binary();
    List<Object> list = new ArrayList<>();
    list.add(null);
    PostgresType.ARRAY_TEXT.serializeAsText(PostgresType.ARRAY_TEXT, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{NULL}");
  }

  @Test
  void serializeAsTextEmptyCollection() {
    Binary buffer = new Binary();
    PostgresType.ARRAY_INT.serializeAsText(PostgresType.ARRAY_INT, buffer, new ArrayList<>());
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{}");
  }

  @Test
  void serializeAsTextPrimitiveIntArray() {
    Binary buffer = new Binary();
    int[] array = {1, 2, 3};
    PostgresType.ARRAY_INT.serializeAsText(PostgresType.ARRAY_INT, buffer, array);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{1,2,3}");
  }

  @Test
  void serializeAsTextPrimitiveLongArray() {
    Binary buffer = new Binary();
    long[] array = {100L, 200L};
    PostgresType.ARRAY_LONG.serializeAsText(PostgresType.ARRAY_LONG, buffer, array);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{100,200}");
  }

  @Test
  void serializeAsTextPrimitiveFloatArray() {
    Binary buffer = new Binary();
    float[] array = {1.5f, 2.5f};
    PostgresType.ARRAY_REAL.serializeAsText(PostgresType.ARRAY_REAL, buffer, array);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{1.5,2.5}");
  }

  @Test
  void serializeAsTextPrimitiveDoubleArray() {
    Binary buffer = new Binary();
    double[] array = {1.5d, 2.5d};
    PostgresType.ARRAY_DOUBLE.serializeAsText(PostgresType.ARRAY_DOUBLE, buffer, array);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{1.5,2.5}");
  }

  @Test
  void serializeAsTextPrimitiveShortArray() {
    Binary buffer = new Binary();
    short[] array = {10, 20};
    PostgresType.ARRAY_INT.serializeAsText(PostgresType.ARRAY_INT, buffer, array);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{10,20}");
  }

  @Test
  void serializeAsTextPrimitiveBooleanArray() {
    Binary buffer = new Binary();
    boolean[] array = {true, false};
    PostgresType.ARRAY_BOOLEAN.serializeAsText(PostgresType.ARRAY_BOOLEAN, buffer, array);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{t,f}");
  }

  @Test
  void serializeAsTextPrimitiveCharArray() {
    Binary buffer = new Binary();
    char[] array = {'a', 'b'};
    PostgresType.ARRAY_CHAR.serializeAsText(PostgresType.ARRAY_CHAR, buffer, array);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{\"a\",\"b\"}");
  }

  @Test
  @DisplayName("[#7801] a char[] survives the round trip through the array literal this enum writes and reads")
  @SuppressWarnings("unchecked")
  void characterArrayRoundTripsThroughItsOwnArrayLiteral() {
    // Single quotes are DATA inside a Postgres array literal, not element quoting, so {'a','b'} decoded back
    // to the three-character strings 'a' and 'b' - this enum's own encoder and decoder disagreeing is the
    // cleanest proof the literal was wrong. The comma and the double quote are exercised too: both would end
    // an element early if the character were appended bare instead of quoted and escaped.
    final char[] array = { 'a', ',', '"', '\\' };
    final Binary buffer = new Binary();
    PostgresType.ARRAY_CHAR.serializeAsText(PostgresType.ARRAY_CHAR, buffer, array);
    buffer.flip();
    final byte[] data = new byte[buffer.getInt()];
    buffer.getByteBuffer().get(data);

    final Object decoded = PostgresType.deserialize(PostgresType.ARRAY_CHAR.code, 0, data);
    assertThat(decoded).isInstanceOf(List.class);
    assertThat((List<Character>) decoded).containsExactly('a', ',', '"', '\\');
  }

  @Test
  void serializeAsTextPrimitiveByteArray() {
    Binary buffer = new Binary();
    byte[] array = {1, 2, 3};
    PostgresType.ARRAY_CHAR.serializeAsText(PostgresType.ARRAY_CHAR, buffer, array);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{1,2,3}");
  }

  @Test
  void serializeAsTextObjectArray() {
    Binary buffer = new Binary();
    String[] array = {"hello", "world"};
    PostgresType.ARRAY_TEXT.serializeAsText(PostgresType.ARRAY_TEXT, buffer, array);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{\"hello\",\"world\"}");
  }

  @Test
  void serializeAsTextCollectionOfMaps() {
    Binary buffer = new Binary();
    List<Map<String, Object>> list = new ArrayList<>();
    Map<String, Object> map = new HashMap<>();
    map.put("key", "value");
    list.add(map);
    PostgresType.JSON.serializeAsText(PostgresType.JSON, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    String result = new String(data);
    assertThat(result).isEqualTo("[{\"key\":\"value\"}]");
  }

  @Test
  void serializeAsTextCollectionOfJSONObjects() {
    Binary buffer = new Binary();
    List<JSONObject> list = Arrays.asList(new JSONObject("{\"a\":1}"));
    PostgresType.JSON.serializeAsText(PostgresType.JSON, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    String result = new String(data);
    assertThat(result).isEqualTo("[{\"a\":1}]");
  }

  @Test
  void serializeAsTextCollectionOfDates() {
    Binary buffer = new Binary();
    List<Date> list = Arrays.asList(new Date(1716138311000L));
    PostgresType.ARRAY_TEXT.serializeAsText(PostgresType.ARRAY_TEXT, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    String result = new String(data);
    assertThat(result).matches("\\{\"\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}\\.\\d+\"\\}");
  }

  @Test
  void serializeAsTextCollectionOfLocalDateTimes() {
    Binary buffer = new Binary();
    List<LocalDateTime> list = Arrays.asList(LocalDateTime.of(2024, 5, 19, 17, 5, 11));
    PostgresType.ARRAY_TEXT.serializeAsText(PostgresType.ARRAY_TEXT, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    String result = new String(data);
    assertThat(result).contains("2024-05-19");
  }

  /**
   * Issue #5365/#5366: a list of nested collections is announced as a json document, so it travels as a plain
   * JSON array. The nested "{{1,2},{3,4}}" literal announced one dimension and carried two, and the later
   * json[] form forced every element through a quoted, escaped string.
   */
  @Test
  void serializeAsTextNestedCollections() {
    Binary buffer = new Binary();
    List<List<Integer>> list = Arrays.asList(Arrays.asList(1, 2), Arrays.asList(3, 4));
    PostgresType.JSON.serializeAsText(PostgresType.JSON, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    String result = new String(data);
    assertThat(result).isEqualTo("[[1,2],[3,4]]");
  }

  /**
   * Issue #5365/#5366: a nested Java array is serialized like a nested collection.
   */
  @Test
  void serializeAsTextNestedArrays() {
    Binary buffer = new Binary();
    List<int[]> list = Arrays.asList(new int[] { 1, 2 }, new int[] { 3, 4 });
    PostgresType.JSON.serializeAsText(PostgresType.JSON, buffer, list);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    String result = new String(data);
    assertThat(result).isEqualTo("[[1,2],[3,4]]");
  }

  /**
   * Issue #5366: a list of documents is a json array, not a json[] whose elements are escaped strings. JDBC
   * clients (DataGrip/PhpStorm, DbVisualizer) showed the escaped text of the array literal instead of the
   * documents.
   */
  @Test
  void serializeAsTextListOfDocumentsIsPlainJsonArray() {
    Binary buffer = new Binary();
    final JSONObject inner = new JSONObject().put("@type", "Product").put("name", "transistor");
    final JSONObject outer = new JSONObject().put("embedded_list", new JSONArray().put(inner)).put("@type", "Product")
        .put("name", "CPU");
    PostgresType.JSON.serializeAsText(PostgresType.JSON, buffer, List.of(outer));
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    final String result = new String(data);
    assertThat(result).doesNotContain("\\");
    assertThat(new JSONArray(result).getJSONObject(0).getJSONArray("embedded_list").getJSONObject(0).getString("name"))
        .isEqualTo("transistor");
  }

  /**
   * Issue #5366: the json array sent to the client must be accepted back as a parameter, as a List.
   */
  @Test
  void deserializeJsonArrayText() {
    final Object result = PostgresType.deserialize(PostgresType.JSON.code, 0, "[{\"name\":\"CPU\"}]".getBytes());
    assertThat(result).isInstanceOf(List.class);
    assertThat(((List<?>) result)).hasSize(1);
    assertThat(PostgresType.deserialize(PostgresType.JSON.code, 0, "{\"name\":\"CPU\"}".getBytes()))
        .isInstanceOf(JSONObject.class);
  }

  /**
   * Issue #5366: inside a quoted array element the backslash is itself an escape character, so it must be
   * doubled. Escaping only the quote made "C:\temp" arrive as "C:temp".
   */
  @Test
  void serializeAsTextEscapesBackslashesAndQuotes() {
    Binary buffer = new Binary();
    PostgresType.ARRAY_TEXT.serializeAsText(PostgresType.ARRAY_TEXT, buffer, List.of("say \"hi\" C:\\temp"));
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{\"say \\\"hi\\\" C:\\\\temp\"}");
  }

  /**
   * Issue #5366: a JSON document nested in an array element is quoted twice, once by JSON and once by the array
   * literal. Without doubling the backslash the JSON was truncated at its first escaped quote.
   */
  @Test
  void serializeAsTextEscapesNestedJsonQuotes() {
    Binary buffer = new Binary();
    final JSONObject json = new JSONObject().put("name", "say \"hi\"");
    PostgresType.ARRAY_JSON.serializeAsText(PostgresType.ARRAY_JSON, buffer, List.of(json));
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("{\"{\\\"name\\\":\\\"say \\\\\\\"hi\\\\\\\"\\\"}\"}");
  }

  /**
   * Issue #5366: the inbound parser must undo the array-literal escaping, otherwise a client sending a value
   * with a quote or a backslash got a truncated or mangled element back.
   */
  @Test
  void parseArrayTextUnescapesQuotesAndBackslashes() {
    final Object result = PostgresType.deserialize(PostgresType.ARRAY_TEXT.code, 0,
        "{\"say \\\"hi\\\" C:\\\\temp\",\"plain\"}".getBytes());
    assertThat((List<Object>) result).containsExactly("say \"hi\" C:\\temp", "plain");
  }

  // ==================== isArrayType Tests ====================

  @Test
  void isArrayTypeTrue() {
    assertThat(PostgresType.ARRAY_INT.isArrayType()).isTrue();
    assertThat(PostgresType.ARRAY_LONG.isArrayType()).isTrue();
    assertThat(PostgresType.ARRAY_DOUBLE.isArrayType()).isTrue();
    assertThat(PostgresType.ARRAY_REAL.isArrayType()).isTrue();
    assertThat(PostgresType.ARRAY_TEXT.isArrayType()).isTrue();
    assertThat(PostgresType.ARRAY_BOOLEAN.isArrayType()).isTrue();
    assertThat(PostgresType.ARRAY_CHAR.isArrayType()).isTrue();
    assertThat(PostgresType.ARRAY_JSON.isArrayType()).isTrue();
  }

  @Test
  void isArrayTypeFalse() {
    assertThat(PostgresType.INTEGER.isArrayType()).isFalse();
    assertThat(PostgresType.LONG.isArrayType()).isFalse();
    assertThat(PostgresType.VARCHAR.isArrayType()).isFalse();
    assertThat(PostgresType.TEXT.isArrayType()).isFalse();
    assertThat(PostgresType.BOOLEAN.isArrayType()).isFalse();
    assertThat(PostgresType.DATE.isArrayType()).isFalse();
    assertThat(PostgresType.JSON.isArrayType()).isFalse();
    assertThat(PostgresType.REAL.isArrayType()).isFalse();
    assertThat(PostgresType.DOUBLE.isArrayType()).isFalse();
    assertThat(PostgresType.SMALLINT.isArrayType()).isFalse();
    assertThat(PostgresType.CHAR.isArrayType()).isFalse();
  }

  // ==================== getArrayTypeForElementType Tests ====================

  @Test
  void getArrayTypeForElementTypeInteger() {
    assertThat(PostgresType.getArrayTypeForElementType(1)).isEqualTo(PostgresType.ARRAY_INT);
    assertThat(PostgresType.getArrayTypeForElementType(Integer.valueOf(1))).isEqualTo(PostgresType.ARRAY_INT);
  }

  @Test
  void getArrayTypeForElementTypeShort() {
    assertThat(PostgresType.getArrayTypeForElementType((short) 1)).isEqualTo(PostgresType.ARRAY_INT);
    assertThat(PostgresType.getArrayTypeForElementType(Short.valueOf((short) 1))).isEqualTo(PostgresType.ARRAY_INT);
  }

  @Test
  void getArrayTypeForElementTypeByte() {
    assertThat(PostgresType.getArrayTypeForElementType((byte) 1)).isEqualTo(PostgresType.ARRAY_INT);
    assertThat(PostgresType.getArrayTypeForElementType(Byte.valueOf((byte) 1))).isEqualTo(PostgresType.ARRAY_INT);
  }

  @Test
  void getArrayTypeForElementTypeLong() {
    assertThat(PostgresType.getArrayTypeForElementType(1L)).isEqualTo(PostgresType.ARRAY_LONG);
    assertThat(PostgresType.getArrayTypeForElementType(Long.valueOf(1L))).isEqualTo(PostgresType.ARRAY_LONG);
  }

  @Test
  void getArrayTypeForElementTypeFloat() {
    assertThat(PostgresType.getArrayTypeForElementType(1.0f)).isEqualTo(PostgresType.ARRAY_REAL);
    assertThat(PostgresType.getArrayTypeForElementType(Float.valueOf(1.0f))).isEqualTo(PostgresType.ARRAY_REAL);
  }

  @Test
  void getArrayTypeForElementTypeDouble() {
    assertThat(PostgresType.getArrayTypeForElementType(1.0d)).isEqualTo(PostgresType.ARRAY_DOUBLE);
    assertThat(PostgresType.getArrayTypeForElementType(Double.valueOf(1.0d))).isEqualTo(PostgresType.ARRAY_DOUBLE);
  }

  @Test
  void getArrayTypeForElementTypeBoolean() {
    assertThat(PostgresType.getArrayTypeForElementType(true)).isEqualTo(PostgresType.ARRAY_BOOLEAN);
    assertThat(PostgresType.getArrayTypeForElementType(Boolean.FALSE)).isEqualTo(PostgresType.ARRAY_BOOLEAN);
  }

  @Test
  void getArrayTypeForElementTypeString() {
    assertThat(PostgresType.getArrayTypeForElementType("hello")).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  @Test
  void getArrayTypeForElementTypeJSONObject() {
    assertThat(PostgresType.getArrayTypeForElementType(new JSONObject())).isEqualTo(PostgresType.JSON);
  }

  @Test
  void getArrayTypeForElementTypeMap() {
    assertThat(PostgresType.getArrayTypeForElementType(new HashMap<>())).isEqualTo(PostgresType.JSON);
  }

  /**
   * Issue #5365: a nested collection or array is an opaque document for Postgres, which has no ragged or mixed
   * arrays, so the enclosing list must be advertised as json[].
   */
  @Test
  void getArrayTypeForElementTypeNestedCollection() {
    assertThat(PostgresType.getArrayTypeForElementType(List.of(1, 2))).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getArrayTypeForElementType(new ArrayList<>())).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getArrayTypeForElementType(new int[] { 1, 2 })).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getArrayTypeForElementType(new String[] { "a" })).isEqualTo(PostgresType.JSON);
  }

  /**
   * Issue #5365: the schema path must agree with the value path, otherwise the OID of a "LIST OF LIST" column
   * would depend on whether the result set happens to carry a sample element.
   */
  @Test
  void getTypeFromArcadeListOfListIsJsonArray() {
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "List")).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "Float[]")).isEqualTo(PostgresType.JSON);
    // A list of scalars is unaffected.
    assertThat(PostgresType.getTypeFromArcade(Type.LIST, "String")).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  @Test
  void getArrayTypeForElementTypeUnknown() {
    // For unknown types, default to ARRAY_TEXT
    assertThat(PostgresType.getArrayTypeForElementType(new Object())).isEqualTo(PostgresType.ARRAY_TEXT);
  }

  // ==================== Type Code and Properties Tests ====================

  @Test
  void typeCodesAreCorrect() {
    assertThat(PostgresType.SMALLINT.code).isEqualTo(21);
    assertThat(PostgresType.INTEGER.code).isEqualTo(23);
    assertThat(PostgresType.LONG.code).isEqualTo(20);
    assertThat(PostgresType.REAL.code).isEqualTo(700);
    assertThat(PostgresType.DOUBLE.code).isEqualTo(701);
    assertThat(PostgresType.CHAR.code).isEqualTo(18);
    assertThat(PostgresType.BOOLEAN.code).isEqualTo(16);
    assertThat(PostgresType.DATE.code).isEqualTo(1082);
    assertThat(PostgresType.VARCHAR.code).isEqualTo(1043);
    assertThat(PostgresType.TEXT.code).isEqualTo(25);
    assertThat(PostgresType.BPCHAR.code).isEqualTo(1042);
    assertThat(PostgresType.JSON.code).isEqualTo(114);
    assertThat(PostgresType.ARRAY_INT.code).isEqualTo(1007);
    assertThat(PostgresType.ARRAY_LONG.code).isEqualTo(1016);
    assertThat(PostgresType.ARRAY_REAL.code).isEqualTo(1021);
    assertThat(PostgresType.ARRAY_DOUBLE.code).isEqualTo(1022);
    assertThat(PostgresType.ARRAY_TEXT.code).isEqualTo(1009);
    assertThat(PostgresType.ARRAY_BOOLEAN.code).isEqualTo(1000);
    assertThat(PostgresType.ARRAY_CHAR.code).isEqualTo(1002);
    assertThat(PostgresType.ARRAY_JSON.code).isEqualTo(199);
  }

  @Test
  void typeSizesAreCorrect() {
    assertThat(PostgresType.SMALLINT.size).isEqualTo(2);
    assertThat(PostgresType.INTEGER.size).isEqualTo(4);
    assertThat(PostgresType.LONG.size).isEqualTo(8);
    assertThat(PostgresType.REAL.size).isEqualTo(4);
    assertThat(PostgresType.DOUBLE.size).isEqualTo(8);
    assertThat(PostgresType.CHAR.size).isEqualTo(1);
    assertThat(PostgresType.BOOLEAN.size).isEqualTo(1);
    assertThat(PostgresType.DATE.size).isEqualTo(4);
    assertThat(PostgresType.TIMESTAMP.size).isEqualTo(8);
    assertThat(PostgresType.VARCHAR.size).isEqualTo(-1); // variable
    assertThat(PostgresType.TEXT.size).isEqualTo(-1); // variable
    assertThat(PostgresType.JSON.size).isEqualTo(-1); // variable
    // Arrays are variable length
    assertThat(PostgresType.ARRAY_INT.size).isEqualTo(-1);
    assertThat(PostgresType.ARRAY_TEXT.size).isEqualTo(-1);
  }

  // ==================== Defensive serializeAsBinary coercion ====================
  // Schemaless documents can hold values whose runtime Java type does not match the column type
  // advertised in RowDescription (the announcement is derived from the first row). The Postgres
  // wire protocol fixes one format code per column for the whole result, so the binary serializer
  // must coerce mismatched values rather than throwing.

  @Test
  void serializeAsBinaryIntegerCoercesNumericString() {
    final Binary buffer = new Binary();
    PostgresType.INTEGER.serializeAsBinary(PostgresType.INTEGER, buffer, "12345");
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(4);
    assertThat(buffer.getInt()).isEqualTo(12345);
  }

  @Test
  void serializeAsBinaryLongCoercesNumericString() {
    final Binary buffer = new Binary();
    PostgresType.LONG.serializeAsBinary(PostgresType.LONG, buffer, "9876543210");
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(8);
    assertThat(buffer.getLong()).isEqualTo(9876543210L);
  }

  @Test
  void serializeAsBinaryDoubleCoercesNumericString() {
    final Binary buffer = new Binary();
    PostgresType.DOUBLE.serializeAsBinary(PostgresType.DOUBLE, buffer, "3.14159");
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(8);
    assertThat(Double.longBitsToDouble(buffer.getLong())).isEqualTo(3.14159d);
  }

  @Test
  void serializeAsBinaryBooleanCoercesString() {
    final Binary t = new Binary();
    PostgresType.BOOLEAN.serializeAsBinary(PostgresType.BOOLEAN, t, "t");
    t.flip();
    assertThat(t.getInt()).isEqualTo(1);
    assertThat(t.getByte()).isEqualTo((byte) 1);

    final Binary f = new Binary();
    PostgresType.BOOLEAN.serializeAsBinary(PostgresType.BOOLEAN, f, "false");
    f.flip();
    assertThat(f.getInt()).isEqualTo(1);
    assertThat(f.getByte()).isEqualTo((byte) 0);
  }

  @Test
  void serializeAsBinaryBooleanCoercesNumber() {
    final Binary t = new Binary();
    PostgresType.BOOLEAN.serializeAsBinary(PostgresType.BOOLEAN, t, 1);
    t.flip();
    assertThat(t.getInt()).isEqualTo(1);
    assertThat(t.getByte()).isEqualTo((byte) 1);

    final Binary f = new Binary();
    PostgresType.BOOLEAN.serializeAsBinary(PostgresType.BOOLEAN, f, 0);
    f.flip();
    assertThat(f.getInt()).isEqualTo(1);
    assertThat(f.getByte()).isEqualTo((byte) 0);
  }

  /**
   * A number is false only when it is 0: intValue() kept the low 32 bits of a LONG and truncated the fraction of a
   * DOUBLE, so 4294967296 and 0.5 went out as false (issue #15241).
   */
  @Test
  void serializeAsBinaryBooleanReadsAnyNonZeroNumberAsTrue() {
    for (final Object value : new Object[] { 4294967296L, Long.MIN_VALUE, 0.5d, -0.5d, BigInteger.ONE.shiftLeft(32), new BigDecimal("0.1") }) {
      final Binary buffer = new Binary();
      PostgresType.BOOLEAN.serializeAsBinary(PostgresType.BOOLEAN, buffer, value);
      buffer.flip();
      assertThat(buffer.getInt()).isEqualTo(1);
      assertThat(buffer.getByte()).as("binary bool of %s (%s)", value, value.getClass().getSimpleName()).isEqualTo((byte) 1);
    }
    for (final Object value : new Object[] { 0L, 0d, BigInteger.ZERO, new BigDecimal("0.00") }) {
      final Binary buffer = new Binary();
      PostgresType.BOOLEAN.serializeAsBinary(PostgresType.BOOLEAN, buffer, value);
      buffer.flip();
      assertThat(buffer.getInt()).isEqualTo(1);
      assertThat(buffer.getByte()).as("binary bool of %s (%s)", value, value.getClass().getSimpleName()).isEqualTo((byte) 0);
    }
  }

  @Test
  void serializeAsBinaryDateCoercesIsoString() {
    final Binary buffer = new Binary();
    PostgresType.DATE.serializeAsBinary(PostgresType.DATE, buffer, "2024-08-22");
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(4);
    final byte[] bytes = new byte[4];
    buffer.getByteBuffer().get(bytes);
    final Object decoded = PostgresType.deserialize(PostgresType.DATE.code, 1, bytes);
    assertThat(decoded).isEqualTo(LocalDate.of(2024, 8, 22));
  }

  @Test
  void serializeAsBinaryTimestampCoercesString() {
    final Binary buffer = new Binary();
    PostgresType.TIMESTAMP.serializeAsBinary(PostgresType.TIMESTAMP, buffer, "2024-08-22 14:30:45.123456");
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(8);
    final byte[] bytes = new byte[8];
    buffer.getByteBuffer().get(bytes);
    final Object decoded = PostgresType.deserialize(PostgresType.TIMESTAMP.code, 1, bytes);
    assertThat(decoded).isEqualTo(LocalDateTime.of(2024, 8, 22, 14, 30, 45, 123_456_000));
  }

  @Test
  void serializeAsBinaryTimestampTruncatesSubMicrosecondNanos() {
    // PostgreSQL timestamp has microsecond resolution. Sub-microsecond nanos are intentionally
    // dropped on the wire, so a value with 123_456_789 nanos round-trips as 123_456_000.
    final LocalDateTime input = LocalDateTime.of(2024, 8, 22, 14, 30, 45, 123_456_789);

    final Binary buffer = new Binary();
    PostgresType.TIMESTAMP.serializeAsBinary(PostgresType.TIMESTAMP, buffer, input);
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(8);

    final byte[] bytes = new byte[8];
    buffer.getByteBuffer().get(bytes);
    final Object decoded = PostgresType.deserialize(PostgresType.TIMESTAMP.code, 1, bytes);
    assertThat(decoded).isEqualTo(LocalDateTime.of(2024, 8, 22, 14, 30, 45, 123_456_000));
  }

  @Test
  void serializeAsBinaryTimestampPre2000RoundTrip() {
    // 1999-12-31T23:59:59.999999 - exercises the nanos < 0 borrow branch in deserializeBinary.
    final LocalDateTime ldt = LocalDateTime.of(1999, 12, 31, 23, 59, 59, 999_999_000);

    final Binary buffer = new Binary();
    PostgresType.TIMESTAMP.serializeAsBinary(PostgresType.TIMESTAMP, buffer, ldt);
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(8);

    final byte[] bytes = new byte[8];
    buffer.getByteBuffer().get(bytes);
    final Object decoded = PostgresType.deserialize(PostgresType.TIMESTAMP.code, 1, bytes);
    assertThat(decoded).isEqualTo(ldt);
  }

  // ==================== Text parser edge cases ====================

  @Test
  void parseBooleanTextNullThrows() {
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.BOOLEAN.code, 0,
        new byte[0])) // empty string after charset decode goes to switch and falls through
        .isInstanceOf(PostgresProtocolException.class);
  }

  @Test
  void parseBooleanTextAcceptsCanonicalForms() {
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "t".getBytes())).isEqualTo(Boolean.TRUE);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "true".getBytes())).isEqualTo(Boolean.TRUE);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "yes".getBytes())).isEqualTo(Boolean.TRUE);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "1".getBytes())).isEqualTo(Boolean.TRUE);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "f".getBytes())).isEqualTo(Boolean.FALSE);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "false".getBytes())).isEqualTo(Boolean.FALSE);
    assertThat(PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "0".getBytes())).isEqualTo(Boolean.FALSE);
  }

  @Test
  void parseBooleanTextRejectsUnknown() {
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.BOOLEAN.code, 0, "maybe".getBytes()))
        .isInstanceOf(PostgresProtocolException.class);
  }

  @Test
  void parseTimestampTextAcceptsIso() {
    final Object decoded = PostgresType.deserialize(PostgresType.TIMESTAMP.code, 0,
        "2024-06-15 12:30:45".getBytes());
    assertThat(decoded).isEqualTo(LocalDateTime.of(2024, 6, 15, 12, 30, 45));
  }

  @Test
  void parseTimestampTextAcceptsOffset() {
    // Postgres servers/clients can send timestamps with offset suffix - the parser must accept
    // ISO_OFFSET_DATE_TIME and reduce to LocalDateTime for the schema-less binding path.
    final Object decoded = PostgresType.deserialize(PostgresType.TIMESTAMP.code, 0,
        "2024-06-15 12:30:45+00:00".getBytes());
    assertThat(decoded).isEqualTo(LocalDateTime.of(2024, 6, 15, 12, 30, 45));
  }

  @Test
  void parseDateTextRejectsNonIso() {
    // Removed legacy Long.parseLong fallback - epoch-millis strings are no longer accepted.
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.DATE.code, 0,
        "1716138311000".getBytes()))
        // the client's value, refused as one with the parse failure as its cause, which the wire answers 22007 (issue #11314)
        .isInstanceOf(IllegalArgumentException.class)
        .hasCauseInstanceOf(DateTimeParseException.class);
  }

  // ==================== BYTEA Tests (issue #6411) ====================

  @Test
  void byteaCarriesPostgresOwnCatalogIdentity() {
    // The OID, name and array type PostgreSQL itself uses: a client resolves the OID it was handed in
    // RowDescription against these, so anything else resolves to a different type or to nothing.
    assertThat(PostgresType.BYTEA.code).isEqualTo(17);
    assertThat(PostgresType.BYTEA.typeName).isEqualTo("bytea");
    assertThat(PostgresType.BYTEA.arrayCode).isEqualTo(1001);
    assertThat(PostgresType.BYTEA.elementCode).isEqualTo(0);
    assertThat(PostgresType.BYTEA.isArrayType()).isFalse();
    // Announced with its own OID rather than collapsed to varchar, which is what makes a client call
    // getBytes() on it instead of decoding arbitrary bytes as text.
    assertThat(PostgresType.BYTEA.isNativeScalarType()).isTrue();
  }

  @Test
  void serializeAsTextByteArrayUsesTheHexFormat() {
    Binary buffer = new Binary();
    PostgresType.BYTEA.serializeAsText(PostgresType.BYTEA, buffer, new byte[] { 0x00, 0x01, (byte) 0xFF, 0x7F });
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("\\x0001ff7f");
  }

  @Test
  void serializeAsTextEmptyByteArrayIsTheEmptyHexString() {
    Binary buffer = new Binary();
    PostgresType.BYTEA.serializeAsText(PostgresType.BYTEA, buffer, new byte[0]);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("\\x");
  }

  @Test
  void getTypeForValueArcadeBinary() {
    assertThat(PostgresType.getTypeForValue(new Binary(new byte[] { 1, 2 }))).isEqualTo(PostgresType.BYTEA);
  }

  @Test
  void serializeAsTextArcadeBinaryUsesTheHexFormat() {
    Binary buffer = new Binary();
    PostgresType.BYTEA.serializeAsText(PostgresType.BYTEA, buffer, new Binary(new byte[] { 0x0A, 0x0B }));
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);
    assertThat(new String(data)).isEqualTo("\\x0a0b");
  }

  @Test
  void serializeAsBinaryByteArrayIsTheRawBytes() {
    Binary buffer = new Binary();
    PostgresType.BYTEA.serializeAsBinary(PostgresType.BYTEA, buffer, new byte[] { 1, 2, 3 });
    buffer.flip();
    assertThat(buffer.getInt()).isEqualTo(3);
    byte[] data = new byte[3];
    buffer.getByteBuffer().get(data);
    assertThat(data).isEqualTo(new byte[] { 1, 2, 3 });
  }

  @Test
  void deserializeByteaFromHexText() {
    Object result = PostgresType.deserialize(PostgresType.BYTEA.code, 0, "\\x0001ff7f".getBytes());
    assertThat(result).isInstanceOf(byte[].class);
    assertThat((byte[]) result).isEqualTo(new byte[] { 0x00, 0x01, (byte) 0xFF, 0x7F });
  }

  @Test
  void deserializeByteaFromEscapeText() {
    // The pre-9.0 output format, which PostgreSQL still accepts on input and some clients still send.
    Object result = PostgresType.deserialize(PostgresType.BYTEA.code, 0, "ab\\000\\\\c".getBytes());
    assertThat((byte[]) result).isEqualTo(new byte[] { 'a', 'b', 0, '\\', 'c' });
  }

  @Test
  void deserializeByteaFromBinary() {
    final byte[] payload = new byte[] { 5, 6, 7 };
    Object result = PostgresType.deserialize(PostgresType.BYTEA.code, 1, payload);
    assertThat((byte[]) result).isEqualTo(payload);
  }

  @Test
  void deserializeByteaRejectsMalformedHex() {
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.BYTEA.code, 0, "\\x0".getBytes()))
        .isInstanceOf(PostgresProtocolException.class);
    assertThatThrownBy(() -> PostgresType.deserialize(PostgresType.BYTEA.code, 0, "\\xzz".getBytes()))
        .isInstanceOf(PostgresProtocolException.class);
  }

  // Regression: #11838
  @Test
  void uuidParameterAcceptsEverySpellingPostgresAccepts() {
    final String canonical = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    // the spellings PostgreSQL's uuid input documents, hyphens after any group of four digits included
    for (final String spelling : new String[] { "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
        "a0eebc999c0b4ef8bb6d6bb9bd380a11", "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11", "{a0eebc99-9c0b4ef8-bb6d6bb9-bd380a11}",
        canonical })
      assertThat(PostgresType.deserialize(2950, 0, spelling.getBytes(StandardCharsets.UTF_8))).as(spelling).isEqualTo(canonical);
  }

  // Regression: #11838
  @Test
  void uuidParameterRejectsWhatPostgresRejects() {
    for (final String spelling : new String[] { "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
        "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}}", "{{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}", "a0eeb-c99-9c0b-4ef8-bb6d-6bb9bd380a11",
        "a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11", "-a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11-",
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a111", "g0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        " a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1\u0663", "", "{}" })
      assertThatThrownBy(() -> PostgresType.deserialize(2950, 0, spelling.getBytes(StandardCharsets.UTF_8))).as(spelling)
          .isInstanceOf(PostgresProtocolException.class);
  }

  // Regression: #11838
  @Test
  void uuidParameterReadsTheSixteenBytesOfTheBinaryFormat() {
    final ByteBuffer bytes = ByteBuffer.allocate(16).putLong(0xa0eebc999c0b4ef8L).putLong(0xbb6d6bb9bd380a11L);
    assertThat(PostgresType.deserialize(2950, 1, bytes.array())).isEqualTo("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
    assertThatThrownBy(() -> PostgresType.deserialize(2950, 1, new byte[15])).isInstanceOf(PostgresProtocolException.class);
  }

  @Test
  void byteaRoundTripsThroughItsOwnTextFormat() {
    final byte[] payload = new byte[256];
    for (int i = 0; i < payload.length; i++)
      payload[i] = (byte) i;

    Binary buffer = new Binary();
    PostgresType.BYTEA.serializeAsText(PostgresType.BYTEA, buffer, payload);
    buffer.flip();
    int length = buffer.getInt();
    byte[] data = new byte[length];
    buffer.getByteBuffer().get(data);

    assertThat((byte[]) PostgresType.deserialize(PostgresType.BYTEA.code, 0, data)).isEqualTo(payload);
  }

  /**
   * Issue #10592: typarray and typelem are pointers into pg_type, so each one names a type this protocol has, and the two point at
   * each other. Six scalars named an array type no constant carried.
   */
  @Test
  void everyArrayAndElementCodeNamesATypeThatPointsBack() {
    for (final PostgresType type : PostgresType.values()) {
      if (type.arrayCode != 0) {
        assertThat(PostgresType.byCode(type.arrayCode)).as("the array type of %s", type.typeName).isNotNull();
        assertThat(PostgresType.byCode(type.arrayCode).elementCode).as("the element of the array of %s", type.typeName)
            .isEqualTo(type.code);
      }
      if (type.elementCode != 0)
        assertThat(PostgresType.byCode(type.elementCode)).as("the element type of %s", type.typeName).isNotNull();
      // only an array is its element's array: name and int2vector name an element too, "char" and int2 (issue #12449)
      if (type.isArrayType())
        assertThat(PostgresType.byCode(type.elementCode).arrayCode).as("the array of the element of %s", type.typeName)
            .isEqualTo(type.code);
      final boolean namesAnElementWithoutBeingAnArray = type == PostgresType.NAME || type == PostgresType.INT2VECTOR;
      assertThat(type.isArrayType()).as(type.typeName).isEqualTo(type.elementCode != 0 && !namesAnElementWithoutBeingAnArray);
    }
  }

  /** A binary varchar[] parameter, the one pgjdbc binds for {@code createArrayOf("varchar", ...)}, is read (issue #10592). */
  @Test
  void aBinaryVarcharArrayParameterIsRead() {
    final Binary buffer = new Binary();
    PostgresType.ARRAY_VARCHAR.serializeAsBinary(PostgresType.ARRAY_VARCHAR, buffer, List.of("a", "bc"));
    buffer.flip();
    final byte[] data = new byte[buffer.getInt()];
    buffer.getByteBuffer().get(data);

    assertThat(PostgresType.deserialize(PostgresType.ARRAY_VARCHAR.code, 1, data)).isEqualTo(List.of("a", "bc"));
  }

  @Test
  void byNameAnswersBothSpellingsPostgreSqlAcceptsForAType() {
    // A client writing 'integer'::regtype means the type one writing 'int4'::regtype means, so both spellings
    // have to reach the same row (issue #7180).
    for (final PostgresType type : PostgresType.values())
      assertThat(PostgresType.byName(type.typeName)).as(type.typeName).isSameAs(type);

    assertThat(PostgresType.byName("integer")).isSameAs(PostgresType.INTEGER);
    assertThat(PostgresType.byName("INTEGER")).isSameAs(PostgresType.INTEGER);
    assertThat(PostgresType.byName("bigint")).isSameAs(PostgresType.LONG);
    assertThat(PostgresType.byName("double precision")).isSameAs(PostgresType.DOUBLE);
    assertThat(PostgresType.byName("character varying")).isSameAs(PostgresType.VARCHAR);
    assertThat(PostgresType.byName("decimal")).isSameAs(PostgresType.NUMERIC);

    // "char" and character are different types in PostgreSQL, and the aliases must not merge them.
    assertThat(PostgresType.byName("char")).isSameAs(PostgresType.CHAR);
    assertThat(PostgresType.byName("character")).isSameAs(PostgresType.BPCHAR);

    assertThat(PostgresType.byName("hstore")).as("a type this protocol cannot produce").isNull();
    assertThat(PostgresType.byName(null)).isNull();
  }

  /**
   * Issue #9913: a Cypher path is a TraversalPath. It travels as the {_type, nodes, relationships, length} JSON object a
   * procedure's path always had, not as its toString().
   */
  @Test
  void pathIsSentAsJson() {
    final TraversalPath path = new TraversalPath();
    assertThat(PostgresType.getTypeForValue(path)).isEqualTo(PostgresType.JSON);
    assertThat(PostgresType.getArrayTypeForElementType(path)).isEqualTo(PostgresType.JSON);
    final JSONObject json = new JSONObject(PostgresType.JSON.toText(PostgresType.JSON, path));
    assertThat(json.getString("_type")).isEqualTo("path");
    assertThat(json.getInt("length")).isEqualTo(0);

    // the element of a binary json[] array is the same object, not the path's toString()
    final Binary buffer = new Binary();
    PostgresType.ARRAY_JSON.serializeAsBinary(PostgresType.ARRAY_JSON, buffer, List.of(path));
    final String written = new String(buffer.toByteArray(), StandardCharsets.UTF_8);
    assertThat(written).contains("\"_type\":\"path\"");
  }

  /**
   * Issue #11955: a Cypher date, time or datetime is typed and written as the {@code java.time} value it wraps, so a property read
   * through Cypher travels as the type and text SQL gives the same property. Each case pairs the Cypher value with its wrapped value.
   */
  @Nested
  class CypherTemporalValues {
    private final LocalDate     localDate     = LocalDate.of(2024, 2, 29);
    private final LocalDateTime localDateTime = LocalDateTime.of(2024, 2, 29, 13, 14, 15, 123_000_000);
    private final ZonedDateTime zonedDateTime = ZonedDateTime.of(localDateTime, ZoneOffset.UTC);
    private final LocalTime     localTime     = LocalTime.of(10, 0);
    private final OffsetTime    offsetTime    = OffsetTime.of(localTime, ZoneOffset.ofHours(1));

    private Object[][] pairs() {
      return new Object[][] { { new CypherDate(localDate), localDate }, { new CypherLocalDateTime(localDateTime), localDateTime },
          { new CypherDateTime(zonedDateTime), zonedDateTime }, { new CypherLocalTime(localTime), localTime },
          { new CypherTime(offsetTime), offsetTime } };
    }

    // Regression: #11955
    @Test
    void aDateAndALocalDateTimeAreTypedAsDateAndTimestamp() {
      assertThat(PostgresType.getTypeForValue(new CypherDate(localDate))).isEqualTo(PostgresType.DATE);
      assertThat(PostgresType.getTypeForValue(new CypherLocalDateTime(localDateTime))).isEqualTo(PostgresType.TIMESTAMP);
    }

    // Regression: #11955
    @Test
    void everyWrapperIsTypedAsItsWrappedValueIs() {
      for (final Object[] pair : pairs())
        assertThat(PostgresType.getTypeForValue(pair[0])).as(pair[0].getClass().getSimpleName())
            .isEqualTo(PostgresType.getTypeForValue(pair[1]));
    }

    // Regression: #11955
    @Test
    void everyWrapperIsWrittenAsTextAsItsWrappedValueIs() {
      for (final Object[] pair : pairs()) {
        final PostgresType type = PostgresType.getTypeForValue(pair[0]);
        assertThat(type.toText(type, pair[0])).as(pair[0].getClass().getSimpleName()).isEqualTo(type.toText(type, pair[1]));
      }
      assertThat(PostgresType.TIMESTAMP.toText(PostgresType.TIMESTAMP, new CypherLocalDateTime(localDateTime))).isEqualTo(
          "2024-02-29 13:14:15.123000");
      assertThat(PostgresType.DATE.toText(PostgresType.DATE, new CypherDate(localDate))).isEqualTo("2024-02-29");
    }

    // Regression: #11955
    @Test
    void everyWrapperIsWrittenInBinaryAsItsWrappedValueIs() {
      for (final Object[] pair : pairs()) {
        final PostgresType type = PostgresType.getTypeForValue(pair[0]);
        final Binary cypher = new Binary();
        type.serializeAsBinary(type, cypher, pair[0]);
        final Binary sql = new Binary();
        type.serializeAsBinary(type, sql, pair[1]);
        assertThat(cypher.toByteArray()).as(pair[0].getClass().getSimpleName()).isEqualTo(sql.toByteArray());
      }

      // the binary form is the real one, not the text fallback: a date is the days since 2000-01-01
      final Binary date = new Binary();
      PostgresType.DATE.serializeAsBinary(PostgresType.DATE, date, new CypherDate(localDate));
      date.flip();
      assertThat(date.getInt()).isEqualTo(4);
      assertThat(date.getInt()).isEqualTo((int) (localDate.toEpochDay() - LocalDate.of(2000, 1, 1).toEpochDay()));
    }

    // Regression: #11955
    @Test
    void aListOfWrappersIsWrittenAsAListOfTheWrappedValues() {
      final List<Object> cypher = new ArrayList<>();
      final List<Object> sql = new ArrayList<>();
      for (final Object[] pair : pairs()) {
        cypher.add(pair[0]);
        sql.add(pair[1]);
      }

      assertThat(PostgresType.getTypeForValue(cypher)).isEqualTo(PostgresType.getTypeForValue(sql));
      final PostgresType type = PostgresType.getTypeForValue(cypher);
      assertThat(type.toText(type, cypher)).isEqualTo(type.toText(type, sql));
      assertThat(type.toText(type, cypher)).contains("2024-02-29 13:14:15.123000");

      final Binary cypherBinary = new Binary();
      type.serializeAsBinary(type, cypherBinary, cypher);
      final Binary sqlBinary = new Binary();
      type.serializeAsBinary(type, sqlBinary, sql);
      assertThat(cypherBinary.toByteArray()).isEqualTo(sqlBinary.toByteArray());
    }

    // Regression: #11955
    @Test
    void aWrapperInANestedListIsWrittenAsTheWrappedValueIs() {
      final List<Object> cypher = List.of(List.of(new CypherLocalDateTime(localDateTime)));
      final List<Object> sql = List.of(List.of(localDateTime));
      assertThat(PostgresType.getTypeForValue(cypher)).isEqualTo(PostgresType.JSON);
      assertThat(PostgresType.JSON.toText(PostgresType.JSON, cypher)).isEqualTo(PostgresType.JSON.toText(PostgresType.JSON, sql));
      assertThat(PostgresType.JSON.toText(PostgresType.JSON, cypher)).contains("2024-02-29 13:14:15.123000");
    }
  }
}
