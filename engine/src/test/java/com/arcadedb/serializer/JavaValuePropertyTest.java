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
package com.arcadedb.serializer;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.ImmutableEmbeddedDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Comparator;
import java.util.Date;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentSkipListMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for property values of a Java type the schema maps to another one: a {@link Character} and an enum constant
 * are stored as the STRING the type mapping names, alone or inside a list or a map, and a sorted map whose keys cannot be Strings
 * is a plain map, not an embedded document.
 */
class JavaValuePropertyTest extends TestHelper {
  /*
   * Issue #12021: a {@link Character} value passed {@code Type.validateValue} (it maps to STRING) and was then skipped by the
   * serializer, so the property was missing after the commit, and a {@link Character} inside a list or a map was stored as null.
   * It is stored as the one-character STRING the type mapping names.
   */
  private Document writeAndReload(final String typeName, final String property, final Object value) {
    if (!database.getSchema().existsType(typeName))
      database.getSchema().createDocumentType(typeName);
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument(typeName).set(property, value).set("k", 1).save().getIdentity());
    return database.lookupByRID(rid[0], true).asDocument();
  }

  // Regression: #12021
  @Test
  void undeclaredCharacterPropertyIsStoredAsString() {
    final Document doc = writeAndReload("Chr", "c", 'x');
    assertThat(doc.getPropertyNames()).contains("c", "k");
    assertThat(doc.get("c")).isEqualTo("x");
    assertThat(database.query("sql", "SELECT FROM Chr WHERE c = 'x'").stream().count()).isEqualTo(1L);
  }

  // Regression: #12021
  @Test
  void declaredStringPropertyKeepsACharacter() {
    database.getSchema().createDocumentType("ChrDeclared").createProperty("c", Type.STRING);
    assertThat(writeAndReload("ChrDeclared", "c", 'y').get("c")).isEqualTo("y");
  }

  // Regression: #12021
  @Test
  void characterInsideACollectionIsNotStoredAsNull() {
    final List<Object> list = new ArrayList<>();
    list.add('a');
    list.add("b");
    assertThat(writeAndReload("ChrList", "l", list).get("l")).isEqualTo(List.of("a", "b"));

    final Map<String, Object> map = new LinkedHashMap<>();
    map.put("k", 'v');
    assertThat(writeAndReload("ChrMap", "m", map).get("m")).isEqualTo(Map.of("k", "v"));

    // A SET IS STORED AS A LIST
    assertThat(writeAndReload("ChrSet", "s", Set.of('z')).get("s")).isEqualTo(List.of("z"));
  }

  // Regression: #12021
  /**
   * The key of a map is labelled STRING like any other Character, and the dictionary lookup that compresses a String key
   * must not cast it: the cast failed the whole save where the entry alone used to be dropped.
   */
  @Test
  void characterMapKeyIsStoredAsItsText() {
    final Map<Object, Object> map = new LinkedHashMap<>();
    map.put('k', 1);
    map.put("s", 'v');
    assertThat(writeAndReload("ChrMapKey", "m", map).get("m")).isEqualTo(Map.of("k", 1, "s", "v"));

    // "k" IS BY NOW A NAME OF THE DICTIONARY (THE PROPERTY writeAndReload() SETS): THE KEY IS STILL READ BACK AS ITS TEXT, AT EVERY DEPTH
    final Map<Object, Object> nested = new LinkedHashMap<>();
    nested.put('k', Map.of('n', List.of('x')));
    assertThat(writeAndReload("ChrMapKey", "m", nested).get("m")).isEqualTo(Map.of("k", Map.of("n", List.of("x"))));
  }

  // Regression: #12021
  /**
   * A Character key and a String key of the same text are one key once stored: the map is refused instead of coming back
   * with one of the two values, in either order, while a map of Character keys alone (a letter count) is kept.
   */
  @Test
  void characterKeyAndStringKeyOfTheSameTextAreRefused() {
    database.getSchema().createDocumentType("ChrCollide");

    final Map<Object, Object> stringFirst = new LinkedHashMap<>();
    stringFirst.put("k", 1);
    stringFirst.put('k', 2);
    final Map<Object, Object> characterFirst = new LinkedHashMap<>();
    characterFirst.put('k', 2);
    characterFirst.put("k", 1);
    for (final Map<Object, Object> map : List.of(stringFirst, characterFirst))
      assertThatThrownBy(() -> database.transaction(() -> database.newDocument("ChrCollide").set("m", map).save()))
          .isInstanceOf(SerializationException.class).hasMessageContaining("'k'");
    assertThat(database.countType("ChrCollide", true)).isZero();

    final Map<Character, Integer> letters = new LinkedHashMap<>();
    letters.put('b', 2);
    letters.put('a', 1);
    assertThat(writeAndReload("ChrLetters", "m", letters).get("m")).isEqualTo(Map.of("a", 1, "b", 2));
  }

  // Regression: #12021
  @Test
  void graphBatchEdgeCharacterPropertyIsStoredAsString() {
    database.getSchema().createVertexType("ChrBatchV");
    database.getSchema().createEdgeType("ChrBatchE");
    final RID[] vertices = new RID[2];
    database.transaction(() -> {
      vertices[0] = database.newVertex("ChrBatchV").save().getIdentity();
      vertices[1] = database.newVertex("ChrBatchV").save().getIdentity();
    });

    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(vertices[0], "ChrBatchE", vertices[1], "c", 'e', "k", 1);
    }

    database.transaction(() -> {
      final Iterator<Edge> edges = vertices[0].asVertex().getEdges(Vertex.DIRECTION.OUT, "ChrBatchE").iterator();
      assertThat(edges.hasNext()).isTrue();
      final Edge edge = edges.next();
      assertThat(edge.get("c")).isEqualTo("e");
      assertThat(edge.get("k")).isEqualTo(1);
    });
  }

  // Regression: #12021
  @Test
  void characterArrayIsStoredAsOneCharacterStrings() {
    assertThat(writeAndReload("ChrArray", "a", new char[] { 'a', 'b' }).get("a")).isEqualTo(List.of("a", "b"));
  }

  // Regression: #12021
  @Test
  void characterInsideAnEmbeddedDocumentIsStoredAsString() {
    database.getSchema().createDocumentType("ChrEmbedded");
    database.getSchema().createDocumentType("ChrOwner");
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument owner = database.newDocument("ChrOwner");
      owner.newEmbeddedDocument("ChrEmbedded", "e").set("c", 'w');
      rid[0] = owner.save().getIdentity();
    });
    assertThat(database.lookupByRID(rid[0], true).asDocument().getEmbedded("e").get("c")).isEqualTo("w");
  }

  // Regression: #12021
  /**
   * A Character handed to an index lookup over a declared STRING property is the one-character text the property holds:
   * the comparators of the index cast the key to String.
   */
  @Test
  void indexedStringPropertyIsFoundByACharacterKey() {
    database.getSchema().createDocumentType("ChrIndexed").createProperty("c", Type.STRING);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "ChrIndexed", "c");
    database.transaction(() -> database.newDocument("ChrIndexed").set("c", 'x').save());

    assertThat(database.query("sql", "SELECT FROM ChrIndexed WHERE c = ?", 'x').stream().count()).isEqualTo(1L);
    assertThat(database.query("sql", "SELECT FROM ChrIndexed WHERE c = ?", "x").stream().count()).isEqualTo(1L);
    assertThat(database.lookupByKey("ChrIndexed", "c", 'x').hasNext()).isTrue();
  }

  // Regression: #12021
  @Test
  void vertexCharacterPropertySurvivesTheCommit() {
    database.getSchema().createVertexType("ChrV");
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newVertex("ChrV").set("c", 'q').save().getIdentity());
    assertThat(database.lookupByRID(rid[0], true).asVertex().get("c")).isEqualTo("q");
  }

  /*
   * Issue #12624: an enum constant held by an undeclared property was skipped by the serializer (only a WARNING), so the property
   * was missing after the commit, and an enum constant inside a list or a map was stored as null. {@code Type} maps {@link Enum} to
   * STRING and a declared STRING property already stored its text, so it is stored as that text, as a {@link Character} is since
   * #12021.
   */
  enum Color {RED, GREEN}

  enum Shade {RED}

  /** A constant with a body is an instance of an anonymous subclass of the enum, and its text is its toString(). */
  enum Level {
    LOW {
      @Override
      public String toString() {
        return "low level";
      }
    }, HIGH
  }

  // Regression: #12624
  @Test
  void undeclaredEnumPropertyIsStoredAsItsText() {
    final Document doc = writeAndReload("EnumDoc", "color", Color.RED);
    assertThat(doc.getPropertyNames()).contains("color", "k");
    assertThat(doc.get("color")).isEqualTo("RED");
    assertThat(database.query("sql", "SELECT FROM EnumDoc WHERE color = 'RED'").stream().count()).isEqualTo(1L);
  }

  // Regression: #12624
  @Test
  void undeclaredAndDeclaredPropertiesStoreTheSameText() {
    database.getSchema().createDocumentType("EnumDeclared").createProperty("level", Type.STRING);
    for (final Level level : Level.values()) {
      final Object declared = writeAndReload("EnumDeclared", "level", level).get("level");
      final Object undeclared = writeAndReload("EnumUndeclared", "level", level).get("level");
      assertThat(undeclared).isEqualTo(declared).isEqualTo(level.toString());
    }
  }

  // Regression: #12624
  @Test
  void enumInsideACollectionIsNotStoredAsNull() {
    final List<Object> list = new ArrayList<>();
    list.add(Color.RED);
    list.add("keep");
    assertThat(writeAndReload("EnumList", "l", list).get("l")).isEqualTo(List.of("RED", "keep"));

    final Map<String, Object> map = new LinkedHashMap<>();
    map.put("c", Color.GREEN);
    assertThat(writeAndReload("EnumMapValue", "m", map).get("m")).isEqualTo(Map.of("c", "GREEN"));

    // A SET IS STORED AS A LIST
    assertThat(writeAndReload("EnumSet", "s", Set.of(Level.LOW)).get("s")).isEqualTo(List.of("low level"));

    // AN ARRAY OF ENUM CONSTANTS IS STORED AS A LIST
    assertThat(writeAndReload("EnumArray", "a", new Color[] { Color.GREEN, Color.RED }).get("a")).isEqualTo(List.of("GREEN", "RED"));
  }

  // Regression: #12624
  @Test
  void enumMapKeyIsStoredAsItsText() {
    final Map<Color, Object> byColor = new EnumMap<>(Color.class);
    byColor.put(Color.RED, 1);
    byColor.put(Color.GREEN, Level.HIGH);
    assertThat(writeAndReload("EnumMapKey", "m", byColor).get("m")).isEqualTo(Map.of("RED", 1, "GREEN", "HIGH"));
  }

  // Regression: #12624
  /**
   * An enum key is stored as its text, the same key a String or another enum's constant of that text is: the map is refused
   * instead of coming back with one of the two values.
   */
  @Test
  void enumKeyAndAnotherKeyOfTheSameTextAreRefused() {
    database.getSchema().createDocumentType("EnumCollide");

    final Map<Object, Object> withString = new LinkedHashMap<>();
    withString.put("RED", 1);
    withString.put(Color.RED, 2);
    final Map<Object, Object> twoEnums = new LinkedHashMap<>();
    twoEnums.put(Color.RED, 1);
    twoEnums.put(Shade.RED, 2);
    for (final Map<Object, Object> map : List.of(withString, twoEnums))
      assertThatThrownBy(() -> database.transaction(() -> database.newDocument("EnumCollide").set("m", map).save()))
          .isInstanceOf(SerializationException.class).hasMessageContaining("'RED'");
    assertThat(database.countType("EnumCollide", true)).isZero();
  }

  // Regression: #12624
  @Test
  void vertexAndEmbeddedEnumPropertiesSurviveTheCommit() {
    database.getSchema().createVertexType("EnumV");
    database.getSchema().createDocumentType("EnumEmbedded");
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument vertex = database.newVertex("EnumV").set("c", Color.GREEN);
      vertex.newEmbeddedDocument("EnumEmbedded", "e").set("c", Color.RED);
      rid[0] = vertex.save().getIdentity();
    });
    final Vertex vertex = database.lookupByRID(rid[0], true).asVertex();
    assertThat(vertex.get("c")).isEqualTo("GREEN");
    assertThat(vertex.getEmbedded("e").get("c")).isEqualTo("RED");
  }

  // Regression: #12624
  @Test
  void graphBatchEdgeEnumPropertyIsStoredAsItsText() {
    database.getSchema().createVertexType("EnumBatchV");
    database.getSchema().createEdgeType("EnumBatchE");
    final RID[] vertices = new RID[2];
    database.transaction(() -> {
      vertices[0] = database.newVertex("EnumBatchV").save().getIdentity();
      vertices[1] = database.newVertex("EnumBatchV").save().getIdentity();
    });

    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(vertices[0], "EnumBatchE", vertices[1], "c", Color.RED, "k", 1);
    }

    database.transaction(() -> {
      final Iterator<Edge> edges = vertices[0].asVertex().getEdges(Vertex.DIRECTION.OUT, "EnumBatchE").iterator();
      assertThat(edges.hasNext()).isTrue();
      final Edge edge = edges.next();
      assertThat(edge.get("c")).isEqualTo("RED");
      assertThat(edge.get("k")).isEqualTo(1);
    });
  }

  // Regression: #12624
  /**
   * The bulk edge writer of {@link GraphBatch} wrote the -1 "unknown type" tag of a value the serializer cannot write into the
   * record, which no read could decode afterwards ("Error on deserializing value of unknown type -1"): the enum constant did
   * that before this fix, and any other unsupported value still reaches the same branch. Such a value is stored as null, and the
   * rest of the edge stays readable.
   */
  @Test
  void graphBatchEdgeWithAnUnsupportedValueStaysReadable() {
    database.getSchema().createVertexType("EnumUnsupportedV");
    database.getSchema().createEdgeType("EnumUnsupportedE");
    final RID[] vertices = new RID[2];
    database.transaction(() -> {
      vertices[0] = database.newVertex("EnumUnsupportedV").save().getIdentity();
      vertices[1] = database.newVertex("EnumUnsupportedV").save().getIdentity();
    });

    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(vertices[0], "EnumUnsupportedE", vertices[1], "u", new Object(), "k", 1);
    }

    database.transaction(() -> {
      final Iterator<Edge> edges = vertices[0].asVertex().getEdges(Vertex.DIRECTION.OUT, "EnumUnsupportedE").iterator();
      assertThat(edges.hasNext()).isTrue();
      final Edge edge = edges.next();
      assertThat(edge.get("u")).isNull();
      assertThat(edge.get("k")).isEqualTo(1);
    });
  }

  // Regression: #12624
  /**
   * Census over {@code Type.TYPES_BY_USERTYPE}, the table {@code Type.validateValue} accepts a value by: every Java class it maps
   * to a type must be one the serializer can write, or a value the schema layer accepts is dropped at save. Character (#12021)
   * and Enum (#12624) were both in the table and both dropped. java.time.Duration and Period (#13935) were missing from the table
   * while a declared DURATION property accepted them. A class added to the table needs a sample below.
   */
  @Test
  void everyClassTypeMapsIsWrittenByTheSerializer() throws Exception {
    final Field field = Type.class.getDeclaredField("TYPES_BY_USERTYPE");
    field.setAccessible(true);
    final Map<Class<?>, Type> table = (Map<Class<?>, Type>) field.get(null);

    final Map<Class<?>, Object> samples = samples();
    final List<String> dropped = new ArrayList<>();
    for (final Class<?> javaClass : table.keySet()) {
      assertThat(samples).as("Type.TYPES_BY_USERTYPE maps %s: add a sample of it to this census", javaClass).containsKey(javaClass);
      final Object sample = samples.get(javaClass);
      assertThat(boxed(javaClass).isInstance(sample)).as("the sample of %s is an instance of it", javaClass).isTrue();
      if (BinaryTypes.getTypeFromValue(sample, null) == -1)
        dropped.add(javaClass.getName());
    }
    assertThat(dropped).as("classes Type.TYPES_BY_USERTYPE accepts that the serializer drops").isEmpty();

    // THE SCAN STILL REACHES THE TWO CLASSES THAT WERE DROPPED, SO IT RANGES OVER THE TABLE THAT ADMITTED THEM
    assertThat(table.keySet()).as("the census reads Type.TYPES_BY_USERTYPE").contains(Enum.class, Character.class, String.class);
  }

  private Map<Class<?>, Object> samples() {
    database.getSchema().createDocumentType("EnumCensusEmbedded");
    database.getSchema().createDocumentType("EnumCensusOwner");
    final MutableEmbeddedDocument[] mutableEmbedded = new MutableEmbeddedDocument[1];
    final RID[] owner = new RID[1];
    database.transaction(() -> {
      final MutableDocument doc = database.newDocument("EnumCensusOwner");
      mutableEmbedded[0] = doc.newEmbeddedDocument("EnumCensusEmbedded", "e");
      mutableEmbedded[0].set("x", 1);
      owner[0] = doc.save().getIdentity();
    });
    final EmbeddedDocument immutableEmbedded = database.lookupByRID(owner[0], true).asDocument().getEmbedded("e");
    assertThat(immutableEmbedded).isInstanceOf(ImmutableEmbeddedDocument.class);

    final Map<Class<?>, Object> samples = new HashMap<>();
    samples.put(Boolean.class, true);
    samples.put(Boolean.TYPE, true);
    samples.put(Integer.class, 1);
    samples.put(Integer.TYPE, 1);
    samples.put(BigInteger.class, BigInteger.TEN);
    samples.put(Short.class, (short) 1);
    samples.put(Short.TYPE, (short) 1);
    samples.put(Long.class, 1L);
    samples.put(Long.TYPE, 1L);
    samples.put(Float.class, 1F);
    samples.put(Float.TYPE, 1F);
    samples.put(Double.class, 1D);
    samples.put(Double.TYPE, 1D);
    samples.put(Date.class, new Date());
    samples.put(Calendar.class, Calendar.getInstance());
    samples.put(LocalDateTime.class, LocalDateTime.now());
    samples.put(LocalDate.class, LocalDate.now());
    samples.put(ZonedDateTime.class, ZonedDateTime.now());
    samples.put(OffsetDateTime.class, OffsetDateTime.now());
    samples.put(Instant.class, Instant.now());
    samples.put(String.class, "s");
    samples.put(Enum.class, Color.RED);
    samples.put(byte[].class, new byte[] { 1 });
    samples.put(Byte.class, (byte) 1);
    samples.put(Byte.TYPE, (byte) 1);
    samples.put(Character.class, 'c');
    samples.put(Character.TYPE, 'c');
    samples.put(BigDecimal.class, BigDecimal.ONE);
    samples.put(List.class, new ArrayList<>(List.of(1)));
    samples.put(Map.class, new HashMap<>(Map.of("a", 1)));
    samples.put(EmbeddedDocument.class, mutableEmbedded[0]);
    samples.put(ImmutableEmbeddedDocument.class, immutableEmbedded);
    samples.put(MutableEmbeddedDocument.class, mutableEmbedded[0]);
    samples.put(short[].class, new short[] { 1 });
    samples.put(int[].class, new int[] { 1 });
    samples.put(long[].class, new long[] { 1 });
    samples.put(float[].class, new float[] { 1 });
    samples.put(double[].class, new double[] { 1 });
    samples.put(OffsetTime.class, OffsetTime.now());
    samples.put(LocalTime.class, LocalTime.now());
    samples.put(CypherDuration.class, new CypherDuration(1, 2, 3, 4));
    samples.put(Duration.class, Duration.ofSeconds(3, 4));
    samples.put(Period.class, Period.of(1, 2, 3));
    return samples;
  }

  private static Class<?> boxed(final Class<?> javaClass) {
    if (!javaClass.isPrimitive())
      return javaClass;
    if (javaClass == Boolean.TYPE)
      return Boolean.class;
    if (javaClass == Integer.TYPE)
      return Integer.class;
    if (javaClass == Short.TYPE)
      return Short.class;
    if (javaClass == Long.TYPE)
      return Long.class;
    if (javaClass == Float.TYPE)
      return Float.class;
    if (javaClass == Double.TYPE)
      return Double.class;
    if (javaClass == Byte.TYPE)
      return Byte.class;
    if (javaClass == Character.TYPE)
      return Character.class;
    throw new IllegalArgumentException("No wrapper for " + javaClass);
  }

  /*
   * Issue #12590: {@code MutableDocument.set(name, map)} looked the entry {@code "@type"} up in the map before it knew whether the map
   * was an embedded document, and a sorted map compares the String it is asked for with its own keys: a {@code TreeMap} of
   * {@code Character} or {@code Integer} keys failed the whole write with a {@link ClassCastException}. A map whose keys cannot be
   * Strings cannot carry an {@code "@type"} entry, so it is a plain map, exactly as the same entries in a {@link LinkedHashMap} are.
   */
  private Document writeAndReloadSortedMap(final String typeName, final String property, final Object value) {
    if (!database.getSchema().existsType(typeName))
      database.getSchema().createDocumentType(typeName);
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument(typeName).set(property, value).save().getIdentity());
    return database.lookupByRID(rid[0], true).asDocument();
  }

  private static TreeMap<Character, Integer> letters() {
    final TreeMap<Character, Integer> letters = new TreeMap<>();
    letters.put('b', 2);
    letters.put('a', 1);
    return letters;
  }

  private static TreeMap<Integer, String> numbers() {
    final TreeMap<Integer, String> numbers = new TreeMap<>();
    numbers.put(2, "two");
    numbers.put(1, "one");
    return numbers;
  }

  // Regression: #12590
  @Test
  void aTreeMapOfCharacterKeysIsStored() {
    assertThat(writeAndReloadSortedMap("Letters", "m", letters()).get("m")).isEqualTo(Map.of("a", 1, "b", 2));
  }

  // Regression: #12590
  @Test
  void aTreeMapOfIntegerKeysIsStored() {
    assertThat(writeAndReloadSortedMap("Numbers", "m", numbers()).get("m")).isEqualTo(Map.of(1, "one", 2, "two"));
  }

  // Regression: #12590
  /**
   * The map decides what it can compare, not its class: a comparator over the same keys refuses the String just as natural ordering
   * does, and so does a concurrent sorted map.
   */
  @Test
  void aSortedMapOrderedByAComparatorIsStored() {
    final TreeMap<Character, Integer> descending = new TreeMap<>(Comparator.reverseOrder());
    descending.putAll(letters());
    assertThat(writeAndReloadSortedMap("Descending", "m", descending).get("m")).isEqualTo(Map.of("a", 1, "b", 2));

    final ConcurrentSkipListMap<Integer, String> concurrent = new ConcurrentSkipListMap<>(numbers());
    assertThat(writeAndReloadSortedMap("Concurrent", "m", concurrent).get("m")).isEqualTo(Map.of(1, "one", 2, "two"));
  }

  // Regression: #12590
  @Test
  void aDeclaredMapPropertyStoresASortedMapOfNonStringKeys() {
    database.getSchema().createDocumentType("DeclaredMap").createProperty("m", Type.MAP);
    assertThat(writeAndReloadSortedMap("DeclaredMap", "m", letters()).get("m")).isEqualTo(Map.of("a", 1, "b", 2));
    assertThat(writeAndReloadSortedMap("DeclaredMap", "m", numbers()).get("m")).isEqualTo(Map.of(1, "one", 2, "two"));
  }

  // Regression: #12590
  @Test
  void aMapOfDocumentTypeStoresASortedMapOfCharacterKeys() {
    database.command("sql", "CREATE DOCUMENT TYPE Address");
    database.command("sql", "CREATE DOCUMENT TYPE Person");
    database.command("sql", "CREATE PROPERTY Person.byInitial MAP OF Address");

    final TreeMap<Character, Map<String, Object>> byInitial = new TreeMap<>();
    byInitial.put('r', new LinkedHashMap<>(Map.of("city", "Rome")));
    byInitial.put('m', new LinkedHashMap<>(Map.of("city", "Milan")));

    final Map<?, ?> stored = (Map<?, ?>) writeAndReloadSortedMap("Person", "byInitial", byInitial).get("byInitial");
    assertThat(stored).hasSize(2);
    assertThat(((EmbeddedDocument) stored.get("m")).getString("city")).isEqualTo("Milan");
    assertThat(((EmbeddedDocument) stored.get("r")).getString("city")).isEqualTo("Rome");

    // THE KEY CLASS IS THE ONLY THING THAT MATTERS, NOT THE MAP'S ORDER: THE SAME ENTRIES IN A LinkedHashMap
    final Map<Character, Map<String, Object>> insertionOrder = new LinkedHashMap<>(byInitial);
    final Map<?, ?> storedLinked = (Map<?, ?>) writeAndReloadSortedMap("Person", "byInitial", insertionOrder).get("byInitial");
    assertThat(((EmbeddedDocument) storedLinked.get("m")).getString("city")).isEqualTo("Milan");
  }

  // Regression: #12590
  @Test
  void anEmbeddedDocumentTakesASortedMapOfNonStringKeys() {
    database.getSchema().createDocumentType("Inner");
    database.getSchema().createDocumentType("Outer");
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument outer = database.newDocument("Outer");
      final MutableEmbeddedDocument inner = outer.newEmbeddedDocument("Inner", "e");
      inner.set("letters", letters());
      inner.set("numbers", numbers());
      rid[0] = outer.save().getIdentity();
    });

    final EmbeddedDocument inner = database.lookupByRID(rid[0], true).asDocument().getEmbedded("e");
    assertThat(inner.get("letters")).isEqualTo(Map.of("a", 1, "b", 2));
    assertThat(inner.get("numbers")).isEqualTo(Map.of(1, "one", 2, "two"));
  }

  // Regression: #12590
  @Test
  void aSortedMapOfNonStringKeysIsStoredBySql() {
    database.getSchema().createDocumentType("BySql");
    database.transaction(() -> database.command("sql", "INSERT INTO BySql SET m = ?", letters()).close());

    assertThat(database.query("sql", "SELECT FROM BySql").next().<Object>getProperty("m")).isEqualTo(Map.of("a", 1, "b", 2));
  }

  // Regression: #12590
  /**
   * The guard has to leave the real case alone: a sorted map of String keys that carries an {@code "@type"} is still an embedded
   * document, on a property the schema says nothing about and as an element of a {@code LIST OF} / {@code MAP OF} a document type.
   */
  @Test
  void aSortedMapOfStringKeysCarryingATypeIsStillAnEmbeddedDocument() {
    database.command("sql", "CREATE DOCUMENT TYPE Address");
    database.command("sql", "CREATE DOCUMENT TYPE Person");
    database.command("sql", "CREATE PROPERTY Person.addresses LIST OF Address");
    database.command("sql", "CREATE PROPERTY Person.byName MAP OF Address");

    final TreeMap<String, Object> typed = new TreeMap<>();
    typed.put("@type", "Address");
    typed.put("city", "Rome");

    final EmbeddedDocument schemaless = (EmbeddedDocument) writeAndReloadSortedMap("Anything", "e", typed).get("e");
    assertThat(schemaless.getTypeName()).isEqualTo("Address");
    assertThat(schemaless.getString("city")).isEqualTo("Rome");

    final TreeMap<String, Object> untyped = new TreeMap<>();
    untyped.put("city", "Milan");

    final Document person = writeAndReloadSortedMap("Person", "addresses", new ArrayList<>(List.of(typed, untyped)));
    final List<?> addresses = (List<?>) person.get("addresses");
    assertThat(addresses).hasSize(2);
    assertThat(((EmbeddedDocument) addresses.get(0)).getTypeName()).isEqualTo("Address");
    assertThat(((EmbeddedDocument) addresses.get(0)).getString("city")).isEqualTo("Rome");
    assertThat(((EmbeddedDocument) addresses.get(1)).getTypeName()).isEqualTo("Address");
    assertThat(((EmbeddedDocument) addresses.get(1)).getString("city")).isEqualTo("Milan");
  }

  /*
   * A {@link Duration} (and a {@link Period}) held by an undeclared property fell to the unknown-type branch of the
   * serializer, which only logged a WARNING, so the record was saved without the property, and the same value inside a list or a
   * map became null. A declared DURATION property already stored it, converted by {@code Type.convert} into a
   * {@link CypherDuration}: the undeclared property now stores exactly that, as a DURATION. SQL {@code date - date} answers a
   * {@link Duration}, so {@code INSERT ... SET gap = end - start} lost the column.
   */

  private static final String DATE_FORMAT = "yyyy-MM-dd HH:mm:ss";


  // Regression: #13935
  @Test
  void undeclaredDurationPropertyIsStoredAsADuration() {
    final Document doc = writeAndReload("DurationDoc", "gap", Duration.ofMinutes(90));
    assertThat(doc.getPropertyNames()).contains("gap", "k");
    assertThat(doc.get("gap")).isEqualTo(new CypherDuration(0, 0, 5_400, 0));
    assertThat(Type.getTypeByValue(doc.get("gap"))).isEqualTo(Type.DURATION);
  }

  // Regression: #13935
  @Test
  void undeclaredPeriodPropertyIsStoredAsADuration() {
    final Document doc = writeAndReload("PeriodDoc", "p", Period.of(1, 2, 3));
    assertThat(doc.getPropertyNames()).contains("p", "k");
    assertThat(doc.get("p")).isEqualTo(new CypherDuration(14, 3, 0, 0));
  }

  // Regression: #13935
  @Test
  void undeclaredAndDeclaredPropertiesStoreTheSameDuration() {
    database.getSchema().createDocumentType("DurationDeclared").createProperty("d", Type.DURATION);
    for (final Object value : List.of(Duration.ofMinutes(90), Duration.ofSeconds(-1, 500), Duration.ofNanos(123_456_789L), Duration.ZERO,
        Period.of(1, 2, 3), Period.ofDays(-4), Period.ZERO)) {
      final Object declared = writeAndReload("DurationDeclared", "d", value).get("d");
      final Object undeclared = writeAndReload("DurationUndeclared", "d", value).get("d");
      assertThat(declared).as("declared %s", value).isInstanceOf(CypherDuration.class);
      assertThat(undeclared).as("undeclared %s", value).isEqualTo(declared);
    }
  }

  // Regression: #13935
  @Test
  void durationInsideACollectionIsNotStoredAsNull() {
    final List<Object> list = new ArrayList<>();
    list.add(Duration.ofSeconds(30));
    list.add(Period.ofMonths(2));
    list.add("keep");
    assertThat(writeAndReload("DurationList", "l", list).get("l")).isEqualTo(
        List.of(new CypherDuration(0, 0, 30, 0), new CypherDuration(2, 0, 0, 0), "keep"));

    final Map<String, Object> map = new LinkedHashMap<>();
    map.put("d", Duration.ofHours(2));
    map.put("p", Period.ofDays(5));
    assertThat(writeAndReload("DurationMap", "m", map).get("m")).isEqualTo(
        Map.of("d", new CypherDuration(0, 0, 7_200, 0), "p", new CypherDuration(0, 5, 0, 0)));

    // AN ARRAY OF DURATIONS IS STORED AS A LIST
    assertThat(writeAndReload("DurationArray", "a", new Duration[] { Duration.ofSeconds(1) }).get("a")).isEqualTo(
        List.of(new CypherDuration(0, 0, 1, 0)));
  }

  // Regression: #13935
  /**
   * A Duration or a Period key is stored as the CypherDuration it converts to, so two keys of a map can be one key once stored:
   * the map is refused, in either order, instead of coming back with one of the two values.
   */
  @Test
  void mapKeysThatAreOneDurationOnceStoredAreRefused() {
    database.getSchema().createDocumentType("DurationCollide");
    final List<List<Object>> pairs = List.of(List.of(Duration.ZERO, Period.ZERO), List.of(Period.ZERO, Duration.ZERO),
        List.of(Duration.ofSeconds(5), new CypherDuration(0, 0, 5, 0)), List.of(new CypherDuration(0, 5, 0, 0), Period.ofDays(5)),
        List.of(Period.ofYears(1), Period.ofMonths(12)));
    for (final List<Object> pair : pairs) {
      final Map<Object, Object> map = new LinkedHashMap<>();
      map.put(pair.get(0), 1);
      map.put(pair.get(1), 2);
      assertThatThrownBy(() -> database.transaction(() -> database.newDocument("DurationCollide").set("m", map).save()))
          .as("keys %s", pair).isInstanceOf(SerializationException.class).hasMessageContaining("same duration");
    }
    assertThat(database.countType("DurationCollide", true)).isZero();
  }

  // Regression: #13935
  @Test
  void mapKeysOfDifferentDurationsAreAllKept() {
    final Map<Object, Object> map = new LinkedHashMap<>();
    // A DAY OF SECONDS IS NOT ONE CALENDAR DAY: THE TWO ARE DIFFERENT DURATIONS
    map.put(Duration.ofDays(1), "seconds");
    map.put(Period.ofDays(1), "day");
    map.put(new CypherDuration(1, 0, 0, 0), "month");
    assertThat(writeAndReload("DurationKeys", "m", map).get("m")).isEqualTo(
        Map.of(new CypherDuration(0, 0, 86_400, 0), "seconds", new CypherDuration(0, 1, 0, 0), "day",
            new CypherDuration(1, 0, 0, 0), "month"));
  }

  // Regression: #13935
  @Test
  void sqlInsertOfADateDifferenceKeepsTheColumn() {
    database.getSchema().createDocumentType("DurationSql");
    final String difference =
        "date('2024-03-01 10:00:00', '" + DATE_FORMAT + "') - date('2024-03-01 08:30:00', '" + DATE_FORMAT + "')";

    try (final ResultSet rs = database.query("sql", "SELECT (" + difference + ") AS d")) {
      assertThat(rs.next().<Object>getProperty("d")).isInstanceOf(Duration.class);
    }

    database.transaction(() -> database.command("sql", "INSERT INTO DurationSql SET name = 'x', gap = " + difference));

    try (final ResultSet rs = database.query("sql", "SELECT name, gap FROM DurationSql")) {
      final Result row = rs.next();
      assertThat(row.<String>getProperty("name")).isEqualTo("x");
      assertThat(row.hasProperty("gap")).isTrue();
      assertThat(row.<Object>getProperty("gap")).isEqualTo(new CypherDuration(0, 0, 5_400, 0));
    }
  }

  // Regression: #13935
  /**
   * The SQL {@code duration()} function answers a {@link Duration} too: its result kept in an undeclared property, alone, in a
   * list or in a map, was dropped or read back as null.
   */
  @Test
  void sqlDurationFunctionResultIsKept() {
    database.getSchema().createDocumentType("DurationFn");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO DurationFn SET t = 'scalar', v = duration(5, 'second')");
      database.command("sql", "INSERT INTO DurationFn SET t = 'list', v = [duration('PT5S'), 1]");
      database.command("sql", "INSERT INTO DurationFn SET t = 'map', v = {'k': duration(2, 'week')}");
    });

    final Map<String, Object> byName = new LinkedHashMap<>();
    try (final ResultSet rs = database.query("sql", "SELECT t, v FROM DurationFn")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        byName.put(row.getProperty("t"), row.getProperty("v"));
      }
    }
    assertThat(byName.get("scalar")).isEqualTo(new CypherDuration(0, 0, 5, 0));
    assertThat(byName.get("list")).isEqualTo(List.of(new CypherDuration(0, 0, 5, 0), 1));
    assertThat(byName.get("map")).isEqualTo(Map.of("k", new CypherDuration(0, 0, 14 * 86_400, 0)));
  }

  // Regression: #13935
  /**
   * An undeclared property indexed by a Cypher index has STRING keys, computed from the value the record holds in memory. The
   * value is converted to the duration it is stored as when it is set, so the key is the text of that duration: a
   * {@code Period.ofMonths(12)} used to be indexed as "P12M" while the record read back "P1Y", so a lookup with the stored value
   * missed the record and deleting the record left the "P12M" entry behind.
   */
  @Test
  void indexedUndeclaredPeriodIsIndexedAsTheStoredDuration() {
    database.command("opencypher", "CREATE INDEX FOR (n:DurationIndexed) ON (n.p)");
    final Index index = database.getSchema().getType("DurationIndexed").getPolymorphicIndexByProperties("p");

    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument vertex = database.newVertex("DurationIndexed").set("p", Period.ofMonths(12));
      // THE RECORD HOLDS WHAT IT IS STORED AS, BEFORE AND AFTER THE SAVE, AS A DECLARED DURATION PROPERTY DOES
      assertThat(vertex.get("p")).isEqualTo(new CypherDuration(12, 0, 0, 0));
      rid[0] = vertex.save().getIdentity();
    });

    final Object stored = database.lookupByRID(rid[0], true).asVertex().get("p");
    assertThat(stored).isEqualTo(new CypherDuration(12, 0, 0, 0));
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:DurationIndexed) WHERE n.p = duration('P1Y') RETURN n")) {
      assertThat(rs.hasNext()).isTrue();
    }
    final IndexCursor cursor = index.get(new Object[] { stored });
    assertThat(cursor.hasNext()).isTrue();
    assertThat(cursor.next().getIdentity()).isEqualTo(rid[0]);

    database.transaction(() -> database.lookupByRID(rid[0], true).delete());
    assertThat(index.countEntries()).isZero();
  }

  // Regression: #13935
  @Test
  void vertexAndEmbeddedDurationPropertiesSurviveTheCommit() {
    database.getSchema().createVertexType("DurationV");
    database.getSchema().createDocumentType("DurationEmbedded");
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument vertex = database.newVertex("DurationV").set("d", Duration.ofMillis(1_500));
      vertex.newEmbeddedDocument("DurationEmbedded", "e").set("p", Period.ofYears(1));
      rid[0] = vertex.save().getIdentity();
    });
    final Vertex vertex = database.lookupByRID(rid[0], true).asVertex();
    assertThat(vertex.get("d")).isEqualTo(new CypherDuration(0, 0, 1, 500_000_000));
    assertThat(vertex.getEmbedded("e").get("p")).isEqualTo(new CypherDuration(12, 0, 0, 0));
  }

  // Regression: #13935
  @Test
  void graphBatchEdgeDurationPropertyIsStored() {
    database.getSchema().createVertexType("DurationBatchV");
    database.getSchema().createEdgeType("DurationBatchE");
    final RID[] vertices = new RID[2];
    database.transaction(() -> {
      vertices[0] = database.newVertex("DurationBatchV").save().getIdentity();
      vertices[1] = database.newVertex("DurationBatchV").save().getIdentity();
    });

    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(vertices[0], "DurationBatchE", vertices[1], "d", Duration.ofMinutes(1), "k", 1);
    }

    database.transaction(() -> {
      final Iterator<Edge> edges = vertices[0].asVertex().getEdges(Vertex.DIRECTION.OUT, "DurationBatchE").iterator();
      assertThat(edges.hasNext()).isTrue();
      final Edge edge = edges.next();
      assertThat(edge.get("d")).isEqualTo(new CypherDuration(0, 0, 60, 0));
      assertThat(edge.get("k")).isEqualTo(1);
    });
  }
}
