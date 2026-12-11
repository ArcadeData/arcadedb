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
import com.arcadedb.database.MutableDocument;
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
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Period;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13935: a {@link Duration} (and a {@link Period}) held by an undeclared property fell to the unknown-type branch of the
 * serializer, which only logged a WARNING, so the record was saved without the property, and the same value inside a list or a
 * map became null. A declared DURATION property already stored it, converted by {@code Type.convert} into a
 * {@link CypherDuration}: the undeclared property now stores exactly that, as a DURATION. SQL {@code date - date} answers a
 * {@link Duration}, so {@code INSERT ... SET gap = end - start} lost the column.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13935DurationPropertyTest extends TestHelper {

  private static final String DATE_FORMAT = "yyyy-MM-dd HH:mm:ss";

  private Document writeAndReload(final String typeName, final String property, final Object value) {
    if (!database.getSchema().existsType(typeName))
      database.getSchema().createDocumentType(typeName);
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument(typeName).set(property, value).set("k", 1).save().getIdentity());
    return database.lookupByRID(rid[0], true).asDocument();
  }

  @Test
  void undeclaredDurationPropertyIsStoredAsADuration() {
    final Document doc = writeAndReload("DurationDoc", "gap", Duration.ofMinutes(90));
    assertThat(doc.getPropertyNames()).contains("gap", "k");
    assertThat(doc.get("gap")).isEqualTo(new CypherDuration(0, 0, 5_400, 0));
    assertThat(Type.getTypeByValue(doc.get("gap"))).isEqualTo(Type.DURATION);
  }

  @Test
  void undeclaredPeriodPropertyIsStoredAsADuration() {
    final Document doc = writeAndReload("PeriodDoc", "p", Period.of(1, 2, 3));
    assertThat(doc.getPropertyNames()).contains("p", "k");
    assertThat(doc.get("p")).isEqualTo(new CypherDuration(14, 3, 0, 0));
  }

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
