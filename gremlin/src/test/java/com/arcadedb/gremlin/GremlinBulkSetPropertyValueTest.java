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
package com.arcadedb.gremlin;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.BulkSet;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@link BulkSet} given as a property value is stored as the list of its elements, up to one million of them, whatever it is
 * nested in and whether it comes from a traversal, the structure API or a GraphSON import.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinBulkSetPropertyValueTest {
  private static final String PATH     = "./target/test-gremlin-bulkset-property";
  private static final File   GRAPHSON = new File("target/gremlin-bulkset-property.graphson");
  private static final long   TOO_MANY = 1_000_001L;
  private static final String REFUSAL  = "more than 1000000 elements";

  private ArcadeGraph graph;
  private Database    database;

  @BeforeEach
  void setup() {
    FileUtils.deleteRecursively(new File(PATH));
    graph = ArcadeGraph.open(PATH);
    database = (Database) graph.getDatabase();
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE EDGE TYPE E");
  }

  @AfterEach
  void teardown() {
    if (graph != null) {
      if (graph.tx().isOpen())
        graph.tx().rollback();
      graph.drop();
    }
    FileUtils.deleteRecursively(new File(PATH));
    GRAPHSON.delete();
  }

  @Test
  void isStoredAsTheListOfItsElements() {
    graph.tx().open();
    final Vertex a = graph.addVertex("P");
    a.property("direct", bulk("x", 3));
    a.property("inList", List.of(bulk("y", 2), "z"));
    a.property("inMap", Map.of("k", bulk("w", 2)));
    a.property("inBulk", bulk(bulk("n", 2), 2));
    final Vertex b = graph.addVertex(T.label, "P", "onCreate", bulk("x", 2));
    final Edge e = a.addEdge("E", b, "onCreate", bulk("x", 2));
    e.property("later", bulk("y", 2));
    graph.tx().commit();

    assertThat(database.query("sql", "SELECT FROM P WHERE direct IS NOT NULL").next().<Object>getProperty("direct"))
        .isEqualTo(List.of("x", "x", "x"));
    final var stored = database.query("sql", "SELECT FROM P WHERE direct IS NOT NULL").next();
    assertThat(stored.<Object>getProperty("inList")).isEqualTo(List.of(List.of("y", "y"), "z"));
    assertThat(stored.<Object>getProperty("inMap")).isEqualTo(Map.of("k", List.of("w", "w")));
    assertThat(stored.<Object>getProperty("inBulk")).isEqualTo(List.of(List.of("n", "n"), List.of("n", "n")));
    assertThat(database.query("sql", "SELECT FROM P WHERE onCreate IS NOT NULL").next().<Object>getProperty("onCreate"))
        .isEqualTo(List.of("x", "x"));
    final var edge = database.query("sql", "SELECT FROM E").next();
    assertThat(edge.<Object>getProperty("onCreate")).isEqualTo(List.of("x", "x"));
    assertThat(edge.<Object>getProperty("later")).isEqualTo(List.of("y", "y"));
  }

  @Test
  void anEmptyOneIsAnEmptyListAndAValueWithoutAnyIsKeptAsItIs() {
    assertThat(ArcadeProperty.storedForm(new BulkSet<>())).isNotInstanceOf(BulkSet.class).isEqualTo(List.of());

    final List<Object> plain = List.of("a", Map.of("k", List.of(1)));
    assertThat(ArcadeProperty.storedForm(plain)).isSameAs(plain);
  }

  @Test
  void isRefusedByEverySetterAboveTheLimit() {
    graph.tx().open();
    final Vertex a = graph.addVertex("P");
    final Edge e = a.addEdge("E", a);

    refused(() -> a.property("k", bulk("x", TOO_MANY)));
    refused(() -> a.property(VertexProperty.Cardinality.single, "k", bulk("x", TOO_MANY)));
    refused(() -> e.property("k", bulk("x", TOO_MANY)));
    refused(() -> graph.addVertex(T.label, "P", "k", bulk("x", TOO_MANY)));
    refused(() -> a.addEdge("E", a, "k", bulk("x", TOO_MANY)));
    refused(() -> ((ArcadeVertex) a).embed("doc", embeddedType()).property("k", bulk("x", TOO_MANY)));
    assertThat(a.property("k").isPresent()).isFalse();
    assertThat(e.property("k").isPresent()).isFalse();
  }

  @Test
  void countsTheNestedValuesToo() {
    graph.tx().open();
    final Vertex a = graph.addVertex("P");

    refused(() -> a.property("k", List.of(bulk("x", TOO_MANY))));
    refused(() -> a.property("k", Map.of("m", List.of(bulk("x", TOO_MANY)))));
    refused(() -> a.property("k", List.of(bulk("x", 600_000), bulk("y", 600_000))));
    refused(() -> a.property("k", bulk(bulk("x", 1_001), 1_001)));
    refused(() -> a.property("k", bulk(Collections.nCopies(1_000, "x"), 1_001)));
    refused(() -> a.property("k", bulk(Map.of("m", bulk("x", 10)), 100_000)));

    // AN ENTRY IS THERE ONCE EVEN WITH A NEGATIVE COUNT, SO THE TOTAL THE SET REPORTS CAN BE SMALL
    final BulkSet<String> uneven = bulk("x", TOO_MANY);
    uneven.add("y", -TOO_MANY + 1);
    refused(() -> a.property("k", uneven));
  }

  @Test
  void anOrdinaryListHasNoSuchLimit() {
    graph.tx().open();
    final Vertex a = graph.addVertex("P");
    a.property("k", Collections.nCopies((int) TOO_MANY, 1));
    graph.tx().commit();

    assertThat(database.query("sql", "SELECT k.size() AS n FROM P").next().<Number>getProperty("n").longValue()).isEqualTo(TOO_MANY);
  }

  @Test
  void isRefusedWhenATraversalBuildsIt() {
    // THE LIMIT OF aggregate() FOLLOWS THE HEAP OF THE JVM: ABOVE 2^21, SO THAT THE ONE OF THE PROPERTY VALUE ANSWERS
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 4_000_000L);
    graph.tx().open();
    graph.addVertex("P");

    // 2^21 EQUAL TRAVERSERS, MERGED AT EVERY STEP, COLLECTED INTO ONE BulkSet
    assertThatThrownBy(() -> graph.traversal().V().property("k",
        __.constant((Object) "x").repeat(__.union(__.identity(), __.identity()).barrier()).times(21).aggregate("bulk").cap("bulk")).iterate())
        .hasStackTraceContaining(REFUSAL);

    graph.traversal().V().property("k",
        __.constant((Object) "x").repeat(__.union(__.identity(), __.identity()).barrier()).times(2).aggregate("small").cap("small")).iterate();
    assertThat(graph.traversal().V().values("k").next()).isEqualTo(List.of("x", "x", "x", "x"));
  }

  @Test
  void graphSONWithOtherIdsFollowsTheSameLimit() throws Exception {
    importLine("{\"id\":\"a\",\"label\":\"G\",\"properties\":{\"k\":[{\"id\":\"1\",\"value\":" + bulkJson(3) + "}]}}");
    try (final ResultSet rs = database.query("sql", "SELECT FROM G")) {
      assertThat(rs.next().<Object>getProperty("k")).isEqualTo(List.of("x", "x", "x"));
    }

    final String tooMany = bulkJson(TOO_MANY);
    final String half = bulkJson(600_000);
    for (final String entries : new String[] { //
        "{\"id\":\"1\",\"value\":" + tooMany + "}", //
        "{\"id\":\"1\",\"value\":{\"@type\":\"g:List\",\"@value\":[" + tooMany + "]}}", //
        "{\"id\":\"1\",\"value\":" + half + "},{\"id\":\"2\",\"value\":" + half + "}" })
      assertThatThrownBy(
          () -> importLine("{\"id\":\"b\",\"label\":\"H\",\"properties\":{\"k\":[" + entries + "]}}")).hasStackTraceContaining(REFUSAL);
    assertThat(database.getSchema().existsType("H") ? database.countType("H", true) : 0L).isZero();
  }

  @Test
  void graphSONWithRecordIdsFollowsTheSameLimit() throws Exception {
    importLine(ridLine("G", bulkJson(3)));
    try (final ResultSet rs = database.query("sql", "SELECT FROM G")) {
      assertThat(rs.next().<Object>getProperty("k")).isEqualTo(List.of("x", "x", "x"));
    }

    assertThatThrownBy(() -> importLine(ridLine("H", bulkJson(TOO_MANY)))).hasStackTraceContaining(REFUSAL);
    assertThat(database.getSchema().existsType("H") ? database.countType("H", true) : 0L).isZero();
  }

  private String embeddedType() {
    database.getSchema().getOrCreateDocumentType("D");
    return "D";
  }

  private void importLine(final String line) throws IOException {
    Files.writeString(GRAPHSON.toPath(), line + "\n");
    database.command("sql", "IMPORT DATABASE file://" + GRAPHSON.getAbsolutePath());
  }

  private static String ridLine(final String label, final String value) {
    return "{\"id\":\"#1:0\",\"label\":\"" + label + "\",\"properties\":{\"k\":[{\"id\":{\"@type\":\"g:Int64\",\"@value\":1},\"value\":"
        + value + "}]}}";
  }

  private static String bulkJson(final long count) {
    return "{\"@type\":\"g:BulkSet\",\"@value\":[\"x\",{\"@type\":\"g:Int64\",\"@value\":" + count + "}]}";
  }

  private static <T> BulkSet<T> bulk(final T element, final long count) {
    final BulkSet<T> set = new BulkSet<>();
    set.add(element, count);
    return set;
  }

  private static void refused(final Runnable write) {
    assertThatThrownBy(write::run).hasStackTraceContaining(REFUSAL);
  }
}
