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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.lsm.LegacyKeyIndexes;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the keys of an index on a property nothing declares (the STRING-keyed index openCypher creates): a
 * primitive array and a list are keyed by the canonical text of their content, so every spelling of an equal value seeks the
 * same entry, and the entries an older build wrote with another spelling (a list or a number) are still found.
 */
class UndeclaredIndexKeyTest extends TestHelper {
  /*
   * Regression tests for #11578: an index openCypher creates on a property nothing declares has the key type STRING, and a
   * primitive array value (what a numeric list nested in an HTTP parameter row becomes, or a BINARY) was keyed by its Java
   * identity text, {@code [J@10eb4f88}: a seek never found the record, and since the text differs on every read, an update or
   * a delete of the value left its old entry in the index for good. The key is now the text of the array's content, the
   * one a list of the same values has.
   */
  // Regression: #11578
  @Test
  void arrayKeysAreFoundUpdatedAndDeleted() {
    database.command("opencypher", "CREATE INDEX FOR (n:N) ON (n.l)");
    final List<Map<String, Object>> rows = new ArrayList<>();
    for (int i = 0; i < 50; i++)
      rows.add(Map.of("id", i, "l", new long[] { i, i + 1 }));
    database.transaction(() -> database.command("opencypher", "UNWIND $rows AS row CREATE (:N {id: row.id, l: row.l})",
        Map.of("rows", rows)));
    final Index index = database.getSchema().getIndexByName("N[l]");
    assertThat(index.countEntries()).isEqualTo(50L);

    assertThat(ids("MATCH (n:N) WHERE n.l = $p RETURN n.id AS id", Map.of("p", List.of(7, 8)))).containsExactly(7);
    assertThat(ids("MATCH (n:N) WHERE n.l = $p RETURN n.id AS id", Map.of("p", new long[] { 7, 8 }))).containsExactly(7);

    database.transaction(() -> database.command("opencypher", "MATCH (n:N) WHERE n.id < 25 SET n.l = $l",
        Map.of("l", new long[] { 1000 })));
    database.transaction(() -> database.command("opencypher", "MATCH (n:N) WHERE n.id >= 40 DELETE n"));
    assertThat(index.countEntries()).isEqualTo(40L);
    assertThat(ids("MATCH (n:N) WHERE n.l = $p RETURN n.id AS id ORDER BY id", Map.of("p", new long[] { 1000 }))).hasSize(25);
    assertThat(ids("MATCH (n:N) WHERE n.l = $p RETURN n.id AS id", Map.of("p", new long[] { 30, 31 }))).containsExactly(30);
  }

  // Regression: #11578
  @Test
  void doubleAndBinaryKeys() {
    database.command("opencypher", "CREATE INDEX FOR (n:D) ON (n.v)");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:D {id: 1, v: $v})", Map.of("v", new double[] { 1.5, 2.5 }));
      database.command("opencypher", "CREATE (:D {id: 2, v: $v})", Map.of("v", new byte[] { 0, 1, 2 }));
    });
    assertThat(ids("MATCH (n:D) WHERE n.v = $p RETURN n.id AS id", Map.of("p", new double[] { 1.5, 2.5 }))).containsExactly(1);
    assertThat(database.getSchema().getIndexByName("D[v]").countEntries()).isEqualTo(2L);

    // the BINARY value is rewritten: its old entry has to go with it
    database.transaction(() -> database.command("opencypher", "MATCH (n:D {id: 2}) SET n.v = $v", Map.of("v", new byte[] { 3 })));
    assertThat(database.getSchema().getIndexByName("D[v]").countEntries()).isEqualTo(2L);

    database.transaction(() -> database.command("opencypher", "MATCH (n:D) DELETE n"));
    assertThat(database.getSchema().getIndexByName("D[v]").countEntries()).isZero();
  }

  // Regression: #11578
  /**
   * An Object[] holding a long[] is stored as a list, so the reloaded record holds a List with a long[] inside. Its key has to
   * be the one the in-memory value was indexed under, or a delete leaves the entry behind.
   */
  @Test
  void nestedArrayKeyIsRemovedFromTheReloadedRecord() {
    database.command("opencypher", "CREATE INDEX FOR (n:Nest) ON (n.v)");
    database.transaction(() -> database.command("opencypher", "CREATE (:Nest {id: 1, v: $v})",
        Map.of("v", new Object[] { new long[] { 1, 2 }, "a" })));
    final Index index = database.getSchema().getIndexByName("Nest[v]");
    assertThat(index.countEntries()).isEqualTo(1L);
    assertThat(ids("MATCH (n:Nest) WHERE n.v = $p RETURN n.id AS id", Map.of("p", List.of(List.of(1, 2), "a"))))
        .containsExactly(1);

    database.transaction(() -> database.command("opencypher", "MATCH (n:Nest) SET n.v = 5"));
    assertThat(ids("MATCH (n:Nest) WHERE n.v = 5 RETURN n.id AS id", Map.of())).containsExactly(1);
    database.transaction(() -> database.command("opencypher", "MATCH (n:Nest) DELETE n"));
    assertThat(index.countEntries()).isZero();
  }

  // Regression: #11578
  /** [1.0] and [1] are equal for Cypher, whether the value is a double[], a long[] or a list: one key, so a seek finds all. */
  @Test
  void equalNumericListsShareOneKey() {
    database.command("opencypher", "CREATE INDEX FOR (n:Num) ON (n.v)");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Num {id: 1, v: $v})", Map.of("v", new double[] { 1.0 }));
      database.command("opencypher", "CREATE (:Num {id: 2, v: $v})", Map.of("v", new long[] { 1 }));
      database.command("opencypher", "CREATE (:Num {id: 3, v: $v})", Map.of("v", List.of(1)));
      database.command("opencypher", "CREATE (:Num {id: 4, v: $v})", Map.of("v", List.of(1.0f)));
      database.command("opencypher", "CREATE (:Num {id: 5, v: $v})", Map.of("v", List.of(List.of(2.50), new double[] { 3 })));
    });
    // the scan: a list comprehension is not an indexed property, so this compares every record's value
    assertThat(ids("MATCH (n:Num) WITH n, [x IN n.v | x] AS v WHERE v = [1] RETURN n.id AS id ORDER BY id", Map.of()))
        .containsExactly(1, 2, 3, 4);
    final String seek = "MATCH (n:Num) WHERE n.v = $p RETURN n.id AS id ORDER BY id";
    for (final Object p : List.of(List.of(1), List.of(1.0), new double[] { 1.0 }, new long[] { 1 }))
      assertThat(ids(seek, Map.of("p", p))).as("seek %s", p).containsExactly(1, 2, 3, 4);
    assertThat(ids(seek, Map.of("p", List.of(List.of(2.5), List.of(3))))).containsExactly(5);

    database.transaction(() -> database.command("opencypher", "MATCH (n:Num) DELETE n"));
    assertThat(database.getSchema().getIndexByName("Num[v]").countEntries()).isZero();
  }

  // Regression: #11578
  /**
   * Type.convert to STRING without a property: the text of the content; with a declared property the arrays a request leaves in a
   * value (long[], double[]) are the text of their items and any other array is refused.
   */
  @Test
  void convertToStringWritesTheContent() {
    assertThat(Type.convert(database, new int[0], String.class)).isEqualTo("[]");
    assertThat(Type.convert(database, new int[] { 1, 2 }, String.class)).isEqualTo("[1, 2]");
    assertThat(Type.convert(database, new String[] { "a", null }, String.class)).isEqualTo("[a, null]");
    assertThat(Type.convert(database, new Object[] { new long[] { 1 }, new Object[0], null }, String.class))
        .isEqualTo("[[1], [], null]");
    assertThat(Type.convert(database, List.of(new long[] { 1, 2 }, List.of(new byte[] { 3 })), String.class))
        .isEqualTo("[[1, 2], [[3]]]");
    assertThat(Type.convert(database, List.of(1.5, "a"), String.class)).isEqualTo("[1.5, a]");

    final DocumentType type = database.getSchema().createDocumentType("Conv");
    final Property property = type.createProperty("s", Type.STRING);
    // a declared STRING property holds the same text for the array an HTTP map parameter leaves as it does for the same list
    // (issue #12896); any other array, a byte[] included, is still refused (issues #9041, #9110)
    assertThat(Type.convert(database, new long[] { 1 }, String.class, property)).isEqualTo("[1]");
    assertThat(Type.convert(database, new double[] { 1.5 }, String.class, property)).isEqualTo("[1.5]");
    assertThatThrownBy(() -> Type.convert(database, new int[] { 1 }, String.class, property))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Type.convert(database, new byte[] { 1 }, String.class, property))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private List<Integer> ids(final String query, final Map<String, Object> params) {
    final List<Integer> out = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      while (rs.hasNext())
        out.add(rs.next().<Number>getProperty("id").intValue());
    }
    return out;
  }

  /*
   * Regression tests for #11777: an openCypher index on a property nothing declares is STRING-keyed, and a list used to be keyed
   * by {@code List.toString()}, so {@code [1.5, 2.0]} and {@code [1.5, 2]} (equal under Cypher {@code =}) were two keys. An
   * index seek with the other spelling missed the node, MERGE created a duplicate and a UNIQUE constraint admitted both. The
   * key of a list on that path is now its canonical text (#11578, {@code Type.canonicalListKey}); these tests drive the
   * Cypher entry points the issue reports.
   */
  // Regression: #11777
  @Test
  void seekFindsTheListWhateverSpellingItsNumbersHave() {
    database.transaction(() -> database.command("opencypher", "CREATE (:K {k:[1.5, 2.0], id:'stored'})"));
    database.command("opencypher", "CREATE INDEX FOR (n:K) ON (n.k)");
    assertThat(database.getSchema().getType("K").getPropertyIfExists("k")).as("the property stays undeclared").isNull();

    assertThat(idsListKey("RETURN [1.5, 2.0] = [1.5, 2] AS eq", "eq", Map.of())).containsExactly(true);
    // the scan, with no index usable on a computed value
    assertThat(idsListKey("MATCH (n:K) WITH n, [x IN n.k | x] AS k WHERE k = [1.5, 2] RETURN n.id AS id", "id", Map.of()))
        .containsExactly("stored");
    // the index seeks: a parameter, a literal and an inline map
    assertThat(idsListKey("MATCH (n:K) WHERE n.k = $p RETURN n.id AS id", "id", Map.of("p", List.of(1.5, 2)))).containsExactly("stored");
    assertThat(idsListKey("MATCH (n:K) WHERE n.k = $p RETURN n.id AS id", "id", Map.of("p", List.of(1.5d, 2L)))).containsExactly("stored");
    assertThat(idsListKey("MATCH (n:K) WHERE n.k = [1.5, 2] RETURN n.id AS id", "id", Map.of())).containsExactly("stored");
    assertThat(idsListKey("MATCH (n:K {k:[1.5, 2]}) RETURN n.id AS id", "id", Map.of())).containsExactly("stored");
    assertThat(idsListKey("MATCH (n:K {k:[1.5, 2.0]}) RETURN n.id AS id", "id", Map.of())).containsExactly("stored");
  }

  // Regression: #11777
  @Test
  void mergeWithTheOtherSpellingMatchesTheIndexedNode() {
    database.transaction(() -> database.command("opencypher", "CREATE (:K {k:[1.5, 2.0], id:'stored'})"));
    database.command("opencypher", "CREATE INDEX FOR (n:K) ON (n.k)");

    database.transaction(() -> database.command("opencypher", "MERGE (n:K {k:[1.5, 2]}) ON CREATE SET n.id = 'dup'"));
    database.transaction(() -> database.command("opencypher", "MERGE (n:K {k:$p}) ON CREATE SET n.id = 'dup2'",
        Map.of("p", List.of(1.5f, 2))));
    assertThat(idsListKey("MATCH (n:K) RETURN n.id AS id ORDER BY id", "id", Map.of())).containsExactly("stored");
    assertThat(database.getSchema().getIndexByName("K[k]").countEntries()).isEqualTo(1L);
  }

  // Regression: #11777
  @Test
  void uniqueConstraintRefusesAnEqualListWithTheOtherSpelling() {
    database.transaction(() -> database.command("opencypher", "CREATE (:K {k:[1.5, 2.0], id:'stored'})"));
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:K) REQUIRE n.k IS UNIQUE");

    // MERGE finds the stored node through the unique index instead of creating a duplicate
    database.transaction(() -> database.command("opencypher", "MERGE (n:K {k:[1.5, 2]}) ON CREATE SET n.id = 'dup'"));
    assertThat(idsListKey("MATCH (n:K) RETURN n.id AS id ORDER BY id", "id", Map.of())).containsExactly("stored");

    // a CREATE of either spelling, and of nested equal lists, collides with the stored key
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", "CREATE (n:K {k:[1.5, 2], id:'dup2'})"))).isInstanceOf(DuplicatedKeyException.class);
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", "CREATE (n:K {k:[1.5, 2.0], id:'dup3'})"))).isInstanceOf(DuplicatedKeyException.class);

    database.transaction(() -> database.command("opencypher", "CREATE (:K {k:[[1, 2.0], 3], id:'nested'})"));
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", "CREATE (n:K {k:[[1.0, 2], 3.0], id:'nested2'})"))).isInstanceOf(
        DuplicatedKeyException.class);

    assertThat(idsListKey("MATCH (a:K), (b:K) WHERE a.id < b.id AND a.k = b.k RETURN a.id AS id", "id", Map.of())).isEmpty();
    assertThat(idsListKey("MATCH (n:K) RETURN n.id AS id ORDER BY id", "id", Map.of())).containsExactly("nested", "stored");
  }

  private List<Object> idsListKey(final String query, final String column, final Map<String, Object> params) {
    final List<Object> idsListKey = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      while (rs.hasNext())
        idsListKey.add(rs.next().getProperty(column));
    }
    return idsListKey;
  }

  /*
   * Regression tests for #12160. Since #11615 an index on a property nothing declares keys a list by its canonical text, each
   * floating point element spelled without trailing zeros: {@code [1.5, 2.0]} is the key {@code "[1.5, 2]"}. Builds before it
   * keyed the same list by {@code List.toString()}, {@code "[1.5, 2.0]"}, and a database they wrote keeps those entries. A seek
   * missed them, MERGE created a second node, a uniqueness constraint let a copy in, and a delete left the entry behind.
   * <p>
   * The entries are written here as an older build wrote them: the canonical entry of each record is replaced with the
   * {@code List.toString()} text of its list, and the schema entry of the index loses the marker this build writes for an index whose
   * keys are all canonical, as a database an older build wrote has none.
   */
  // Regression: #12160
  @Test
  void legacyEntriesAreFoundMergedAndRemoved() throws IOException {
    database.command("opencypher", "CREATE INDEX FOR (n:U) ON (n.v)");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:U {id: 0, v: $v})", Map.of("v", List.of(1.5, 2.0)));
      database.command("opencypher", "CREATE (:U {id: 1, v: $v})", Map.of("v", List.of(1.0)));
      database.command("opencypher", "CREATE (:U {id: 2, v: $v})", Map.of("v", List.of(List.of(1.0, 2.0), "a")));
      database.command("opencypher", "CREATE (:U {id: 3, v: $v})", Map.of("v", List.of(1, 2)));
      // a STRING that spells the old key of the list of id 0: the same entry text, another value
      database.command("opencypher", "CREATE (:U {id: 4, v: '[1.5, 2.0]'})");
    });
    writeLegacyEntries("U[v]", "U");
    assertThat(checkDatabaseErrors()).isZero();

    final String seek = "MATCH (n:U) WHERE n.v = $p RETURN n.id AS id ORDER BY id";
    assertThat(idsLegacyList(seek, Map.of("p", List.of(1.5, 2.0)))).containsExactly(0);
    assertThat(idsLegacyList(seek, Map.of("p", List.of(1.0)))).containsExactly(1);
    assertThat(idsLegacyList(seek, Map.of("p", List.of(List.of(1.0, 2.0), "a")))).containsExactly(2);
    assertThat(idsLegacyList(seek, Map.of("p", List.of(1, 2)))).containsExactly(3);
    assertThat(idsLegacyList(seek, Map.of("p", "[1.5, 2.0]"))).containsExactly(4);
    assertThat(idsLegacyList("SELECT id FROM U WHERE v = :p", Map.of("p", List.of(1.5, 2.0)), "sql")).containsExactly(0);

    // MERGE finds the node an older build indexed rather than creating a second one
    database.transaction(() -> database.command("opencypher", "MERGE (n:U {v: $v}) ON CREATE SET n.id = 100", Map.of("v", List.of(1.0))));
    assertThat(idsLegacyList("MATCH (n:U) RETURN n.id AS id ORDER BY id", Map.of())).containsExactly(0, 1, 2, 3, 4);

    // an update and a delete take the old entry with them
    database.transaction(() -> database.command("opencypher", "MATCH (n:U {id: 1}) SET n.v = [9]"));
    database.transaction(() -> database.command("opencypher", "MATCH (n:U {id: 0}) DELETE n"));
    assertThat(idsLegacyList(seek, Map.of("p", List.of(1.0)))).isEmpty();
    assertThat(idsLegacyList(seek, Map.of("p", List.of(9)))).containsExactly(1);
    assertThat(idsLegacyList(seek, Map.of("p", List.of(1.5, 2.0)))).isEmpty();
    assertThat(idsLegacyList(seek, Map.of("p", "[1.5, 2.0]"))).containsExactly(4);
    assertThat(database.getSchema().getIndexByName("U[v]").countEntries()).isEqualTo(4L);
    assertThat(checkDatabaseErrors()).isZero();
  }

  // Regression: #12160
  @Test
  void uniqueConstraintRefusesACopyOfALegacyKey() throws IOException {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:K) REQUIRE n.v IS UNIQUE");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:K {id: 0, v: $v})", Map.of("v", List.of(1.5, 2.0)));
      database.command("opencypher", "CREATE (:K {id: 1, v: '[1.0]'})");
    });
    writeLegacyEntries("K[v]", "K");
    assertThat(checkDatabaseErrors()).isZero();

    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", "CREATE (:K {id: 2, v: $v})", Map.of("v", List.of(1.5, 2.0)))))
        .isInstanceOf(DuplicatedKeyException.class);
    // the STRING '[1.0]' and the list [1.0] were one key before #11615 and are two keys now: the list is no copy of the string
    database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 3, v: $v})", Map.of("v", List.of(1.0))));

    // once the holder of the old key is gone, its value can be written again
    database.transaction(() -> database.command("opencypher", "MATCH (n:K {id: 0}) DELETE n"));
    database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 4, v: $v})", Map.of("v", List.of(1.5, 2.0))));
    assertThat(idsLegacyList("MATCH (n:K) RETURN n.id AS id ORDER BY id", Map.of())).containsExactly(1, 3, 4);
    assertThat(checkDatabaseErrors()).isZero();
  }

  // Regression: #12160
  /**
   * The STRING '[1.5, 2.0]' spells the old key of the list [1.5, 2.0], and since #11615 the two are different keys: an old entry
   * of the list is no holder of the STRING, for a seek or for the uniqueness check (PR #12166 review).
   */
  @Test
  void aStringSpelledLikeAnOldListKeyIsNotTheList() throws IOException {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:K) REQUIRE n.v IS UNIQUE");
    database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 0, v: $v})", Map.of("v", List.of(1.5, 2.0))));
    writeLegacyEntries("K[v]", "K");

    database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 1, v: '[1.5, 2.0]'})"));
    // SQL answers the rows of the seek as they are, so a holder that does not hold the STRING would be one of them
    assertThat(idsLegacyList("SELECT id FROM K WHERE v = :p", Map.of("p", "[1.5, 2.0]"), "sql")).containsExactly(1);
    assertThat(idsLegacyList("SELECT id FROM K WHERE v = :p", Map.of("p", List.of(1.5, 2.0)), "sql")).containsExactly(0);
    assertThat(checkDatabaseErrors()).isZero();
  }

  // Regression: #12160
  /**
   * An old entry is found by the spelling it was written with, as the build that wrote it found it. Another spelling of the same
   * list ([1.5, 2] for an entry written for [1.5, 2.0]) is one key only once the index is rebuilt, which writes every entry under
   * the canonical key (#11777 was that gap in the old builds).
   */
  @Test
  void rebuildKeysTheLegacyEntriesCanonically() throws IOException {
    database.command("opencypher", "CREATE INDEX FOR (n:U) ON (n.v)");
    database.transaction(() -> database.command("opencypher", "CREATE (:U {id: 0, v: $v})", Map.of("v", List.of(1.5, 2.0))));
    writeLegacyEntries("U[v]", "U");

    final String seek = "MATCH (n:U) WHERE n.v = $p RETURN n.id AS id ORDER BY id";
    assertThat(idsLegacyList(seek, Map.of("p", List.of(1.5, 2.0)))).containsExactly(0);
    database.command("sql", "REBUILD INDEX `U[v]`");
    assertThat(idsLegacyList(seek, Map.of("p", List.of(1.5, 2.0)))).containsExactly(0);
    assertThat(idsLegacyList(seek, Map.of("p", List.of(1.5, 2)))).containsExactly(0);
    assertThat(checkDatabaseErrors()).isZero();
  }

  // Regression: #12160
  /**
   * A composite key: the old entry of a list next to a DECIMAL. The index compares 1.0 and 1.00 as one DECIMAL, so the holder of
   * an old entry holds the key whatever scale the lookup gives it (PR #12166 review).
   */
  @Test
  void legacyHolderOfACompositeKeyMatchesUnderTheIndexComparator() throws IOException {
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE PROPERTY C.d DECIMAL");
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:C) REQUIRE (n.v, n.d) IS UNIQUE");
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newVertex("C").set("id", 0).set("v", List.of(1.5, 2.0))
        .set("d", new BigDecimal("1.0")).save().getIdentity());

    final TypeIndex written = (TypeIndex) database.getSchema().getIndexByName("C[v,d]");
    database.transaction(() -> {
      for (final IndexInternal bucketIndex : written.getIndexesOnBuckets())
        if (bucketIndex.getAssociatedBucketId() == rid[0].getBucketId()) {
          bucketIndex.remove(new Object[] { List.of(1.5, 2.0), new BigDecimal("1.0") }, rid[0]);
          bucketIndex.put(new Object[] { "[1.5, 2.0]", new BigDecimal("1.0") }, new RID[] { rid[0] });
        }
    });
    reopenAsAnOlderBuildLeftIt();

    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("C[v,d]");
    final List<RID> found = new ArrayList<>();
    try (final IndexCursor cursor = typeIndex.get(new Object[] { List.of(1.5, 2.0), new BigDecimal("1.00") })) {
      while (cursor.hasNext())
        found.add(cursor.next().getIdentity());
    }
    assertThat(found).containsExactly(rid[0]);

    assertThatThrownBy(() -> database.transaction(() -> database.newVertex("C").set("id", 1).set("v", List.of(1.5, 2.0))
        .set("d", new BigDecimal("1.00")).save())).isInstanceOf(DuplicatedKeyException.class);
    assertThat(checkDatabaseErrors()).isZero();
  }

  /**
   * Replaces, in the bucket indexes of {@code indexName}, each record's entry with the one a build before #11615 wrote for it:
   * a list keyed by {@code List.toString()}.
   */
  private void writeLegacyEntries(final String indexName, final String typeName) throws IOException {
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(indexName);
    final List<String> written = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid, v FROM " + typeName)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Object value = row.getProperty("v");
          if (!(value instanceof List<?> list))
            continue;
          final RID rid = row.getProperty("rid");
          for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
            if (bucketIndex.getAssociatedBucketId() == rid.getBucketId()) {
              bucketIndex.remove(new Object[] { list }, rid);
              bucketIndex.put(new Object[] { list.toString() }, new RID[] { rid });
              written.add(list.toString());
            }
        }
      }
    });
    // the entries are the old ones now
    try (final IndexCursor cursor = typeIndex.iterator(true)) {
      final List<String> keys = new ArrayList<>();
      while (cursor.hasNext()) {
        cursor.next();
        keys.add(String.valueOf(cursor.getKeys()[0]));
      }
      assertThat(written).isNotEmpty();
      assertThat(keys).containsAll(written).doesNotContain("[1.5, 2]", "[1]");
    }
    reopenAsAnOlderBuildLeftIt();
  }

  /** Reopens the database with the schema entries an older build writes: without the marker of an index whose keys are all canonical. */
  private void reopenAsAnOlderBuildLeftIt() throws IOException {
    database.close();
    LegacyKeyIndexes.forgetCanonicalKeys(getDatabasePath());
    database = factory.open();
  }

  private long checkDatabaseErrors() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result result = rs.next();
      return result.<Number>getProperty("totalErrors").longValue();
    }
  }

  private List<Integer> idsLegacyList(final String query, final Map<String, Object> params) {
    return idsLegacyList(query, params, "opencypher");
  }

  private List<Integer> idsLegacyList(final String query, final Map<String, Object> params, final String language) {
    final List<Integer> idsLegacyList = new ArrayList<>();
    try (final ResultSet rs = database.query(language, query, params)) {
      while (rs.hasNext())
        idsLegacyList.add(rs.next().<Number>getProperty("id").intValue());
    }
    return idsLegacyList;
  }

  /*
   * Regression tests for #12233, the number counterpart of #12160. Since #9132 an index on a property nothing declares keys a
   * floating point number by its canonical text: {@code 1.0} is the key {@code "1"}, {@code -0.0} is {@code "0"} and {@code 1e300}
   * is its full decimal expansion. 26.9.1 keyed the same numbers by {@code Double.toString()}: {@code "1.0"}, {@code "-0.0"},
   * {@code "1.0E300"}. A database it wrote keeps those entries: a seek missed them, MERGE created a second node, a uniqueness
   * constraint let a copy in and CHECK DATABASE reported them.
   * <p>
   * The entries are written here as 26.9.1 wrote them: the canonical entry of each record is replaced with the
   * {@code Double.toString()} text of its number, and the schema entry of the index loses the marker this build writes for an index
   * whose keys are all canonical, as a database 26.9.1 wrote has none.
   */
  private static final List<Double> OLD_SPELLED = List.of(1.0, -0.0, 1e300);

  // Regression: #12233
  @Test
  void legacyNumberEntriesAreFoundMergedAndRemoved() throws IOException {
    database.command("opencypher", "CREATE INDEX FOR (n:U) ON (n.v)");
    database.transaction(() -> {
      for (int i = 0; i < OLD_SPELLED.size(); i++)
        database.command("opencypher", "CREATE (:U {id: $id, v: $v})", Map.of("id", i, "v", OLD_SPELLED.get(i)));
      database.command("opencypher", "CREATE (:U {id: 3, v: 2.5})");
      // a STRING that spells the old key of the number of id 0: the same entry text, another value
      database.command("opencypher", "CREATE (:U {id: 4, v: '1.0'})");
    });
    writeLegacyEntriesLegacyNumber("U[v]", "U");
    assertThat(checkDatabaseErrorsLegacyNumber()).isZero();

    final String seek = "MATCH (n:U) WHERE n.v = $p RETURN n.id AS id ORDER BY id";
    for (int i = 0; i < OLD_SPELLED.size(); i++)
      assertThat(idsLegacyNumber(seek, Map.of("p", OLD_SPELLED.get(i)))).as("seek %s", OLD_SPELLED.get(i)).containsExactly(i);
    assertThat(idsLegacyNumber(seek, Map.of("p", 2.5))).containsExactly(3);
    assertThat(idsLegacyNumber(seek, Map.of("p", "1.0"))).containsExactly(4);
    assertThat(idsLegacyNumber("SELECT id FROM U WHERE v = :p", Map.of("p", 1.0), "sql")).containsExactly(0);

    // MERGE finds the node 26.9.1 indexed rather than creating a second one
    database.transaction(() -> database.command("opencypher", "MERGE (n:U {v: $v}) ON CREATE SET n.id = 100", Map.of("v", 1e300)));
    assertThat(idsLegacyNumber("MATCH (n:U) RETURN n.id AS id ORDER BY id", Map.of())).containsExactly(0, 1, 2, 3, 4);

    // an update and a delete take the old entry with them
    database.transaction(() -> database.command("opencypher", "MATCH (n:U {id: 1}) SET n.v = 9.5"));
    database.transaction(() -> database.command("opencypher", "MATCH (n:U {id: 0}) DELETE n"));
    assertThat(idsLegacyNumber(seek, Map.of("p", -0.0))).isEmpty();
    assertThat(idsLegacyNumber(seek, Map.of("p", 9.5))).containsExactly(1);
    assertThat(idsLegacyNumber(seek, Map.of("p", 1.0))).isEmpty();
    assertThat(idsLegacyNumber(seek, Map.of("p", "1.0"))).containsExactly(4);
    assertThat(database.getSchema().getIndexByName("U[v]").countEntries()).isEqualTo(4L);
    assertThat(checkDatabaseErrorsLegacyNumber()).isZero();
  }

  // Regression: #12233
  @Test
  void uniqueConstraintRefusesACopyOfALegacyNumber() throws IOException {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:K) REQUIRE n.v IS UNIQUE");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:K {id: 0, v: 1.0})");
      database.command("opencypher", "CREATE (:K {id: 1, v: '-0.0'})");
    });
    writeLegacyEntriesLegacyNumber("K[v]", "K");
    assertThat(checkDatabaseErrorsLegacyNumber()).isZero();

    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 2, v: 1.0})")))
        .isInstanceOf(DuplicatedKeyException.class);
    // the STRING '-0.0' and the number -0.0 were one key in 26.9.1 and are two keys now: the number is no copy of the string
    database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 3, v: $v})", Map.of("v", -0.0)));

    // once the holder of the old key is gone, its value can be written again
    database.transaction(() -> database.command("opencypher", "MATCH (n:K {id: 0}) DELETE n"));
    database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 4, v: 1.0})"));
    assertThat(idsLegacyNumber("MATCH (n:K) RETURN n.id AS id ORDER BY id", Map.of())).containsExactly(1, 3, 4);
    assertThat(checkDatabaseErrorsLegacyNumber()).isZero();
  }

  // Regression: #12233
  /**
   * The STRING '1.0' spells the old key of the number 1.0, and since #9132 the two are different keys: an old entry of the number
   * is no holder of the STRING, for a seek or for the uniqueness check (PR #12166 review).
   */
  @Test
  void aStringSpelledLikeAnOldNumberKeyIsNotTheNumber() throws IOException {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:K) REQUIRE n.v IS UNIQUE");
    database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 0, v: 1.0})"));
    writeLegacyEntriesLegacyNumber("K[v]", "K");

    database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 1, v: '1.0'})"));
    // SQL answers the rows of the seek as they are, so a holder that does not hold the STRING would be one of them
    assertThat(idsLegacyNumber("SELECT id FROM K WHERE v = :p", Map.of("p", "1.0"), "sql")).containsExactly(1);
    assertThat(idsLegacyNumber("SELECT id FROM K WHERE v = :p", Map.of("p", 1.0), "sql")).containsExactly(0);
    assertThat(checkDatabaseErrorsLegacyNumber()).isZero();
  }

  // Regression: #12233
  /** After REBUILD INDEX every entry is under the canonical key: 1.0 and 1 are one key again. */
  @Test
  void rebuildKeysTheLegacyNumbersCanonically() throws IOException {
    database.command("opencypher", "CREATE INDEX FOR (n:U) ON (n.v)");
    database.transaction(() -> database.command("opencypher", "CREATE (:U {id: 0, v: 1.0})"));
    writeLegacyEntriesLegacyNumber("U[v]", "U");

    final String seek = "MATCH (n:U) WHERE n.v = $p RETURN n.id AS id ORDER BY id";
    assertThat(idsLegacyNumber(seek, Map.of("p", 1.0))).containsExactly(0);
    database.command("sql", "REBUILD INDEX `U[v]`");
    assertThat(idsLegacyNumber(seek, Map.of("p", 1.0))).containsExactly(0);
    assertThat(idsLegacyNumber(seek, Map.of("p", 1L))).containsExactly(0);
    assertThat(checkDatabaseErrorsLegacyNumber()).isZero();
  }

  /**
   * Replaces, in the bucket indexes of {@code indexName}, the entry of each record holding a double with the one 26.9.1 wrote
   * for it: the number keyed by {@code Double.toString()}.
   */
  private void writeLegacyEntriesLegacyNumber(final String indexName, final String typeName) throws IOException {
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(indexName);
    database.transaction(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid, v FROM " + typeName)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          if (!(row.getProperty("v") instanceof Double number))
            continue;
          final RID rid = row.getProperty("rid");
          for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
            if (bucketIndex.getAssociatedBucketId() == rid.getBucketId()) {
              bucketIndex.remove(new Object[] { number }, rid);
              bucketIndex.put(new Object[] { number.toString() }, new RID[] { rid });
            }
        }
      }
    });
    // the entries are the old ones now: the canonical key of a whole-number double finds nothing by itself
    try (final IndexCursor cursor = typeIndex.iterator(true)) {
      final List<String> keys = new ArrayList<>();
      while (cursor.hasNext()) {
        cursor.next();
        keys.add(String.valueOf(cursor.getKeys()[0]));
      }
      assertThat(keys).contains("1.0").doesNotContain("1");
    }
    database.close();
    LegacyKeyIndexes.forgetCanonicalKeys(getDatabasePath());
    database = factory.open();
  }

  private long checkDatabaseErrorsLegacyNumber() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      return rs.next().<Number>getProperty("totalErrors").longValue();
    }
  }

  private List<Integer> idsLegacyNumber(final String query, final Map<String, Object> params) {
    return idsLegacyNumber(query, params, "opencypher");
  }

  private List<Integer> idsLegacyNumber(final String query, final Map<String, Object> params, final String language) {
    final List<Integer> idsLegacyNumber = new ArrayList<>();
    try (final ResultSet rs = database.query(language, query, params)) {
      while (rs.hasNext())
        idsLegacyNumber.add(rs.next().<Number>getProperty("id").intValue());
    }
    return idsLegacyNumber;
  }
}
