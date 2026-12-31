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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeIndexBuilder;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16311: an integer past 2^53 and the FLOAT that holds the same number are equal for openCypher, but the index of a property
 * nothing declares keys the first by its digits and the second by its shortest decimal: -2^63 is {@code -9223372036854775808} and
 * {@code -9223372036854776000}. A lookup of one missed the other. An index must not change an answer: Neo4j returns both.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherIndexLargeNumberTest extends TestHelper {
  private static final long   TWO_60       = 1L << 60;
  /** The number the shortest decimal of 2^60 as a FLOAT reads as: another number. */
  private static final long   TWO_60_TEXT  = 1152921504606847000L;
  private static final double TWO_70       = 0x1p70;
  private static final double SHORT_1E23   = 1e23;

  private static final Object[] VALUES = { Long.MIN_VALUE, (double) Long.MIN_VALUE, TWO_60, (double) TWO_60, TWO_60_TEXT, TWO_60 + 1,
      Long.MAX_VALUE, 0x1p63, TWO_70, new BigDecimal(TWO_70), SHORT_1E23, 1L << 53, 0x1p53, (1L << 53) + 1, 3L, 3.0d, 0x1p80f,
      Double.NaN, Double.POSITIVE_INFINITY, "1152921504606846976", "1152921504606847000" };

  private static final String[] QUERIES = {
      "MATCH (n:T {k: $v}) RETURN n.id AS id ORDER BY id",
      "MATCH (n:T) WHERE n.k = $v RETURN n.id AS id ORDER BY id",
      "MATCH (n:T) WHERE n.k IN [$v, 'none'] RETURN n.id AS id ORDER BY id",
      "MATCH (n:T) WHERE n.k IN $list RETURN n.id AS id ORDER BY id",
      "UNWIND $list AS v MATCH (n:T) WHERE n.k = v RETURN n.id AS id ORDER BY id",
      "UNWIND $list AS v MATCH (n:T {k: v}) RETURN n.id AS id ORDER BY id",
      "MATCH (n:T) WHERE n.k = $v RETURN count(n) AS id",
      "MATCH (n:T {k: $v, g: 1}) RETURN n.id AS id ORDER BY id",
      "MATCH (n:T) WHERE n.k = $v OR n.k = 'none' RETURN n.id AS id ORDER BY id",
      "MATCH (n:T|U) WHERE n.k = $v RETURN n.id AS id ORDER BY id",
      "MATCH ()-[r:R]->() WHERE r.k = $v RETURN r.id AS id ORDER BY id",
      "MATCH ()-[r:R {k: $v}]->() RETURN r.id AS id ORDER BY id" };

  @Test
  void theLiteralsOfTheReport() {
    command("CREATE (:T2 {id: 2, k: -9223372036854775808.0})");
    final String query = "MATCH (n:T2) WHERE n.k = -9223372036854775808 RETURN n.id AS id";
    assertThat(ids(query, Map.of())).containsExactly("2");
    command("CREATE INDEX FOR (n:T2) ON (n.k)");
    assertThat(ids(query, Map.of())).containsExactly("2");
    // the other way round: an integer found by a FLOAT
    command("CREATE (:T2 {id: 3, k: -9223372036854775808})");
    assertThat(ids("MATCH (n:T2) WHERE n.k = -9223372036854775808.0 RETURN n.id AS id ORDER BY id", Map.of())).containsExactly("2", "3");
  }

  @Test
  void anIndexCreatedAfterTheDataChangesNoAnswer() {
    createData();
    assertIndexesChangeNoAnswer("CREATE INDEX FOR (n:T) ON (n.k)", "CREATE INDEX FOR (n:U) ON (n.k)", "CREATE INDEX FOR ()-[r:R]-() ON (r.k)");
  }

  @Test
  void theLeadingColumnOfACompositeIndexChangesNoAnswer() {
    createData();
    assertIndexesChangeNoAnswer("CREATE INDEX FOR (n:T) ON (n.k, n.g)", "CREATE INDEX FOR (n:U) ON (n.k, n.g)",
        "CREATE INDEX FOR ()-[r:R]-() ON (r.k, r.id)");
  }

  @Test
  void aHashIndexChangesNoAnswer() {
    createData();
    final List<List<String>> without = answers();
    final TypeIndexBuilder builder = database.getSchema().buildTypeIndex("T", new String[] { "k" });
    builder.withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.STRING });
    builder.withType(Schema.INDEX_TYPE.HASH).withUnique(false).create();
    assertSameAnswers(answers(), without);
  }

  @Test
  void theEntriesOfTheOpenTransactionAreFound() {
    command("CREATE INDEX FOR (n:T) ON (n.k)");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:T {id: 1, k: $v})", Map.of("v", (double) TWO_60)).close();
      assertThat(ids(QUERIES[1], Map.of("v", TWO_60))).containsExactly("1");
    });
  }

  @Test
  void mergeFindsTheEqualNumber() {
    command("CREATE INDEX FOR (n:T) ON (n.k)");
    command("CREATE INDEX FOR (n:C) ON (n.k, n.g)");
    for (final String label : new String[] { "T", "C" }) {
      final String merge = "MERGE (n:" + label + " {k: $v}) ON CREATE SET n.id = $id RETURN n.id AS id";
      assertThat(merge(merge, (double) TWO_60, 1)).containsExactly("1");
      assertThat(merge(merge, TWO_60, 2)).containsExactly("1");
      assertThat(merge(merge, Long.MIN_VALUE, 3)).containsExactly("3");
      assertThat(merge(merge, (double) Long.MIN_VALUE, 4)).containsExactly("3");
      // the shortest decimal of 2^60 is another number
      assertThat(merge(merge, TWO_60_TEXT, 5)).containsExactly("5");
    }
  }

  @Test
  void lookupByKeyFindsTheEqualNumberOnce() {
    command("CREATE INDEX FOR (n:T) ON (n.k)");
    command("CREATE (:T {id: 1, k: -9223372036854775808.0}), (:T {id: 2, k: -9223372036854775808})");
    for (final Object key : new Object[] { Long.MIN_VALUE, (double) Long.MIN_VALUE })
      database.transaction(() -> {
        final List<Integer> found = new ArrayList<>();
        try (final IndexCursor cursor = database.lookupByKey("T", "k", key)) {
          while (cursor.hasNext()) {
            final Identifiable next = cursor.next();
            found.add(((Number) next.asVertex().get("id")).intValue());
          }
        }
        assertThat(found).containsExactlyInAnyOrder(1, 2);
      });
  }

  private void createData() {
    for (int i = 0; i < VALUES.length; i++) {
      final Map<String, Object> params = Map.of("id", i, "v", VALUES[i]);
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:T {id: $id, k: $v, g: 1})", params).close();
        database.command("opencypher", "CREATE (:U {id: 100 + $id, k: $v, g: 1})", params).close();
        database.command("opencypher", "CREATE (:A)-[:R {id: $id, k: $v}]->(:B)", params).close();
      });
    }
  }

  private void assertIndexesChangeNoAnswer(final String... indexes) {
    final List<List<String>> without = answers();
    // the numbers this is about are equal without an index: -2^63 and -2^63.0, 2^60 and 2^60.0
    assertThat(without.getFirst()).contains("0", "1");
    for (final String index : indexes)
      command(index);
    assertSameAnswers(answers(), without);
  }

  private static void assertSameAnswers(final List<List<String>> with, final List<List<String>> without) {
    // only the answers that differ: the whole table is hundreds of them
    final List<String> different = new ArrayList<>();
    for (int i = 0; i < without.size(); i++)
      if (!with.get(i).equals(without.get(i)))
        different.add("with the index " + with.get(i) + ", without " + without.get(i));
    assertThat(different).isEmpty();
  }

  private List<List<String>> answers() {
    final List<List<String>> answers = new ArrayList<>();
    for (final Object value : VALUES)
      for (final String query : QUERIES) {
        final List<String> answer = new ArrayList<>();
        answer.addAll(ids(query, Map.of("v", value, "list", List.of(value))));
        answer.add(query + " with " + value + " (" + value.getClass().getSimpleName() + ")");
        answers.add(answer);
      }
    return answers;
  }

  private List<String> merge(final String merge, final Object value, final int id) {
    final List<String> found = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", merge, Map.of("v", value, "id", id))) {
        while (rs.hasNext())
          found.add(String.valueOf(rs.next().<Object>getProperty("id")));
      }
    });
    return found;
  }

  private List<String> ids(final String query, final Map<String, Object> params) {
    final List<String> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      while (rs.hasNext())
        ids.add(String.valueOf(rs.next().<Object>getProperty("id")));
    }
    return ids;
  }

  private void command(final String command) {
    if (command.startsWith("CREATE INDEX"))
      database.command("opencypher", command).close();
    else
      database.transaction(() -> database.command("opencypher", command).close());
  }
}
