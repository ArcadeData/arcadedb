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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A MERGE is run for every row before the clause after it runs for any (Neo4j plants an {@code Eager} between the two when that
 * clause adds what the MERGE matches). A {@code CALL { ... CREATE ... }} body, and a CREATE whose rows are written in batches,
 * were not weighed against the labels and relationship types the MERGE matches on, so past the first two pull batches (200 rows)
 * the MERGE of a later row matched the nodes the earlier rows had created, handed the row on once per match and the
 * statement multiplied: {@code UNWIND range(1, 250) AS i MERGE (c:C {id: i % 4}) CALL { WITH i CREATE (:C {id: 1}) }} ran out
 * of memory where Neo4j 5.26 leaves 254 nodes (its CALL needs a WITH after the MERGE; the tests write it). A CALL body that deletes
 * what the MERGE matches is the same defect (a FOREACH body is issue #14473). The controls pin that a CREATE adding
 * nothing a MERGE can match keeps streaming: no EAGER in the plan.
 */
class CypherMergeThenCallCreateBarrierTest extends TestHelper {

  private static final int    ROWS  = 201;
  private static final String EAGER = "EAGER";

  @Test
  void aBodyThatCreatesTheMergedLabelDoesNotFeedTheMergeOfLaterRows() {
    assertThat(rows("UNWIND range(1, " + ROWS + ") AS i MERGE (c:C {id: i % 4}) WITH i CALL { WITH i CREATE (:C {id: 1}) } RETURN i"))
        .isEqualTo(ROWS);
    assertThat(count("MATCH (c:C) RETURN count(c) AS c")).as("four merged nodes and one created per row").isEqualTo(4L + ROWS);
  }

  @Test
  void aBodyThatCreatesTheMergedLabelBehindAWithDoesNotFeedTheMergeOfLaterRows() {
    assertThat(count("UNWIND range(1, " + ROWS + ") AS i MERGE (c:C {id: i % 4}) WITH c, i CALL { WITH i CREATE (:C {id: 1}) } RETURN count(*) AS c"))
        .isEqualTo(ROWS);
    assertThat(count("MATCH (c:C) RETURN count(c) AS c")).isEqualTo(4L + ROWS);
  }

  @Test
  void aBodyThatCreatesTheMergedRelationshipTypeDoesNotFeedTheMergeOfLaterRows() {
    assertThat(rows("UNWIND range(1, " + ROWS + ") AS i MERGE (:P {id: 1})-[:R]->(:Q {id: 1}) WITH i CALL { WITH i CREATE (:P {id: 1})-[:R]->(:Q {id: 1}) } RETURN i"))
        .isEqualTo(ROWS);
    assertThat(count("MATCH (p:P) RETURN count(p) AS c")).isEqualTo(1L + ROWS);
    assertThat(count("MATCH (:P)-[r:R]->(:Q) RETURN count(r) AS c")).isEqualTo(1L + ROWS);
  }

  @Test
  void aCreateWrittenInBatchesDoesNotFeedTheMergeOfLaterRows() {
    final Object saved = GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.getValue();
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(100);
    try {
      assertThat(rows("UNWIND range(1, 101) AS i MERGE (c:C {id: i % 4}) CREATE (:C {id: 1}) RETURN i")).isEqualTo(101);
      assertThat(count("MATCH (c:C) RETURN count(c) AS c")).isEqualTo(4L + 101);
    } finally {
      GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(saved);
    }
  }

  @Test
  void aBodyThatCreatesAnotherLabelStillRunsOnceForEveryRow() {
    assertThat(rows("UNWIND range(1, " + ROWS + ") AS i MERGE (c:C {id: i % 4}) WITH i CALL { WITH i CREATE (:E {id: i}) } RETURN i"))
        .isEqualTo(ROWS);
    assertThat(count("MATCH (c:C) RETURN count(c) AS c")).isEqualTo(4L);
    assertThat(count("MATCH (e:E) RETURN count(e) AS c")).isEqualTo((long) ROWS);
    assertThat(explain("UNWIND range(1, " + ROWS + ") AS i MERGE (c:C {id: i % 4}) WITH i CALL { WITH i CREATE (:E {id: i}) } RETURN i"))
        .as("a body that creates no merged label keeps streaming").doesNotContain(EAGER);
  }

  @Test
  void aBodyThatCreatesTheMergedLabelPlansTheBarrier() {
    assertThat(explain("UNWIND range(1, " + ROWS + ") AS i MERGE (c:C {id: i % 4}) WITH i CALL { WITH i CREATE (:C {id: 1}) } RETURN i"))
        .contains(EAGER);
  }

  @Test
  void aBodyThatDeletesTheMergedRelationshipDoesNotMakeTheMergeOfLaterRowsCreateItAgain() {
    assertThat(count("UNWIND range(1, " + ROWS + ") AS i MERGE (a:A)-[r:R]->(b:B) WITH r CALL { WITH r DELETE r } RETURN count(*) AS c"))
        .isEqualTo(ROWS);
    assertThat(count("MATCH (a:A) RETURN count(a) AS c")).as("the MERGE of every row ran before any DELETE").isEqualTo(1L);
    assertThat(count("MATCH (b:B) RETURN count(b) AS c")).isEqualTo(1L);
  }

  @Test
  void aCreateAfterAMergeByPropertiesAloneDoesNotFeedTheMergeOfLaterRows() {
    assertThat(rows("UNWIND range(1, " + ROWS + ") AS i MERGE (c {id: i % 4}) WITH i CALL { WITH i CREATE (:X {id: 1}) } RETURN i"))
        .isEqualTo(ROWS);
    assertThat(count("MATCH (n) WHERE n.id IS NOT NULL RETURN count(n) AS c")).isEqualTo(4L + ROWS);
  }

  @Test
  void aBodyThatCreatesALabelLessNodeWithAMapIsNoReference() {
    // in a body the bound names are not known: a named node with a map creates a node, which a MERGE by properties alone finds
    final String query = "UNWIND range(1, " + ROWS + ") AS i MERGE (c {id: i % 4}) WITH i CALL { WITH i CREATE (n {id: 1}) } RETURN i";
    assertThat(explain(query)).contains(EAGER);
    assertThat(rows(query)).isEqualTo(ROWS);
    assertThat(count("MATCH (n) WHERE n.id IS NOT NULL RETURN count(n) AS c")).isEqualTo(4L + ROWS);
  }

  @Test
  void aCreateAfterAMergeOfAnyNodeDoesNotFeedTheMergeOfLaterRows() {
    assertThat(rows("UNWIND range(1, " + ROWS + ") AS i MERGE (c) WITH i CALL { WITH i CREATE (:X) } RETURN i")).isEqualTo(ROWS);
    assertThat(count("MATCH (n) RETURN count(n) AS c")).as("one merged node and one created per row").isEqualTo(1L + ROWS);
  }

  @Test
  void aCreateThatHangsOnTheMergedNodeKeepsStreaming() {
    final String query = "UNWIND range(1, " + ROWS + ") AS i MERGE (c:C {id: i % 4}) CREATE (c)-[:S]->(:X {id: i}) RETURN i";
    assertThat(explain(query)).as("a bound node is a reference: it creates no :C").doesNotContain(EAGER);
    assertThat(rows(query)).isEqualTo(ROWS);
    assertThat(count("MATCH (c:C) RETURN count(c) AS c")).isEqualTo(4L);
    assertThat(count("MATCH (:C)-[s:S]->(:X) RETURN count(s) AS c")).isEqualTo((long) ROWS);
  }

  @Test
  void aCreatedNodeOfAMergedPathLabelWithoutItsRelationshipKeepsStreaming() {
    // a path MERGE matches its relationships: a node created with none of them adds no match
    final String query = "UNWIND range(1, " + ROWS + ") AS i MERGE (:P {id: 1})-[:R]->(:Q {id: 1}) CREATE (:P {id: 1}) RETURN i";
    assertThat(explain(query)).doesNotContain(EAGER);
    assertThat(rows(query)).isEqualTo(ROWS);
    assertThat(count("MATCH (p:P) RETURN count(p) AS c")).isEqualTo(1L + ROWS);
    assertThat(count("MATCH (:P)-[r:R]->(:Q) RETURN count(r) AS c")).isEqualTo(1L);
  }

  @Test
  void aCreateAfterAMergeThatStartsFromAMatchDoesNotFeedTheMergeOfLaterRows() {
    final Object saved = GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.getValue();
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(100);
    try {
      // a statement that starts with a MATCH and has no clause between it and the writes is planned by the optimizer path
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 101) AS i CREATE (:S {i: i})").close());
      assertThat(rows("MATCH (s:S) MERGE (c:C {id: s.i % 4}) CREATE (:C {id: 1}) RETURN s")).isEqualTo(101);
      assertThat(count("MATCH (c:C) RETURN count(c) AS c")).isEqualTo(4L + 101);
    } finally {
      GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(saved);
    }
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private long rows(final String query) {
    long n = 0;
    database.begin();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        rs.next();
        ++n;
      }
    }
    database.commit();
    return n;
  }

  private long count(final String query) {
    database.begin();
    try (final ResultSet rs = database.command("opencypher", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    } finally {
      database.commit();
    }
  }
}
