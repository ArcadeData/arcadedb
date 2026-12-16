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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A MATCH reads the graph the CREATE, MERGE or CALL subquery before it wrote for every row: Cypher runs a clause for all its rows
 * before the next one starts. Streamed, the MATCH opened its scan once the pipeline had carried the first two pull batches (200
 * rows) past the write, and a scan that is the same for every row kept that answer for all of them, so a MERGE of 300 :P nodes
 * followed by a MATCH of the :P nodes found 200 of them, and {@code MERGE (a:P {id: i}) ... MATCH (b:P {id: i + 250}) MERGE
 * (a)-[:K]->(b)} created no relationship where Neo4j 5.26 creates 50. Every expected count below is the Neo4j 5.26 answer.
 */
class CypherMatchReadsWhatAnEarlierClauseCreatedTest extends TestHelper {
  private static final String EAGER = "EAGER (read/write barrier)";

  private final int bulkCreateBatchSize = (Integer) GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.getValue();

  @AfterEach
  void restore() {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(bulkCreateBatchSize);
  }

  @Test
  void aMatchOfTheMergedLabelSeesEveryMergedNode() {
    assertThat(count("UNWIND range(1, 250) AS i MERGE (a:P {id: i}) WITH a MATCH (b:P) RETURN count(*) AS c")).isEqualTo(62500L);
  }

  @Test
  void aMatchBySeekOfANodeMergedByALaterRowFindsIt() {
    assertThat(count("UNWIND range(1, 300) AS i MERGE (a:P {id: i}) WITH a, i MATCH (b:P {id: i + 250}) MERGE (a)-[:K]->(b) "
        + "RETURN count(*) AS c")).isEqualTo(50L);
    assertThat(count("MATCH ()-[r:K]->() RETURN count(r) AS c")).isEqualTo(50L);
  }

  @Test
  void aMatchByRangeOfTheMergedLabelSeesEveryMergedNode() {
    assertThat(count("UNWIND range(1, 250) AS i MERGE (a:P {id: i}) WITH a, i MATCH (b:P) WHERE b.id > i MERGE (a)-[:AFTER]->(b) "
        + "RETURN count(*) AS c")).isEqualTo(31125L);
    assertThat(count("MATCH ()-[r:AFTER]->() RETURN count(r) AS c")).isEqualTo(31125L);
  }

  @Test
  void aMatchOfTheCreatedLabelSeesEveryCreatedNodeWhateverTheBulkBatchSize() {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(50);
    assertThat(count("UNWIND range(1, 300) AS i CREATE (a:P {id: i}) WITH a, i MATCH (b:P {id: i + 250}) CREATE (a)-[:K]->(b) "
        + "RETURN count(*) AS c")).isEqualTo(50L);
    assertThat(count("MATCH ()-[r:K]->() RETURN count(r) AS c")).isEqualTo(50L);
  }

  @Test
  void aMatchOfTheCreatedRelationshipTypeSeesEveryCreatedRelationship() {
    database.command("opencypher", "UNWIND range(1, 300) AS i CREATE (:A {id: i}), (:B {id: i})").close();
    assertThat(count("MATCH (a:A) MATCH (b:B {id: a.id}) MERGE (a)-[:R]->(b) WITH a, b MATCH (x)-[r:R]->(y) RETURN count(*) AS c"))
        .as("the pairs of the MERGE are all there when the walk of :R opens").isEqualTo(300L * 300L);
  }

  @Test
  void aMatchOfALabelACallBodyCreatedSeesEveryCreatedNode() {
    assertThat(count("UNWIND range(1, 300) AS i CALL { WITH i CREATE (:Q {id: i}) } WITH i MATCH (b:Q {id: i + 250}) RETURN count(*) AS c"))
        .isEqualTo(50L);
    assertThat(count("MATCH (n:Q) RETURN count(n) AS c")).isEqualTo(300L);
  }

  @Test
  void aMatchOfAnotherLabelStillAnswersTheSame() {
    database.command("opencypher", "UNWIND range(1, 300) AS i CREATE (:Other {id: i})").close();
    assertThat(count("UNWIND range(1, 300) AS i MERGE (a:P {id: i}) WITH a, i MATCH (b:Other {id: i}) MERGE (a)-[:K]->(b) "
        + "RETURN count(*) AS c")).isEqualTo(300L);
    assertThat(count("MATCH (a:P)-[r:K]->(b:Other) RETURN count(r) AS c")).isEqualTo(300L);
  }

  @Test
  void aMatchOfACreatedLabelHasTheBarrierAndAMatchOfAnotherLabelKeepsStreaming() {
    assertThat(explain("UNWIND range(1, 150) AS i MERGE (a:P {id: i}) WITH a MATCH (b:P) RETURN count(*)")).contains(EAGER);
    assertThat(explain("UNWIND range(1, 150) AS i CREATE (a:P {id: i}) WITH a MATCH (b:P) RETURN count(*)")).contains(EAGER);
    assertThat(explain("UNWIND range(1, 150) AS i CALL (i) { CREATE (:P {id: i}) } MATCH (b:P) RETURN count(*)")).contains(EAGER);
    assertThat(explain("UNWIND range(1, 150) AS i MERGE (a:P {id: i}) WITH a MATCH (b:Other) RETURN count(*)"))
        .doesNotContain(EAGER);
    assertThat(explain("UNWIND range(1, 150) AS i CALL (i) { CREATE (:P {id: i}) } MATCH (b:Other) RETURN count(*)"))
        .doesNotContain(EAGER);
  }

  @Test
  void aMatchWhosePatternPredicateReadsACreatedLabelHasTheBarrier() {
    assertThat(explain("UNWIND range(1, 150) AS i CREATE (:P {id: i}) WITH i MATCH (o:Other) "
        + "WHERE EXISTS { MATCH (p:P {id: o.id}) } RETURN count(*)")).contains(EAGER);
  }

  @Test
  void aMatchOfANodeBoundBeforeConflictsWithNothing() {
    assertThat(explain("UNWIND range(1, 150) AS i MERGE (a:P {id: i}) WITH a MATCH (a) RETURN count(*)")).doesNotContain(EAGER);
  }

  @Test
  void aCreateThatStartsTheStatementRunsOnceAndPlantsNoBarrier() {
    assertThat(explain("CREATE (a:P {id: 1}) WITH a MATCH (b:P) RETURN count(*)")).doesNotContain(EAGER);
  }

  private String explain(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + cypher)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private long count(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
