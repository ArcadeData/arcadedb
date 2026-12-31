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
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a MERGE sees of the clauses before it and what a DELETE leaves to the clauses after it, within one statement. Cypher runs
 * a clause for all its rows before the next clause starts, and the pull model streams the rows in batches of 100, so a clause
 * that reads what an earlier one wrote (or deleted) answers by how many rows the statement carries unless the planner puts the
 * eager barrier between them.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name carries. The answers are those of Neo4j 5.26.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherMergeDeleteVisibilityTest {
  private static final String EAGER = "+ EAGER (read/write barrier)";

  /** The database of a test, and the statements the nested classes run on it: each in a transaction of its own, and the plan it gets. */
  private abstract static class StatementRunner extends TestHelper {
    /** Runs a statement and answers the last {@code c} column it returned. */
    protected long single(final String cypher) {
      return inTransaction(cypher, true);
    }

    protected void drain(final String cypher) {
      inTransaction(cypher, false);
    }

    private long inTransaction(final String cypher, final boolean readCount) {
      final long[] value = { -1L };
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          while (rs.hasNext()) {
            final Object c = rs.next().getProperty("c");
            if (readCount && c instanceof Number number)
              value[0] = number.longValue();
          }
        }
      });
      return value[0];
    }

    protected String explain(final String cypher) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + cypher)) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Issue #14502: a MERGE directly followed by a DELETE let the MERGE of a later row see the DELETE of an earlier one, and a MATCH
   * after a DELETE of more than 200 rows still read the nodes the first rows had not deleted yet.
   */
  @Nested
  class Issue14502MergeThenDelete extends StatementRunner {
    @Test
    void mergeThenDeleteOfTheRelationshipMergesEveryRowFirst() {
      final String statement = "UNWIND [1, 2, 3] AS i MERGE (a:A {k: 1})-[r:R]->(b:B {k: 2}) DELETE r RETURN count(*) AS c";

      assertThat(single(statement)).isEqualTo(3L);
      assertThat(single("MATCH (n) RETURN count(n) AS c")).as("the A and the B node stay, the relationship goes").isEqualTo(2L);
    }

    @Test
    void mergeThenDetachDeleteMergesEveryRowFirst() {
      final String statement = "UNWIND [1, 2, 3] AS i MERGE (n1)-[:R]-(n2:B) DETACH DELETE n1 RETURN count(*) AS c";

      assertThat(single(statement)).isEqualTo(3L);
      assertThat(single("MATCH (n) RETURN count(n) AS c")).as("only the B node is left").isEqualTo(1L);
    }

    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void twoRowsBindingTheSameNodeMergeBeforeTheNodeIsDeleted(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      drain("CREATE (:A {id: 1}), (:A {id: 2})");

      drain(clauseBefore + "UNWIND [2, 2] AS i MATCH (x {id: i}) MERGE (x)-[:S]->(c:C) DETACH DELETE x");

      assertThat(single("MATCH (n) RETURN count(n) AS c")).as("A {id: 1} and the one C").isEqualTo(2L);
      assertThat(single("MATCH ()-[r]->() RETURN count(r) AS c")).isZero();
      assertThat(single("MATCH (c:C) RETURN count(c) AS c")).as("both rows bound the same C").isEqualTo(1L);
    }

    @Test
    void twoRowsBindingTheSameNodeAfterASubqueryMergeBeforeTheNodeIsDeleted() {
      drain("CREATE (:A {id: 1}), (:A {id: 2})");

      assertThat(single("UNWIND [2, 2] AS i MATCH (x {id: i}) CALL (x) { CREATE (c:C) RETURN c } MERGE (x)-[:S]->(:C) DETACH DELETE x "
          + "RETURN count(*) AS c")).isEqualTo(2L);
      assertThat(single("MATCH (n) RETURN count(n) AS c")).as("A {id: 1}, the two C of the subquery and the one the MERGE created")
          .isEqualTo(4L);
    }

    @Test
    void twoRowsBindingTheSameNodeAfterASubqueryMergeBeforeTheNodeIsDeletedOnALargerGraph() {
      // the graph and the statement of the second report on #14502: the raw RecordNotFoundException of the MERGE of the second row
      drain("CREATE (n1:A {id: 1, v: 2}), (n2:A {id: 2, v: 3, w: 1}), (n3:A:B {id: 3, v: 3, w: 3}), (n4:B {id: 4, v: 3}), "
          + "(n2)-[:R {w: 1}]->(n2), (n4)-[:S {w: 2}]->(n3), (n3)-[:S {w: 1}]->(n2), (n2)-[:S {w: 1}]->(n3), (n2)-[:R {w: 2}]->(n4), "
          + "(n1)-[:R {w: 3}]->(n3)");

      assertThat(single("UNWIND [4, 2, 2] AS i MATCH (x {id: i}) CALL (x) { CREATE (c:C {v: x.v}) RETURN c } "
          + "MERGE (x)-[:S]->(:C {v: x.v}) DETACH DELETE x RETURN count(*) AS c")).isEqualTo(3L);
      // A {id: 1} and A:B {id: 3} stay; the three C of the subquery and the two C the MERGE created (the third row matched the
      // one the second row created) are left; x is deleted once for the two rows that bind it
      assertThat(single("MATCH (n) RETURN count(n) AS c")).isEqualTo(7L);
      assertThat(single("MATCH (n:A) WHERE n.id = 2 RETURN count(n) AS c")).isZero();
    }

    @Test
    void mergeAfterAMatchThenDeleteMergesEveryRowFirst() {
      drain("UNWIND range(1, 3) AS i CREATE (:Seed {i: i})");

      final String statement = "MATCH (s:Seed) MERGE (x:X {k: 1})-[r:R]->(y:Y {k: 2}) DELETE r RETURN count(*) AS c";

      assertThat(single(statement)).isEqualTo(3L);
      assertThat(single("MATCH (n) RETURN count(n) AS c")).as("3 seeds, the X and the Y").isEqualTo(5L);
    }

    @Test
    void theBarrierIsPlannedBetweenTheMergeAndTheDelete() {
      assertThat(explain("UNWIND [1, 2, 3] AS i MERGE (a:A {k: 1})-[r:R]->(b:B {k: 2}) DELETE r RETURN count(*) AS c")).contains(EAGER);
    }

    @Test
    void aDeleteWithNoMergeBeforeItKeepsStreaming() {
      assertThat(explain("MATCH (a:A) WHERE a.k = 1 DELETE a RETURN count(*) AS c")).doesNotContain(EAGER);
      assertThat(explain("UNWIND [1, 2, 3] AS i MATCH (a:A {k: i}) DETACH DELETE a RETURN count(*) AS c")).doesNotContain(EAGER);
    }

    @Test
    void aMergeThatEndsTheStatementKeepsStreaming() {
      assertThat(explain("UNWIND range(1, 300) AS i MERGE (a:A {k: i})")).doesNotContain(EAGER);
    }

    @Test
    void matchAfterADeleteOfMoreThanTwoPullBatchesReadsWhatIsLeft() {
      drain("UNWIND range(1, 250) AS i CREATE (:A {p: i})");

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a MATCH (b:A) RETURN count(*) AS c")).isZero();
      assertThat(single("MATCH (n) RETURN count(n) AS c")).isZero();
    }

    @Test
    void optionalMatchAfterADeleteReadsWhatIsLeft() {
      drain("UNWIND range(1, 250) AS i CREATE (:A {p: i})");

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a OPTIONAL MATCH (b:A) RETURN count(b) AS c")).isZero();
    }

    @Test
    void theBarrierIsPlannedBetweenTheDeleteAndTheMatch() {
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH a MATCH (b:A) RETURN count(*) AS c")).contains(EAGER);
    }

    @Test
    void anAggregatingWithAfterTheDeleteNeedsNoBarrierBeforeTheMatch() {
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH count(*) AS deleted MATCH (b:A) RETURN deleted, count(b) AS c")).doesNotContain(EAGER);
    }

    @Test
    void aMatchOfNothingButBoundNodesAfterADeleteNeedsNoBarrier() {
      assertThat(explain("MATCH (a:A) DELETE a WITH a MATCH (a) RETURN count(*) AS c")).doesNotContain(EAGER);
    }
  }

  /**
   * Issue #15226: a CALL subquery, a COUNT / EXISTS / COLLECT subquery expression, a pattern comprehension and a MERGE after a
   * DELETE read the graph once per row, so past 200 rows (two pull batches) they still saw the nodes the rows not pulled yet had
   * not deleted. Neo4j plans its Eager between the DELETE and them: every statement below answers 0 there.
   */
  @Nested
  class Issue15226ReadsAfterDelete extends StatementRunner {
    private void create250() {
      drain("UNWIND range(1, 250) AS i CREATE (:A {p: i})");
    }

    @Test
    void callSubqueryAfterADeleteReadsWhatIsLeft() {
      create250();

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a CALL (a) { MATCH (b:A) RETURN count(b) AS k } RETURN sum(k) AS c")).isZero();
      assertThat(single("MATCH (n) RETURN count(n) AS c")).isZero();
    }

    @Test
    void callSubqueryWithAnImportingWithAfterADeleteReadsWhatIsLeft() {
      create250();

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a CALL { WITH a MATCH (b:A) RETURN count(b) AS k } RETURN sum(k) AS c")).isZero();
    }

    @Test
    void countSubqueryAfterADeleteReadsWhatIsLeft() {
      create250();

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a RETURN sum(COUNT { MATCH (b:A) }) AS c")).isZero();
    }

    @Test
    void countSubqueryInTheReturnRightAfterTheDeleteReadsWhatIsLeft() {
      create250();

      assertThat(single("MATCH (a:A) DETACH DELETE a RETURN sum(COUNT { MATCH (b:A) }) AS c")).isZero();
    }

    @Test
    void collectSubqueryInAWithAfterADeleteReadsWhatIsLeft() {
      create250();

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a, COLLECT { MATCH (b:A) RETURN b.p } AS ps RETURN sum(size(ps)) AS c")).isZero();
    }

    @Test
    void existsSubqueryInTheWhereOfAWithAfterADeleteReadsWhatIsLeft() {
      create250();

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a WHERE EXISTS { MATCH (b:A) } RETURN count(*) AS c")).isZero();
    }

    @Test
    void existsSubqueryInTheWhereOfAMatchOfBoundNodesAfterADeleteReadsWhatIsLeft() {
      create250();
      drain("CREATE (:Z)");

      // the MATCH names only a bound node, so its pattern reads nothing: its WHERE does
      assertThat(single("MATCH (z:Z) MATCH (a:A) DETACH DELETE a WITH a, z MATCH (z) WHERE EXISTS { MATCH (b:A) } RETURN count(*) AS c"))
          .isZero();
    }

    @Test
    void patternComprehensionAfterADeleteReadsWhatIsLeft() {
      drain("UNWIND range(1, 250) AS i CREATE (:A {p: i})-[:R]->(:B {p: i})");

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a RETURN sum(size([(x:B)<-[:R]-() | x])) AS c")).isZero();
    }

    @Test
    void existsOfARelationshipPatternAfterADeleteReadsWhatIsLeft() {
      drain("UNWIND range(1, 250) AS i CREATE (:A {p: i})-[:R]->(:B {p: i})");

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a WHERE EXISTS { (:B)<-[:R]-() } RETURN count(*) AS c")).isZero();
    }

    @Test
    void countSubqueryInATopKOrderByAfterADeleteReadsWhatIsLeft() {
      create250();

      // every row counts 0 A nodes, so the tie is broken by p: the top-k sort evaluates its key as each row arrives
      assertThat(single("MATCH (a:A) WITH a, a.p AS p DETACH DELETE a RETURN p AS c ORDER BY COUNT { MATCH (b:A) } DESC, p DESC LIMIT 1"))
          .isEqualTo(250L);
    }

    @Test
    void mergeAfterADeleteLooksUpWhatIsLeft() {
      create250();

      // every A is deleted before the MERGE of the first row runs: that one creates the node and the other rows match it
      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a MERGE (b:A {p: 250}) RETURN count(DISTINCT b) AS c")).isEqualTo(1L);
      assertThat(single("MATCH (n) RETURN count(n) AS c")).isEqualTo(1L);
    }

    @Test
    void theBarrierIsPlannedBetweenTheDeleteAndTheReads() {
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH a CALL (a) { MATCH (b:A) RETURN count(b) AS k } RETURN sum(k) AS c"))
          .contains(EAGER);
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH a RETURN sum(COUNT { MATCH (b:A) }) AS c")).contains(EAGER);
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH a WHERE EXISTS { MATCH (b:A) } RETURN count(*) AS c")).contains(EAGER);
    }

    @Test
    void aDeleteFollowedByNoGraphReadKeepsStreaming() {
      assertThat(explain("MATCH (n) DETACH DELETE n RETURN count(*) AS c")).doesNotContain(EAGER);
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH a RETURN count(*) AS c")).doesNotContain(EAGER);
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH a CALL (a) { RETURN 1 AS one } RETURN sum(one) AS c")).doesNotContain(EAGER);
    }

    @Test
    void aSubqueryOfNothingButBoundNodesAfterADeleteNeedsNoBarrier() {
      assertThat(explain("MATCH (a:A) DELETE a WITH a RETURN count(*) + sum(COUNT { MATCH (a) }) AS c")).doesNotContain(EAGER);
    }

    @Test
    void aReadAfterAnAggregationNeedsNoBarrier() {
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH count(*) AS deleted RETURN deleted, COUNT { MATCH (b:A) } AS c")).doesNotContain(EAGER);
    }

    @Test
    void theFilterOfAnAggregatingWithReadsAfterTheAggregationAndNeedsNoBarrier() {
      create250();

      // the WHERE and the ORDER BY of an aggregating WITH run once the aggregation has read every row
      final String filter = "MATCH (a:A) DETACH DELETE a WITH count(a) AS deleted WHERE NOT EXISTS { MATCH (b:A) } RETURN deleted AS c";
      assertThat(explain(filter)).doesNotContain(EAGER);
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH count(a) AS deleted ORDER BY COUNT { MATCH (b:A) } RETURN deleted AS c"))
          .doesNotContain(EAGER);
      assertThat(explain("MATCH (a:A) DETACH DELETE a RETURN count(a) AS c ORDER BY COUNT { MATCH (b:A) }")).doesNotContain(EAGER);
      assertThat(single(filter)).isEqualTo(250L);
    }

    @Test
    void theItemsOfAnAggregatingWithReadPerRowAndGetTheBarrier() {
      create250();

      final String statement = "MATCH (a:A) DETACH DELETE a WITH sum(COUNT { MATCH (b:A) }) AS n RETURN n AS c";
      assertThat(explain(statement)).contains(EAGER);
      assertThat(single(statement)).isZero();
    }

    @Test
    void aCallBodyThatReadsOnlyTheNodeItsLeadingWithImportsNeedsNoBarrier() {
      assertThat(explain("MATCH (a:A) DELETE a WITH a CALL { WITH a MATCH (a) RETURN 1 AS k } RETURN count(*) AS c")).doesNotContain(EAGER);
      assertThat(explain("MATCH (a:A) DELETE a WITH a CALL { WITH * MATCH (a) RETURN 1 AS k } RETURN count(*) AS c")).doesNotContain(EAGER);
      // what the leading WITH does not import is not bound in the body
      assertThat(explain("MATCH (z) MATCH (a:A) DELETE a WITH a, z CALL { WITH a MATCH (z) RETURN 1 AS k } RETURN count(*) AS c"))
          .contains(EAGER);
    }

    @Test
    void aCallBodyThatReadsOnlyANodeItRebindsNeedsNoBarrier() {
      assertThat(explain("MATCH (a:A) DELETE a WITH a CALL (a) { WITH a AS b MATCH (b) RETURN 1 AS one } RETURN count(*) AS c"))
          .doesNotContain(EAGER);
      assertThat(explain("MATCH (a:A) DELETE a WITH a CALL (a) { UNWIND [a] AS b MATCH (b) RETURN 1 AS one } RETURN count(*) AS c"))
          .doesNotContain(EAGER);
    }

    @Test
    void aNodeAWithOfTheCallBodyDropsIsReadAgain() {
      create250();

      // past the WITH, a is not bound in the body any more: MATCH (a) scans the nodes that are left
      final String statement = "MATCH (a:A) DETACH DELETE a WITH a CALL (a) { WITH 1 AS x MATCH (a) RETURN count(a) AS k } RETURN sum(k) AS c";
      assertThat(explain(statement)).contains(EAGER);
      assertThat(single(statement)).isZero();
    }

    @Test
    void theSkipOfAWithIsEvaluatedWithNoNameBound() {
      create250();

      // WithStep evaluates SKIP against an empty row once it has pulled its input: a is a node of its own there, every A left
      final String statement = "MATCH (a:A) DETACH DELETE a WITH 1 AS x SKIP COUNT { MATCH (a:A) } RETURN count(*) AS c";
      assertThat(explain(statement)).contains(EAGER);
      assertThat(single(statement)).isEqualTo(250L);
    }

    @Test
    void theSkipOfAWithInACallBodyIsEvaluatedWithNoNameBound() {
      create250();

      // the body runs the same WithStep: a in its SKIP is a node of its own, so the COUNT reads every A left
      final String statement = "MATCH (a:A) DETACH DELETE a CALL (a) { WITH a SKIP COUNT { MATCH (a:A) } RETURN 1 AS k } RETURN count(*) AS c";
      assertThat(explain(statement)).contains(EAGER);
      assertThat(single(statement)).isEqualTo(250L);
    }

    @Test
    void theWhereOfAWithSeesTheNamesBoundBeforeIt() {
      // the WHERE of a WITH is evaluated against the incoming row as well as the projection, so a is still the bound node there
      assertThat(explain("MATCH (a:A) DELETE a WITH a AS x WHERE EXISTS { MATCH (a) } RETURN count(*) AS c")).doesNotContain(EAGER);
      assertThat(explain("MATCH (a:A) DELETE a WITH a AS x WHERE EXISTS { MATCH (b) } RETURN count(*) AS c")).contains(EAGER);
    }

    @Test
    void matchAfterADeleteInACallSubqueryReadsWhatIsLeft() {
      create250();

      assertThat(single("MATCH (a:A) CALL (a) { DETACH DELETE a } WITH a MATCH (b:A) RETURN count(*) AS c")).isZero();
    }

    @Test
    void countSubqueryAfterADeleteInACallSubqueryReadsWhatIsLeft() {
      create250();

      assertThat(single("MATCH (a:A) CALL (a) { DETACH DELETE a } WITH a RETURN sum(COUNT { MATCH (b:A) }) AS c")).isZero();
    }

    @Test
    void countSubqueryAfterADeleteInAForeachReadsWhatIsLeft() {
      create250();

      assertThat(single("MATCH (a:A) FOREACH (x IN [1] | DETACH DELETE a) WITH a RETURN sum(COUNT { MATCH (b:A) }) AS c")).isZero();
    }
  }

  /**
   * Issue #14569: a MERGE that looks up a label an earlier MERGE of the same statement creates matched only the nodes created so
   * far, so past 200 rows (two pull batches) the answer depended on how many rows the statement carried.
   */
  @Nested
  class Issue14569MergeReadsWhatAnEarlierMergeCreated extends StatementRunner {
    private static final String LOOKUP_OF_MERGED_LABEL =
        "UNWIND range(1, %d) AS i MERGE (:C {id: i, g: i %% 4}) WITH i MERGE (c:C {g: i %% 4}) RETURN count(*) AS c";

    @ParameterizedTest
    @ValueSource(ints = { 1, 12, 200, 201, 250, 1000 })
    void theSecondMergeMatchesEveryNodeTheFirstOneCreated(final int rows) {
      assertThat(single(String.format(LOOKUP_OF_MERGED_LABEL, rows))).isEqualTo(expectedRows(rows));
      assertThat(single("MATCH (c:C) RETURN count(c) AS c")).as("the second MERGE created nothing").isEqualTo(rows);
    }

    @Test
    void theLookupThroughADistinctWithMatchesEveryNodeTheFirstOneCreated() {
      assertThat(single("UNWIND range(1, 250) AS i MERGE (:C {id: i, g: i % 4}) WITH DISTINCT i MERGE (c:C {g: i % 4}) RETURN count(*) AS c"))
          .isEqualTo(expectedRows(250));
    }

    @Test
    void theLookupWithAnOnMatchSetMatchesAndWritesEveryNodeTheFirstOneCreated() {
      assertThat(single("UNWIND range(1, 250) AS i MERGE (:C {id: i, g: i % 4}) WITH i "
          + "MERGE (c:C {g: i % 4}) ON MATCH SET c.seen = true RETURN count(*) AS c")).isEqualTo(expectedRows(250));
      assertThat(single("MATCH (c:C) WHERE c.seen = true RETURN count(c) AS c")).isEqualTo(250L);
    }

    @Test
    void aLookupOfTheRelationshipsTheFirstMergeCreatesMatchesAllOfThem() {
      // every row merges its own X-R->Y pair; the second MERGE then looks up the pairs of its group: 250 rows, 4 groups of 62 or 63
      assertThat(single("UNWIND range(1, 250) AS i MERGE (:X {id: i, g: i % 4})-[:R]->(:Y {id: i}) WITH i "
          + "MERGE (x:X {g: i % 4})-[r:R]->(y:Y) RETURN count(*) AS c")).isEqualTo(expectedRows(250));
    }

    @Test
    void theLookupAfterAMatchMatchesEveryNodeTheFirstMergeCreated() {
      drain("UNWIND range(1, 250) AS i CREATE (:Seed {i: i})");

      assertThat(single("MATCH (s:Seed) MERGE (:C {id: s.i, g: s.i % 4}) WITH s MERGE (c:C {g: s.i % 4}) RETURN count(*) AS c"))
          .isEqualTo(expectedRows(250));
    }

    @Test
    void theBarrierIsPlannedBetweenTheTwoMerges() {
      assertThat(explain(String.format(LOOKUP_OF_MERGED_LABEL, 250))).contains(EAGER);
    }

    @Test
    void aMergeOfAnotherLabelKeepsStreaming() {
      final String statement = "UNWIND range(1, 250) AS i MERGE (:C {id: i, g: i % 4}) WITH i MERGE (d:D {g: i % 4}) RETURN count(*) AS c";

      assertThat(explain(statement)).doesNotContain(EAGER);
      assertThat(single(statement)).isEqualTo(250L);
      assertThat(single("MATCH (d:D) RETURN count(d) AS c")).isEqualTo(4L);
    }

    @Test
    void aMergeOfTheSameLabelByTheSameKeysKeepsStreaming() {
      // a unique key finds the one node whichever MERGE created it: the bulk load that upserts both ends of an edge
      final String statement = "UNWIND range(1, 250) AS i MERGE (a:P {id: i}) MERGE (b:P {id: i + 1}) RETURN count(*) AS c";

      assertThat(explain(statement)).doesNotContain(EAGER);
      assertThat(single(statement)).isEqualTo(250L);
      assertThat(single("MATCH (p:P) RETURN count(p) AS c")).isEqualTo(251L);
    }

    @Test
    void anUpsertOfBothEndsOfARelationshipKeepsStreaming() {
      assertThat(explain("UNWIND $rows AS row MERGE (a:P {id: row.src}) MERGE (b:P {id: row.dst}) MERGE (a)-[:R]->(b)"))
          .doesNotContain(EAGER);
    }

    @Test
    void aMergeOfTheSameLabelByTheSameKeysWithAnActionPlansTheBarrier() {
      // the node a row creates is the one a later row matches, and the ON CREATE SET of the MERGE that created it is the one that
      // ran: only one node of the 251 is created by the second MERGE when the first one has run for every row
      final String statement = "UNWIND range(1, 250) AS i MERGE (a:P {id: i}) MERGE (b:P {id: i + 1}) ON CREATE SET b.x = 1 RETURN count(*) AS c";

      assertThat(explain(statement)).contains(EAGER);
      assertThat(single(statement)).isEqualTo(250L);
      assertThat(single("MATCH (p:P) WHERE p.x = 1 RETURN count(p) AS c")).isEqualTo(1L);
    }

    @Test
    void aMergeAfterAnAggregationNeedsNoBarrier() {
      assertThat(explain("UNWIND range(1, 250) AS i MERGE (:C {id: i, g: i % 4}) WITH count(*) AS n MERGE (c:C {g: n % 4}) RETURN count(*) AS c"))
          .doesNotContain(EAGER);
    }
  }

  /**
   * Issue #15227: a MERGE that looks up a label a {@code CALL { CREATE }} (or {@code CALL { MERGE }}) before it creates matched only
   * the nodes the subquery had created so far, so past 200 rows the answer depended on how many rows the statement carried. A
   * subquery body always creates when it holds a CREATE, so the upsert exemption of two MERGE clauses never applies to it.
   */
  @Nested
  class Issue15227MergeReadsWhatAnEarlierSubqueryCreated extends StatementRunner {
    private static final String LOOKUP_OF_CREATED_LABEL =
        "UNWIND range(1, %d) AS i CALL (i) { CREATE (:C {id: i, g: i %% 4}) } MERGE (c:C {g: i %% 4}) RETURN count(*) AS c";

    @ParameterizedTest
    @ValueSource(ints = { 1, 12, 200, 201, 250, 1000 })
    void theMergeMatchesEveryNodeTheSubqueryCreated(final int rows) {
      assertThat(single(String.format(LOOKUP_OF_CREATED_LABEL, rows))).isEqualTo(expectedRows(rows));
      assertThat(single("MATCH (c:C) RETURN count(c) AS c")).as("the MERGE created nothing").isEqualTo(rows);
    }

    @Test
    void theBarrierIsPlannedBetweenTheSubqueryAndTheMerge() {
      assertThat(explain(String.format(LOOKUP_OF_CREATED_LABEL, 250))).contains(EAGER);
    }

    @Test
    void aMergeByTheKeyTheSubqueryCreatedPlansTheBarrier() {
      // a CREATE always creates: the MERGE of every row finds the node of every row with its key, 2 per key by the clause order
      final String statement = "UNWIND range(1, 250) AS i CALL (i) { CREATE (:A {id: i % 125}) } MERGE (a:A {id: i % 125}) RETURN count(*) AS c";

      assertThat(explain(statement)).contains(EAGER);
      assertThat(single(statement)).isEqualTo(500L);
      assertThat(single("MATCH (a:A) RETURN count(a) AS c")).isEqualTo(250L);
    }

    @Test
    void theMergeMatchesEveryNodeASubqueryMergeCreated() {
      assertThat(single("UNWIND range(1, 250) AS i CALL (i) { MERGE (:C {id: i, g: i % 4}) } MERGE (c:C {g: i % 4}) RETURN count(*) AS c"))
          .isEqualTo(expectedRows(250));
    }

    @Test
    void theMergeMatchesEveryNodeANestedSubqueryCreated() {
      assertThat(single("UNWIND range(1, 250) AS i CALL (i) { CALL (i) { CREATE (:C {id: i, g: i % 4}) } } "
          + "MERGE (c:C {g: i % 4}) RETURN count(*) AS c")).isEqualTo(expectedRows(250));
    }

    @Test
    void theMergeMatchesEveryNodeAUnionBranchCreated() {
      assertThat(single("UNWIND range(1, 250) AS i CALL (i) { MATCH (z:Missing) RETURN z UNION CREATE (z:C {id: i, g: i % 4}) RETURN z } "
          + "MERGE (c:C {g: i % 4}) RETURN count(*) AS c")).isEqualTo(expectedRows(250));
    }

    @Test
    void theMergeMatchesEveryNodeAForeachOfTheSubqueryCreated() {
      assertThat(single("UNWIND range(1, 250) AS i CALL (i) { FOREACH (x IN [1] | CREATE (:C {id: i, g: i % 4})) } "
          + "MERGE (c:C {g: i % 4}) RETURN count(*) AS c")).isEqualTo(expectedRows(250));
    }

    @Test
    void aLookupOfTheRelationshipsTheSubqueryCreatesMatchesAllOfThem() {
      assertThat(single("UNWIND range(1, 250) AS i CALL (i) { CREATE (:X {id: i, g: i % 4})-[:R]->(:Y {id: i}) } "
          + "MERGE (x:X {g: i % 4})-[r:R]->(y:Y) RETURN count(*) AS c")).isEqualTo(expectedRows(250));
    }

    @Test
    void aLookupOfARelationshipTypeTheSubqueryCreatesPlansTheBarrier() {
      // the relationship of the subquery joins nodes bound outside it, so only its type is created
      drain("UNWIND range(1, 250) AS i CREATE (:X {id: i}), (:Y {id: i})");

      assertThat(explain("MATCH (x:X) WITH x CALL (x) { MATCH (y:Y {id: x.id}) CREATE (x)-[:R]->(y) } "
          + "MERGE (:Q {g: x.id % 4})-[:R]->(:W) RETURN count(*) AS c")).contains(EAGER);
    }

    @Test
    void theMergeMatchesEveryNodeAWriteProcedureOfTheSubqueryCreated() {
      assertThat(single("UNWIND range(1, 250) AS i CALL (i) { CALL merge.node(['C'], {id: i, g: i % 4}) YIELD node RETURN node } "
          + "MERGE (c:C {g: i % 4}) RETURN count(*) AS c")).isEqualTo(expectedRows(250));
    }

    @Test
    void anUpsertByTheKeysOfASubqueryMergeKeepsStreaming() {
      // a unique key finds the one node whichever MERGE created it, as for two MERGE clauses of the outer statement
      final String statement = "UNWIND range(1, 250) AS i CALL (i) { MERGE (a:P {id: i}) } MERGE (b:P {id: i + 1}) RETURN count(*) AS c";

      assertThat(explain(statement)).doesNotContain(EAGER);
      assertThat(single(statement)).isEqualTo(250L);
      assertThat(single("MATCH (p:P) RETURN count(p) AS c")).isEqualTo(251L);
    }

    @Test
    void aMergeOfAnotherLabelKeepsStreaming() {
      final String statement = "UNWIND range(1, 250) AS i CALL (i) { CREATE (:C {id: i, g: i % 4}) } MERGE (d:D {g: i % 4}) RETURN count(*) AS c";

      assertThat(explain(statement)).doesNotContain(EAGER);
      assertThat(single(statement)).isEqualTo(250L);
      assertThat(single("MATCH (d:D) RETURN count(d) AS c")).isEqualTo(4L);
    }

    @Test
    void aNodeTheSubqueryOnlyReferencesIsNotCreated() {
      // (s) is the node the body matched: the body creates a B and an R, neither of which the MERGE of D looks up
      drain("UNWIND range(1, 250) AS i CREATE (:Seed {i: i})");
      final String statement = "UNWIND range(1, 250) AS i CALL (i) { MATCH (s:Seed {i: i}) CREATE (s)-[:R]->(:B) } "
          + "MERGE (d:D {g: i % 4}) RETURN count(*) AS c";

      assertThat(explain(statement)).doesNotContain(EAGER);
      assertThat(single(statement)).isEqualTo(250L);
    }

    @Test
    void anImportedNodeIsNotCreated() {
      drain("UNWIND range(1, 250) AS i CREATE (:Seed {i: i})");
      final String statement = "MATCH (s:Seed) CALL (s) { CREATE (s)-[:R]->(:B) } MERGE (d:D {g: s.i % 4}) RETURN count(*) AS c";

      assertThat(explain(statement)).doesNotContain(EAGER);
      assertThat(single(statement)).isEqualTo(250L);
    }
  }

  private static long expectedRows(final int rows) {
    final long[] perGroup = new long[4];
    for (int i = 1; i <= rows; i++)
      perGroup[i % 4]++;
    long expected = 0;
    for (int i = 1; i <= rows; i++)
      expected += perGroup[i % 4];
    return expected;
  }
}
