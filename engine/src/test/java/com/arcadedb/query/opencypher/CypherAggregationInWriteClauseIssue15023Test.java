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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for #15023: an aggregate in a CREATE, MERGE, SET or FOREACH expression was accepted and wrote its per-row
 * value ({@code collect(1)} stored null, {@code count(*)} stored 1). openCypher has no aggregation there, so it is refused
 * before anything runs, while an aggregate inside a subquery body, or one projected by an earlier WITH, stays legal.
 */
class CypherAggregationInWriteClauseIssue15023Test extends TestHelper {

  @Test
  void anAggregateInAWriteClauseIsRefused() {
    final String[] queries = {
        "CREATE (n:N {v: collect(1)}) RETURN n.v",
        "CREATE (n:N {v: count(*)}) RETURN n.v",
        "CREATE (a:N)-[r:R {w: max(1)}]->(b:N) RETURN r.w",
        "CREATE (n:N) SET n.v = collect(1) RETURN n.v",
        "CREATE (n:N) SET n += {v: sum(1)} RETURN n.v",
        "MATCH (n:N) SET n.v = 1 + sum(1) RETURN n.v",
        "MERGE (n:N {v: count(*)}) RETURN n.v",
        "MERGE (n:N {k: 1}) ON CREATE SET n.v = count(*) RETURN n.v",
        "MERGE (n:N {k: 1}) ON MATCH SET n.v = max(1) RETURN n.v",
        "MATCH (n:N) FOREACH (x IN [1] | SET n.v = sum(1))",
        "FOREACH (x IN [1] | CREATE (:N {v: collect(x)}))",
        "CALL { CREATE (n:N {v: collect(1)}) } RETURN 1",
        // DELETE and LOAD CSV evaluate their expressions per row too
        "MATCH (n:N) DELETE collect(n)[0]",
        "MATCH (n:N) DETACH DELETE head(collect(n))",
        "LOAD CSV FROM 'file:///x' + count(*) AS row RETURN row",
        // a UNION branch without RETURN is validated too
        "CREATE (:N {v: count(*)}) UNION CREATE (:N {v: count(*)})",
        "CALL { CREATE (:N {v: count(*)}) } UNION CREATE (:N {v: 1})" };
    for (final String query : queries)
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", query).close()))//
          .as(query)//
          .isInstanceOf(CommandParsingException.class)//
          .hasMessageContaining("InvalidAggregation");

    assertThat(count("MATCH (n:N) RETURN count(n) AS c")).isEqualTo(0L);
  }

  @Test
  void anAggregateOutsideTheWriteExpressionIsStillAccepted() {
    database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 1}), (:K {id: 2})").close());

    assertThat(count("MATCH (n:K) WITH n, count(*) AS c SET n.c = c RETURN sum(n.c) AS c")).isEqualTo(2L);
    assertThat(count("MATCH (n:K) SET n.k = COUNT { MATCH (m:K) } RETURN sum(n.k) AS c")).isEqualTo(4L);
    assertThat(count("MATCH (n:K) SET n.l = COLLECT { MATCH (m:K) RETURN count(m) AS c } RETURN count(*) AS c")).isEqualTo(2L);
    assertThat(count("UNWIND [1, 2] AS x WITH collect(x) AS l CREATE (n:K {l: l}) RETURN size(n.l) AS c")).isEqualTo(2L);
    assertThat(count("MATCH (n:K) SET n.v = 5 RETURN count(*) AS c")).isEqualTo(3L);
    // a write-only UNION branch without an aggregate is still a query
    database.transaction(() -> database.command("opencypher", "CREATE (:W {v: 1}) UNION CREATE (:W {v: 2})").close());
    assertThat(count("MATCH (n:W) RETURN count(n) AS c")).isEqualTo(2L);
  }

  private long count(final String query) {
    final long[] result = new long[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        result[0] = ((Number) rs.next().getProperty("c")).longValue();
      }
    });
    return result[0];
  }
}
