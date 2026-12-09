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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for #14047: a count over a pattern whose node is compared with the literal {@code null} on an indexed property
 * threw a NullPointerException. The count push-down asks the anchor selector whether the ordinary plan would seek the node, and the
 * equality with null was kept as the value of that seek, which the anchor selection cannot hold. An equality with null is never
 * true, so every one of these counts is 0, as in Neo4j, with or without the index.
 */
class CypherCountNullEqualityAnchorIssue14047Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("opencypher", "CREATE INDEX FOR (n:Indexed) ON (n.s)");
    database.command("opencypher", "CREATE INDEX FOR (n:Indexed) ON (n.s, n.t)");
    database.command("opencypher", "CREATE (:Indexed {s: 'x', t: 1})-[:R]->(:Indexed {s: 'y', t: 2}), (:Indexed {t: 3})-[:R]->(:Indexed {s: 'z'})");
    database.command("opencypher", "CREATE (:Plain {s: 'x', t: 1})-[:R]->(:Plain {s: 'y', t: 2}), (:Plain {t: 3})-[:R]->(:Plain {s: 'z'})");
  }

  @Test
  void aWhereEqualityWithNullBeforeAnOptionalMatch() {
    for (final String label : new String[] { "Indexed", "Plain" })
      assertThat(count("MATCH (a:" + label + ") WHERE a.s = null OPTIONAL MATCH (a)-[:R]->(z) RETURN count(*) AS c")).as(label).isZero();
  }

  @Test
  void anInlineNullBeforeAHop() {
    for (final String label : new String[] { "Indexed", "Plain" })
      assertThat(count("MATCH (a:" + label + " {s: null})-[:R]->(c) RETURN count(*) AS c")).as(label).isZero();
  }

  @Test
  void theNullOnEitherSideOfTheEquality() {
    for (final String label : new String[] { "Indexed", "Plain" }) {
      assertThat(count("MATCH (a:" + label + ")-[:R]->(c) WHERE a.s = null RETURN count(*) AS c")).as(label).isZero();
      assertThat(count("MATCH (a:" + label + ")-[:R]->(c) WHERE null = a.s RETURN count(*) AS c")).as(label).isZero();
    }
  }

  @Test
  void aNullNextToAnEqualityOnAnotherColumn() {
    for (final String label : new String[] { "Indexed", "Plain" }) {
      assertThat(count("MATCH (a:" + label + ") WHERE a.s = null AND a.t = 1 OPTIONAL MATCH (a)-[:R]->(z) RETURN count(*) AS c")).as(label).isZero();
      assertThat(count("MATCH (a:" + label + ") WHERE a.s = 'x' AND a.t = null OPTIONAL MATCH (a)-[:R]->(z) RETURN count(*) AS c")).as(label).isZero();
    }
  }

  @Test
  void anEqualityNextToAMatchingValueStillCounts() {
    for (final String label : new String[] { "Indexed", "Plain" }) {
      assertThat(count("MATCH (a:" + label + ") WHERE a.s = 'x' OPTIONAL MATCH (a)-[:R]->(z) RETURN count(*) AS c")).as(label).isEqualTo(1L);
      assertThat(count("MATCH (a:" + label + " {s: 'x'})-[:R]->(c) RETURN count(*) AS c")).as(label).isEqualTo(1L);
    }
  }

  @Test
  void aParameterStillSeeksTheIndex() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:Indexed) WHERE a.s = $p OPTIONAL MATCH (a)-[:R]->(z) RETURN count(*) AS c",
        Map.of("p", "x"))) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(1L);
    }
  }

  @Test
  void aParameterBoundToNullCountsNothing() {
    final Map<String, Object> params = new HashMap<>();
    params.put("p", null);
    for (final String label : new String[] { "Indexed", "Plain" }) {
      assertThat(count("MATCH (a:" + label + ") WHERE a.s = $p OPTIONAL MATCH (a)-[:R]->(z) RETURN count(*) AS c", params)).as(label).isZero();
      assertThat(count("MATCH (a:" + label + ")-[:R]->(c) WHERE $p = a.s RETURN count(*) AS c", params)).as(label).isZero();
      assertThat(count("MATCH (a:" + label + " {s: $p})-[:R]->(c) RETURN count(*) AS c", params)).as(label).isZero();
      assertThat(count("MATCH (a:" + label + " {s: $p}) RETURN count(*) AS c", params)).as(label).isZero();
    }
  }

  @Test
  void anInlineNullWithoutAHop() {
    for (final String label : new String[] { "Indexed", "Plain" }) {
      assertThat(count("MATCH (a:" + label + " {s: null}) RETURN count(*) AS c")).as(label).isZero();
      assertThat(count("MATCH (a:" + label + " {s: null, t: 3}) OPTIONAL MATCH (a)-[:R]->(z) RETURN count(*) AS c")).as(label).isZero();
      assertThat(count("MATCH (a:" + label + " {s: 'x', t: null})-[:R]->(c) RETURN count(*) AS c")).as(label).isZero();
    }
  }

  @Test
  void aNullMembershipCountsNothing() {
    for (final String label : new String[] { "Indexed", "Plain" })
      assertThat(count("MATCH (a:" + label + ") WHERE a.s IN [null] OPTIONAL MATCH (a)-[:R]->(z) RETURN count(*) AS c")).as(label).isZero();
  }

  private long count(final String query) {
    return count(query, Map.of());
  }

  private long count(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
