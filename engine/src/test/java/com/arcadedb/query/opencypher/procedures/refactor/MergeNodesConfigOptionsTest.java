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
package com.arcadedb.query.opencypher.procedures.refactor;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The config of {@code apoc.refactor.mergeNodes} that APOC documents and this procedure ignored or refused: {@code properties: 'override'},
 * {@code properties} as a map of property name patterns to policies, {@code singleElementAsArray}, {@code produceSelfRel},
 * {@code preserveExistingSelfRels}, and the {@code combine} policy that APOC applies to the properties of collapsed relationships when
 * {@code properties} names none. Every expectation was read from Neo4j 5.26 with APOC 5.26.34 on the same graph.
 */
class MergeNodesConfigOptionsTest extends TestHelper {

  private void run(final String cypher) {
    database.transaction(() -> database.command("opencypher", cypher).close());
  }

  private void merge(final String config) {
    run("MATCH (n:X) WITH n ORDER BY n.k WITH collect(n) AS ns CALL apoc.refactor.mergeNodes(ns, " + config + ") YIELD node RETURN node");
  }

  private List<Result> rows(final String cypher) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  private Object value(final String cypher, final String column) {
    final List<Result> rows = rows(cypher);
    assertThat(rows).hasSize(1);
    return rows.getFirst().getProperty(column);
  }

  /** The stored integers come back as Integer or Long depending on the path that wrote them: compared as numbers. */
  private Object number(final String cypher) {
    final Object v = value(cypher, "v");
    if (v instanceof List<?> list)
      return list.stream().map(e -> ((Number) e).longValue()).toList();
    return v instanceof Number n ? (Object) n.longValue() : v;
  }

  private List<Long> numbers(final String cypher) {
    return ((List<?>) value(cypher, "v")).stream().map(e -> ((Number) e).longValue()).toList();
  }

  private void twoNodes() {
    run("CREATE (:X {k: 1, name: 'x', a: 1, ab: 1}), (:X {k: 2, name: 'x2', a: 2, ab: 2})");
  }

  @Test
  void overrideIsTheOtherSpellingOfOverwrite() {
    twoNodes();
    merge("{properties: 'override'}");

    assertThat(number("MATCH (n:X) RETURN n.name AS v")).isEqualTo("x2");
    assertThat(number("MATCH (n:X) RETURN n.a AS v")).isEqualTo(2L);
  }

  @Test
  void propertiesMapNamesAPolicyPerPropertyPattern() {
    twoNodes();
    merge("{properties: {name: 'discard', a: 'combine', `.*`: 'overwrite'}}");

    assertThat(number("MATCH (n:X) RETURN n.name AS v")).isEqualTo("x");
    assertThat(number("MATCH (n:X) RETURN n.a AS v")).isEqualTo(List.of(1L, 2L));
    assertThat(number("MATCH (n:X) RETURN n.ab AS v")).isEqualTo(2L);
  }

  @Test
  void aPropertyNoPatternMatchesIsOverwritten() {
    twoNodes();
    merge("{properties: {ab: 'combine'}}");

    assertThat(number("MATCH (n:X) RETURN n.ab AS v")).isEqualTo(List.of(1L, 2L));
    assertThat(number("MATCH (n:X) RETURN n.a AS v")).isEqualTo(2L);
    assertThat(number("MATCH (n:X) RETURN n.name AS v")).isEqualTo("x2");
  }

  @Test
  void aPatternMatchesTheWholePropertyName() {
    twoNodes();
    merge("{properties: {`a.*`: 'combine', `.*`: 'discard'}}");

    assertThat(number("MATCH (n:X) RETURN n.a AS v")).isEqualTo(List.of(1L, 2L));
    assertThat(number("MATCH (n:X) RETURN n.ab AS v")).isEqualTo(List.of(1L, 2L));
    assertThat(number("MATCH (n:X) RETURN n.name AS v")).isEqualTo("x");
  }

  @Test
  void singleElementAsArrayKeepsAOneValueCombineInAList() {
    run("CREATE (:X {k: 1, v: 1}), (:X {k: 2, v: 1, only: 2})");
    merge("{properties: 'combine', singleElementAsArray: true}");

    assertThat(number("MATCH (n:X) RETURN n.v AS v")).isEqualTo(List.of(1L));
    assertThat(number("MATCH (n:X) RETURN n.only AS v")).isEqualTo(2L);
  }

  @Test
  void aOneValueCombineIsTheValueWithoutSingleElementAsArray() {
    run("CREATE (:X {k: 1, v: 1}), (:X {k: 2, v: 1})");
    merge("{properties: 'combine'}");

    assertThat(number("MATCH (n:X) RETURN n.v AS v")).isEqualTo(1L);
  }

  @Test
  void collapsedRelationshipsCombineTheirPropertiesWhenTheConfigNamesNoPolicy() {
    run("CREATE (:X {k: 1, v: 1})-[:T {w: 1}]->(y:Y), (:X {k: 2, v: 2})-[:T {w: 2}]->(y)");
    merge("{mergeRels: true}");

    assertThat(number("MATCH (n:X) RETURN n.v AS v")).isEqualTo(2L);
    assertThat(number("MATCH (:X)-[r:T]->(:Y) RETURN count(r) AS v")).isEqualTo(1L);
    assertThat(numbers("MATCH (:X)-[r:T]->(:Y) RETURN r.w AS v")).containsExactlyInAnyOrder(1L, 2L);
  }

  @Test
  void collapsedRelationshipsFollowThePolicyTheConfigNames() {
    run("CREATE (:X {k: 1})-[:T {w: 1}]->(y:Y), (:X {k: 2})-[:T {w: 1, z: 5}]->(y)");
    merge("{mergeRels: true, properties: {w: 'combine', `.*`: 'discard'}}");

    assertThat(number("MATCH (:X)-[r:T]->(:Y) RETURN r.w AS v")).isEqualTo(1L);
    assertThat(number("MATCH (:X)-[r:T]->(:Y) RETURN r.z AS v")).isEqualTo(5L);
  }

  @Test
  void produceSelfRelFalseDropsTheLoopsTheMergeCreated() {
    run("CREATE (x:X {k: 1})-[:T {w: 1}]->(:X {k: 2}), (x)-[:T {w: 2}]->(x)");
    merge("{mergeRels: true, produceSelfRel: false}");

    // the loop the survivor already had stays, the relationship between the two merged nodes is gone
    assertThat(number("MATCH (:X)-[r:T]->(:X) RETURN count(r) AS v")).isEqualTo(1L);
    assertThat(number("MATCH (:X)-[r:T]->(:X) RETURN r.w AS v")).isEqualTo(2L);
  }

  @Test
  void produceSelfRelIsOnByDefault() {
    run("CREATE (:X {k: 1})-[:T {w: 1}]->(:X {k: 2})");
    merge("{mergeRels: true}");

    assertThat(number("MATCH (:X)-[r:T]->(:X) RETURN count(r) AS v")).isEqualTo(1L);
  }

  @Test
  void preserveExistingSelfRelsFalseMergesTheLoopsOfTheSurvivorToo() {
    run("CREATE (a:X {k: 1})-[:T {w: 1}]->(a), (b:X {k: 2})-[:T {w: 2}]->(b)");
    merge("{mergeRels: true, preserveExistingSelfRels: false}");

    assertThat(number("MATCH (:X)-[r:T]->(:X) RETURN count(r) AS v")).isEqualTo(1L);
    assertThat(numbers("MATCH (:X)-[r:T]->(:X) RETURN r.w AS v")).containsExactlyInAnyOrder(1L, 2L);
  }

  @Test
  void preserveExistingSelfRelsIsOnByDefault() {
    run("CREATE (a:X {k: 1})-[:T {w: 1}]->(a), (b:X {k: 2})-[:T {w: 2}]->(b)");
    merge("{mergeRels: true}");

    assertThat(number("MATCH (:X)-[r:T]->(:X) RETURN count(r) AS v")).isEqualTo(2L);
  }
}
