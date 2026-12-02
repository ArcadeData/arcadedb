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
package com.arcadedb.query.opencypher.procedures.merge;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Collection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The property maps of {@code apoc.merge.node} and {@code apoc.merge.relationship} hold the values a Cypher {@code MERGE} would store for
 * them. Neo4j 5.26 with APOC 5.26.34 stores a date as a date and refuses a null identifying value and a map value; the procedures used to
 * hand the values to the storage as they came, which dropped a Cypher temporal with a warning (the node or relationship never carried it, so
 * the next merge on it created another one) and stored a null as an explicit null.
 */
class MergeProcedurePropertyValuesTest extends TestHelper {

  private void run(final String cypher) {
    database.transaction(() -> database.command("opencypher", cypher).close());
  }

  private long count(final String cypher) {
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private Object value(final String cypher) {
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      return rs.next().getProperty("v");
    }
  }

  @Test
  void nodeMergedOnADateIsFoundByTheNextCall() {
    run("CALL apoc.merge.node(['R'], {d: date('2020-01-02')}) YIELD node RETURN node");
    run("CALL apoc.merge.node(['R'], {d: date('2020-01-02')}) YIELD node RETURN node");

    assertThat(count("MATCH (n:R) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:R) WHERE n.d = date('2020-01-02') RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void nodeStoresTheTemporalsOfItsCreateAndMatchProperties() {
    run("""
        CALL apoc.merge.node(['P'], {name: 'N'},
          {d: date('2020-01-02'), dt: datetime('2020-01-02T03:04:05Z'), ldt: localdatetime('2020-01-02T03:04:05'), t: time('03:04:05Z'), lt: localtime('03:04:05')},
          {}) YIELD node RETURN node""");
    run("CALL apoc.merge.node(['P'], {name: 'N'}, {}, {seen: date('2021-01-01')}) YIELD node RETURN node");

    assertThat(count("MATCH (n:P) WHERE n.d = date('2020-01-02') AND n.dt = datetime('2020-01-02T03:04:05Z') "
        + "AND n.ldt = localdatetime('2020-01-02T03:04:05') AND n.t = time('03:04:05Z') AND n.lt = localtime('03:04:05') "
        + "AND n.seen = date('2021-01-01') RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void nodeRefusesANullIdentifyingValueAndCreatesNothing() {
    assertThatThrownBy(() -> run("CALL apoc.merge.node(['S'], {name: null}) YIELD node RETURN node")).hasMessageContaining("null value for the identifying property 'name'");

    assertThat(count("MATCH (n:S) RETURN count(*) AS c")).isZero();
  }

  @Test
  void nodeDoesNotStoreANullCreatePropertyAndRemovesAMatchOne() {
    run("CALL apoc.merge.node(['P'], {name: 'N'}, {a: 1, b: null}) YIELD node RETURN node");

    @SuppressWarnings("unchecked")
    final Collection<String> keys = (Collection<String>) value("MATCH (n:P) RETURN keys(n) AS v");
    assertThat(keys).containsExactlyInAnyOrder("name", "a");

    run("CALL apoc.merge.node(['P'], {name: 'N'}, {}, {a: null}) YIELD node RETURN node");
    assertThat(value("MATCH (n:P) RETURN n.a AS v")).isNull();
    @SuppressWarnings("unchecked")
    final Collection<String> after = (Collection<String>) value("MATCH (n:P) RETURN keys(n) AS v");
    assertThat(after).containsExactly("name");
  }

  @Test
  void nodeRefusesAMapValue() {
    assertThatThrownBy(() -> run("CALL apoc.merge.node(['P'], {name: 'N'}, {m: {a: 1}}) YIELD node RETURN node")).hasMessageContaining("Property values can only be of primitive types");

    assertThat(count("MATCH (n:P) RETURN count(*) AS c")).isZero();
  }

  @Test
  void relationshipMergedOnADateIsFoundByTheNextCall() {
    run("CREATE (:A {id: 1}), (:B {id: 2})");
    final String call = "MATCH (a:A), (b:B) CALL apoc.merge.relationship(a, 'R', {since: date('2020-01-02')}, {}, b) YIELD rel RETURN rel";
    run(call);
    run(call);

    assertThat(count("MATCH (:A)-[r:R]->(:B) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(count("MATCH (:A)-[r:R]->(:B) WHERE r.since = date('2020-01-02') RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void relationshipStoresTheTemporalsOfItsCreateAndMatchProperties() {
    run("CREATE (:A {id: 1}), (:B {id: 2})");
    run("MATCH (a:A), (b:B) CALL apoc.merge.relationship(a, 'R', {}, {at: datetime('2020-01-02T03:04:05Z')}, b) YIELD rel RETURN rel");
    run("MATCH (a:A), (b:B) CALL apoc.merge.relationship(a, 'R', {}, {}, b, {seen: date('2021-01-01')}) YIELD rel RETURN rel");

    assertThat(count("MATCH (:A)-[r:R]->(:B) WHERE r.at = datetime('2020-01-02T03:04:05Z') AND r.seen = date('2021-01-01') RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void relationshipRefusesANullIdentifyingValueAndCreatesNothing() {
    run("CREATE (:A {id: 1}), (:B {id: 2})");

    assertThatThrownBy(() -> run("MATCH (a:A), (b:B) CALL apoc.merge.relationship(a, 'R', {since: null}, {}, b) YIELD rel RETURN rel"))
        .hasMessageContaining("null value for the identifying property 'since'");

    assertThat(count("MATCH (:A)-[r:R]->(:B) RETURN count(*) AS c")).isZero();
  }

  @Test
  void relationshipDoesNotStoreANullCreatePropertyAndRemovesAMatchOne() {
    run("CREATE (:A {id: 1}), (:B {id: 2})");
    run("MATCH (a:A), (b:B) CALL apoc.merge.relationship(a, 'R', {}, {a: 1, b: null}, b) YIELD rel RETURN rel");

    @SuppressWarnings("unchecked")
    final Collection<String> keys = (Collection<String>) value("MATCH (:A)-[r:R]->(:B) RETURN keys(r) AS v");
    assertThat(keys).containsExactly("a");

    run("MATCH (a:A), (b:B) CALL apoc.merge.relationship(a, 'R', {}, {}, b, {a: null}) YIELD rel RETURN rel");
    assertThat(value("MATCH (:A)-[r:R]->(:B) RETURN r.a AS v")).isNull();
  }

  @Test
  void aNumberIsNotMatchedByATemporalIdentifyingValue() {
    run("CREATE (:Tn {k: 0})");

    run("CALL apoc.merge.node(['Tn'], {k: datetime('1970-01-01T00:00:00Z')}, {}, {seen: true}) YIELD node RETURN node");
    run("CALL apoc.merge.node(['Tn'], {k: datetime('1970-01-01T00:00:00Z')}, {}, {seen: true}) YIELD node RETURN node");

    assertThat(count("MATCH (n:Tn) RETURN count(*) AS c")).as("the temporal node was created once, next to the numeric one").isEqualTo(2);
    assertThat(count("MATCH (n:Tn) WHERE n.k = 0 AND n.seen IS NOT NULL RETURN count(*) AS c")).as("the numeric node is untouched").isZero();
    assertThat(count("MATCH (n:Tn) WHERE n.k = datetime('1970-01-01T00:00:00Z') AND n.seen = true RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void aMapIsOnlyConvertedOnTheBranchThatUsesIt() {
    run("CALL apoc.merge.node(['Br'], {id: 1}) YIELD node RETURN node");

    // an invalid map of the other branch does not matter: the node exists (create map unused), and is created (match map unused)
    run("CALL apoc.merge.node(['Br'], {id: 1}, {bad: {a: 1}}, {}) YIELD node RETURN node");
    run("CALL apoc.merge.node(['Br'], {id: 2}, {}, {bad: {a: 1}}) YIELD node RETURN node");

    assertThat(count("MATCH (n:Br) RETURN count(*) AS c")).isEqualTo(2);
    assertThatThrownBy(() -> run("CALL apoc.merge.node(['Br'], {id: 1}, {}, {bad: {a: 1}}) YIELD node RETURN node")).isNotNull();
    assertThatThrownBy(() -> run("CALL apoc.merge.node(['Br'], {id: 3}, {bad: {a: 1}}, {}) YIELD node RETURN node")).isNotNull();
  }

  @Test
  void aRelationshipMapIsOnlyConvertedOnTheBranchThatUsesIt() {
    run("CREATE (:Ra {id: 1})-[:KNOWS {w: 1}]->(:Rb {id: 1}), (:Ra {id: 2}), (:Rb {id: 2})");

    run("MATCH (a:Ra {id: 1}), (b:Rb {id: 1}) CALL apoc.merge.relationship(a, 'KNOWS', {w: 1}, {bad: {x: 1}}, b, {}) YIELD rel RETURN rel");
    run("MATCH (a:Ra {id: 2}), (b:Rb {id: 2}) CALL apoc.merge.relationship(a, 'KNOWS', {w: 2}, {}, b, {bad: {x: 1}}) YIELD rel RETURN rel");

    assertThat(count("MATCH ()-[r:KNOWS]->() RETURN count(r) AS c")).isEqualTo(2);
  }
}
