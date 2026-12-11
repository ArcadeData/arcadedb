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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14345: the inline {@code WHERE} of a quantified relationship, {@code -[r:KNOWS WHERE r.since < 2011]->{1,4}}, filters every
 * relationship of the repetition, as it does on a plain relationship and inside an explicit group, instead of being dropped so that
 * every path matched. The graph and the expected answers are the ones of the Neo4j manual ({@code clauses/where.adoc}, "WHERE
 * predicate inside a quantified relationship"), checked against Neo4j 5.26.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherQuantifiedRelationshipInlineWhereIssue14345Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (andy:Swedish:Person {name: 'Andy', age: 36}), (timothy:Person {name: 'Timothy', age: 38}), "
            + "(peter:Person {name: 'Peter', age: 35}), (lisa:Person {name: 'Lisa', age: 48}), (john:Person {name: 'John', age: 40}), "
            + "(susan:Person {name: 'Susan', age: 32}), (andy)-[:KNOWS {since: 2012}]->(timothy), (andy)-[:KNOWS {since: 1999}]->(peter), "
            + "(peter)-[:KNOWS {since: 2005}]->(lisa), (lisa)-[:KNOWS {since: 2010}]->(john), (john)-[:KNOWS {since: 2021}]->(susan)"));
  }

  @Test
  void theManualExampleAnswersItsThreePaths() {
    assertThat(column("MATCH p = (a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->{1,4}(:Person) "
        + "RETURN reduce(s = '', n IN nodes(p) | s + n.name + ' ') AS v ORDER BY v")).containsExactly("Andy Peter ", "Andy Peter Lisa ",
        "Andy Peter Lisa John ");
  }

  @Test
  void thePredicateFiltersEveryQuantifier() {
    final String andy = "MATCH (a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->";
    assertThat(count(andy + "{1,4}(b:Person) RETURN count(*) AS v")).isEqualTo(3L);
    assertThat(count(andy + "{2,}(b:Person) RETURN count(*) AS v")).isEqualTo(2L);
    assertThat(count(andy + "{,2}(b:Person) RETURN count(*) AS v")).isEqualTo(3L);
    assertThat(count(andy + "{1}(b:Person) RETURN count(*) AS v")).isEqualTo(1L);
    assertThat(count(andy + "{2}(b:Person) RETURN count(*) AS v")).isEqualTo(1L);
    assertThat(count(andy + "+(b:Person) RETURN count(*) AS v")).isEqualTo(3L);
    assertThat(count(andy + "*(b:Person) RETURN count(*) AS v")).isEqualTo(4L);
    assertThat(count("MATCH (a:Person {name: 'Andy'})-[r:KNOWS WHERE 1 = 2]->{1,4}(b:Person) RETURN count(*) AS v")).isEqualTo(0L);
  }

  @Test
  void thePredicateFiltersEveryDirection() {
    assertThat(column("MATCH (a:Person {name: 'John'})<-[r:KNOWS WHERE r.since < 2011]-{1,4}(b:Person) RETURN b.name AS v ORDER BY v"))
        .containsExactly("Andy", "Lisa", "Peter");
    assertThat(column("MATCH (a:Person {name: 'Lisa'})-[r:KNOWS WHERE r.since > 2005]-{1,4}(b:Person) RETURN b.name AS v ORDER BY v"))
        .containsExactly("John", "Susan");
  }

  @Test
  void theRelationshipVariableIsTheListOfTheFilteredRelationships() {
    assertThat(column("MATCH (a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->{1,4}(b:Person) "
        + "RETURN reduce(s = '', x IN r | s + toString(x.since) + ' ') AS v ORDER BY v")).containsExactly("1999 ", "1999 2005 ",
        "1999 2005 2010 ");
  }

  @Test
  void aPropertyMapAndAnInlineWhereAreBothApplied() {
    assertThat(count("MATCH (a:Person {name: 'Andy'})-[r:KNOWS {since: 1999} WHERE r.since < 2011]->{1,2}(b:Person) RETURN count(*) AS v"))
        .isEqualTo(1L);
    assertThat(count("MATCH (a:Person {name: 'Andy'})-[r:KNOWS {since: 1999} WHERE r.since > 2011]->{1,2}(b:Person) RETURN count(*) AS v"))
        .isEqualTo(0L);
  }

  @Test
  void theControlsStillAgree() {
    // the plain relationship and the explicit group already applied the predicate
    assertThat(count("MATCH (a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->(b:Person) RETURN count(*) AS v")).isEqualTo(1L);
    assertThat(count("MATCH (a:Person {name: 'Andy'}) (()-[r:KNOWS WHERE r.since < 2011]->()){1,4} (b:Person) RETURN count(*) AS v"))
        .isEqualTo(3L);
    // without a predicate every path of the quantified relationship matches
    assertThat(count("MATCH (a:Person {name: 'Andy'})-[r:KNOWS]->{1,4}(b:Person) RETURN count(*) AS v")).isEqualTo(5L);
  }

  private long count(final String query) {
    final List<Object> values = column(query);
    assertThat(values).as(query).hasSize(1);
    return ((Number) values.getFirst()).longValue();
  }

  private List<Object> column(final String query) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        values.add(row.getProperty("v"));
      }
    }
    return values;
  }
}
