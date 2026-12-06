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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14345: an inline {@code WHERE} on a quantified relationship ({@code -[r:KNOWS WHERE r.since < 2011]->{1,4}}) was dropped
 * when the quantifier was applied to the relationship, so every path matched. The graph is the one of the Neo4j manual
 * ({@code clauses/where.adoc}); every expected answer is the one Neo4j 5.26.34 and 2025.10.1 gave.
 */
class CypherQuantifiedRelationshipWhereIssue14345Test extends TestHelper {
  private static final String PATH = "reduce(s = '', n IN nodes(p) | s + CASE WHEN s = '' THEN '' ELSE '>' END + n.name)";

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", """
        CREATE (andy:Swedish:Person {name: 'Andy', age: 36}), (timothy:Person {name: 'Timothy', age: 38}), (peter:Person {name: 'Peter', age: 35}),
               (lisa:Person {name: 'Lisa', age: 48}), (john:Person {name: 'John', age: 40}), (susan:Person {name: 'Susan', age: 32}),
               (andy)-[:KNOWS {since: 2012}]->(timothy), (andy)-[:KNOWS {since: 1999}]->(peter), (peter)-[:KNOWS {since: 2005}]->(lisa),
               (lisa)-[:KNOWS {since: 2010}]->(john), (john)-[:KNOWS {since: 2021}]->(susan)"""));
  }

  @Test
  void theManualsExampleExcludesTheRelationshipsTheWhereRejects() {
    assertThat(paths("(a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->{1,4}(:Person)")).containsExactly("Andy>Peter",
        "Andy>Peter>Lisa", "Andy>Peter>Lisa>John");
    assertThat(paths("(a:Person {name: 'Andy'})-[r:KNOWS WHERE 1 = 2]->{1,4}(:Person)")).isEmpty();
    assertThat(paths("(a:Person {name: 'Andy'})-[:KNOWS WHERE 1 = 2]->{1,4}(:Person)")).isEmpty();
    assertThat(paths("(a:Person {name: 'Andy'})-[WHERE 1 = 2]->{1,4}(:Person)")).isEmpty();
  }

  @Test
  void everyQuantifierFormAppliesTheWhere() {
    assertThat(paths("(a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->{2,}(:Person)")).containsExactly("Andy>Peter>Lisa",
        "Andy>Peter>Lisa>John");
    assertThat(paths("(a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->{,2}(:Person)")).containsExactly("Andy", "Andy>Peter",
        "Andy>Peter>Lisa");
    assertThat(paths("(a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->+(:Person)")).containsExactly("Andy>Peter",
        "Andy>Peter>Lisa", "Andy>Peter>Lisa>John");
    assertThat(paths("(a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->*(:Person)")).containsExactly("Andy", "Andy>Peter",
        "Andy>Peter>Lisa", "Andy>Peter>Lisa>John");
    assertThat(paths("(a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->{1}(:Person)")).containsExactly("Andy>Peter");
    assertThat(paths("(a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->{2}(:Person)")).containsExactly("Andy>Peter>Lisa");
  }

  @Test
  void theWhereAppliesInEveryDirection() {
    assertThat(paths("(:Person {name: 'Lisa'})-[r:KNOWS WHERE r.since < 2011]-{1,3}(:Person)")).containsExactly("Lisa>John", "Lisa>Peter",
        "Lisa>Peter>Andy");
    assertThat(paths("(:Person {name: 'Lisa'})<-[r:KNOWS WHERE r.since < 2011]-{1,3}(:Person)")).containsExactly("Lisa>Peter",
        "Lisa>Peter>Andy");
    assertThat(paths("(a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since > 2000 AND r.since < 2013]-{1,3}(:Person)"))
        .containsExactly("Andy>Timothy");
  }

  @Test
  void theWhereChecksEveryRelationshipOfThePathAndReadsOuterVariables() {
    assertThat(column("MATCH (a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->{1,4}(b:Person) RETURN b.name + size(r) AS x"))
        .containsExactly("John3", "Lisa2", "Peter1");
    assertThat(column("MATCH (a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < a.age * 56]->{1,4}(b:Person) RETURN b.name AS x"))
        .containsExactly("John", "Lisa", "Peter", "Timothy");
    assertThat(column("MATCH (a:Person {name: 'Andy'})-[r:KNOWS|FOO WHERE r.since < 2011]->{1,4}(b:Person) RETURN b.name AS x"))
        .containsExactly("John", "Lisa", "Peter");
    assertThat(column("MATCH (a:Person)-[r:KNOWS WHERE r.since < 2011]->{1,2}(b:Person) RETURN a.name + '>' + b.name AS x"))
        .containsExactly("Andy>Lisa", "Andy>Peter", "Lisa>John", "Peter>John", "Peter>Lisa");
    assertThat(column("MATCH (a:Person {name: 'Andy'})-[r:KNOWS WHERE r.since < 2011]->{1,4}(b:Person) WHERE b.age > 38 RETURN b.name AS x"))
        .containsExactly("John", "Lisa");
  }

  @Test
  void theFormsThatAlwaysAppliedTheWhereKeepDoingSo() {
    assertThat(column("MATCH (a:Person)-[r:KNOWS WHERE r.since < 2011]->(b:Person) RETURN a.name + '>' + b.name AS x"))
        .containsExactly("Andy>Peter", "Lisa>John", "Peter>Lisa");
    assertThat(column("MATCH (a:Person {name: 'Andy'})(()-[r:KNOWS WHERE r.since < 2011]->()){1,4}(b:Person) RETURN b.name AS x"))
        .containsExactly("John", "Lisa", "Peter");
    assertThat(column("MATCH (a:Person {name: 'Andy'})-[r:KNOWS {since: 1999}]->{1,2}(b:Person) RETURN b.name AS x")).containsExactly("Peter");
  }

  /** The paths of {@code pattern} as names joined with {@code >}, sorted. */
  private List<String> paths(final String pattern) {
    return column("MATCH p = " + pattern + " RETURN " + PATH + " AS x");
  }

  private List<String> column(final String query) {
    final List<String> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Object value = rs.next().getProperty("x");
        values.add(String.valueOf(value));
      }
    }
    Collections.sort(values);
    return values;
  }
}
