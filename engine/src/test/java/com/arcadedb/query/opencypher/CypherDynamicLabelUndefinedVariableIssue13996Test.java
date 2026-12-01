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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13996: the {@code $(expr)} label of a {@code CREATE} or {@code MERGE} node and of a {@code SET n:$(expr)} was not walked by
 * the scope validator, so a name no clause bound ran as null where the expression short-circuits ({@code coalesce('L', missing)}) and
 * the statement wrote, while Neo4j 5.26 refuses it ({@code Variable `missing` not defined}). The checks for the inline property maps
 * of a MERGE are covered by {@code CypherUndefinedVariablePositionsIssue13848Test}.
 */
class CypherDynamicLabelUndefinedVariableIssue13996Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, name: 'Foo'})"));
  }

  @Test
  void createDynamicLabelWithAnUndefinedNameIsRefused() {
    assertUndefined("CREATE (n:$(coalesce('L13996', missing)))");
    assertUndefined("UNWIND [1] AS u CREATE (n:$(missing))");
    assertUndefined("CREATE (n:$(coalesce('L13996', missing)))-[:R]->(m:B)");
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isOne();
  }

  @Test
  void mergeDynamicLabelWithAnUndefinedNameIsRefused() {
    assertUndefined("MERGE (n:$(coalesce('L13996', missing)))");
    assertUndefined("MATCH (m:A) MERGE (n:$(coalesce(m.name, missing)))");
    assertUndefined("MERGE (a:A)-[:R]->(n:$(coalesce('L13996', missing)))");
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isOne();
  }

  @Test
  void setDynamicLabelWithAnUndefinedNameIsRefused() {
    assertUndefined("CREATE (n) SET n:$(coalesce('L13996', missing))");
    assertUndefined("MATCH (m:A) SET m:$(coalesce(m.name, missing))");
    assertUndefined("MATCH (m:A) SET m:$(missing)");
    assertUndefined("MERGE (n:A {id: 1}) ON CREATE SET n:$(coalesce('L13996', missing))");
    assertUndefined("MERGE (n:A {id: 1}) ON MATCH SET n:$(coalesce('L13996', missing))");
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isOne();
  }

  @Test
  void dynamicLabelsThatReadBoundNamesStillWork() {
    assertThat(labels("UNWIND ['X', 'Y'] AS l CREATE (n:$(l)) RETURN labels(n) AS v")).hasSize(2);
    assertThat(labels("MATCH (m:A) CREATE (n:$(m.name)) RETURN labels(n) AS v")).containsExactly(List.of("Foo"));
    assertThat(labels("UNWIND ['P'] AS l MERGE (n:$(l)) RETURN labels(n) AS v")).containsExactly(List.of("P"));
    assertThat(labels("MATCH (m:A) MERGE (n:$(m.name + 'x')) RETURN labels(n) AS v")).containsExactly(List.of("Foox"));
    assertThat(labels("WITH 'W' AS l CREATE (n) SET n:$(l) RETURN labels(n) AS v")).containsExactly(List.of("W"));
    assertThat(labels("UNWIND ['R1'] AS l MATCH (m:A) SET m:$(l) RETURN labels(m) AS v")).hasSize(1);
    assertThat(labels("MATCH (m:A) SET m:$(m.name) RETURN labels(m) AS v")).hasSize(1);
    assertThat(labels("CREATE (n:$('static')) RETURN labels(n) AS v")).containsExactly(List.of("static"));
    assertThat(labels("MATCH (m:A) CREATE (n:$([m.name, 'k'])) RETURN labels(n) AS v")).hasSize(1);
  }

  private void assertUndefined(final String query) {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }).isInstanceOf(CommandSemanticException.class).hasMessageContaining("UndefinedVariable").hasMessageContaining("'missing'");
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private List<List<String>> labels(final String query) {
    final List<List<String>> out = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final List<String> labels = new ArrayList<>(rs.next().<List<String>>getProperty("v"));
        // the label of the statements that start from the A node keeps it: only the ones this statement wrote are compared
        labels.remove("A");
        out.add(labels);
      }
    }
    return out;
  }
}
