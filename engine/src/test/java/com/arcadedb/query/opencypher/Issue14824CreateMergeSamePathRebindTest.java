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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14824: a node variable that one CREATE or MERGE path names
 * twice, the second time with labels or properties, is refused as Neo4j refuses it ("The variable is already declared in this
 * context"). It used to be accepted and the second labels and properties were dropped; the MERGE form created one more node on
 * every run. A bare repeat is a self-loop and stays legal.
 */
class Issue14824CreateMergeSamePathRebindTest extends TestHelper {

  @Test
  void aRepeatWithLabelsOrPropertiesInOneCreatePathIsRefused() {
    assertRefused("CREATE (n:A {v: 1})-[:T]->(n:B {w: 2}) RETURN labels(n) AS l");
    assertRefused("CREATE (n)-[:T]->(n {v: 1}) RETURN n.v AS v");
    assertRefused("CREATE (n)-[:T]->(n:A)");
    assertRefused("CREATE (n:A)-[:T1]->(m)-[:T2]->(n:B)");
    assertRefused("CREATE (n)-[:T]->(n {})");
    assertRefused("CREATE (n:$('A'))-[:T]->(n:$('B'))");
    assertRefused("CREATE p = (n:A)-[:T]->(n:B) RETURN p");
    assertThat(nodeCount()).isZero();
  }

  @Test
  void aRepeatWithLabelsOrPropertiesInOneMergePathIsRefused() {
    assertRefused("MERGE (a:X)-[:R]->(a:Y) RETURN labels(a) AS l");
    assertRefused("MERGE (n)-[:T]->(n {v: 1}) RETURN n.v AS v");
    assertRefused("MERGE (n)-[:T]->(n {})");
    assertRefused("MERGE (n:A)-[:T1]->(m)-[:T2]->(n:B)");
    assertRefused("MATCH (m) MERGE (n:A)-[:T]->(m)-[:T]->(n:B)");
    assertThat(nodeCount()).isZero();
  }

  /** The cross-pattern form was refused already (TCK Create1 [15]); it stays refused. */
  @Test
  void theCommaFormStaysRefused() {
    assertRefused("CREATE (n:Foo)-[:T1]->(), (n:Bar)-[:T2]->()");
  }

  /** A bare repeat is the same node again: a self-loop, in CREATE and in MERGE, with the labels on the first occurrence. */
  @Test
  void aBareRepeatIsASelfLoop() {
    try (final ResultSet rs = database.command("opencypher", "CREATE (n:A {v: 1})-[:T]->(n) RETURN labels(n) AS l, n.v AS v")) {
      final Result row = rs.next();
      assertThat(row.<List<String>>getProperty("l")).containsExactly("A");
      assertThat(row.<Number>getProperty("v").intValue()).isEqualTo(1);
    }
    database.command("opencypher", "CREATE (n:B)-[:T1]->(m)-[:T2]->(n)").close();
    database.command("opencypher", "MERGE (n:C {v: 2})-[:T]->(n)").close();
    database.command("opencypher", "MERGE (n:C {v: 2})-[:T]->(n)").close();
    assertThat(nodeCount()).isEqualTo(4);
    try (final ResultSet rs = database.query("opencypher", "MATCH (n)-[:T]->(n) RETURN count(*) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(2);
    }
  }

  private void assertRefused(final String statement) {
    assertThatThrownBy(() -> database.command("opencypher", statement).close()).as(statement)
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableAlreadyBound");
  }

  private long nodeCount() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN count(n) AS c")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
