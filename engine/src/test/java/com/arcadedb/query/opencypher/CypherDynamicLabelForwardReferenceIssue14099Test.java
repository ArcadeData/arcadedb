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
 * A dynamic label {@code (n:$(expr))} of a MATCH pattern is a filter over the bound pattern: the expression may read a variable the
 * same MATCH binds later, or the node's own variable, as in Neo4j 5.26. The anchor scan evaluated it against the input row to pick
 * the label to scan, where that variable was not bound yet, and failed with a {@code NullPointerException} (HTTP 500, no input row)
 * or a type error (an input row without the variable). Every expectation is what Neo4j 5.26 answers.
 */
class CypherDynamicLabelForwardReferenceIssue14099Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:P {x: 1, name: 'P'}), (:Q {x: 2, name: 'Q'})-[:R]->(:P {x: 3, name: 'P'}), (:Q {x: 4, name: 'P'})-[:R]->(:P {x: 5, name: 'P'})"));
  }

  @Test
  void aNodeVariableInItsOwnDynamicLabel() {
    // a node carries the label its own name property says: P1, Q2, P3 and P5, not Q4 (named P)
    assertThat(rows("MATCH (n:$(n.name)) RETURN n.x AS x ORDER BY x")).containsExactly("1", "2", "3", "5");
    assertThat(rows("MATCH (n:$(n.name)) RETURN count(n) AS c")).containsExactly("4");
    assertThat(rows("OPTIONAL MATCH (n:$(n.name)) RETURN count(n) AS c")).containsExactly("4");
    assertThat(rows("MATCH (n:$(n.name)) WHERE n.x > 1 RETURN count(n) AS c")).containsExactly("3");
    assertThat(rows("MATCH p = (n:$(n.name)) RETURN count(p) AS c")).containsExactly("4");
    assertThat(rows("MATCH (n:$(n.name)) RETURN n.x AS x, labels(n) AS l ORDER BY x")).containsExactly("1,[P]", "2,[Q]", "3,[P]", "5,[P]");
  }

  @Test
  void aStaticLabelAndADisjunctionBesideTheDynamicOne() {
    assertThat(rows("MATCH (n:Q:$(n.name)) RETURN n.x AS x ORDER BY x")).containsExactly("2");
    assertThat(rows("MATCH (n:P|$(n.name)) RETURN n.x AS x ORDER BY x")).containsExactly("1", "2", "3", "5");
  }

  @Test
  void aVariableTheSamePatternBindsLater() {
    assertThat(rows("MATCH (b:$(a.name)), (a:Q) RETURN a.x AS a, b.x AS b ORDER BY a, b"))
        .containsExactly("2,2", "2,4", "4,1", "4,3", "4,5");
    assertThat(rows("MATCH (b:$(a.name))<-[:R]-(a:Q) RETURN b.x AS x")).containsExactly("5");
    assertThat(rows("MATCH (b:$(a.name))-[:R]->(a) RETURN count(*) AS c")).containsExactly("0");
    assertThat(rows("MATCH (n:$(m.name))-[:R]->(m) RETURN n.x AS x, m.x AS y")).isEmpty();
  }

  @Test
  void aHopFromTheNodeWithTheDynamicLabel() {
    assertThat(rows("MATCH (n:$(n.name))-[:R]->(m) RETURN n.x AS x, m.x AS y ORDER BY x")).containsExactly("2,3");
    assertThat(rows("MATCH (n:$(n.name))-[:R*1..2]->(m) RETURN n.x AS x, m.x AS y ORDER BY x, y")).containsExactly("2,3");
  }

  @Test
  void aVariableTheInputRowDoesNotCarry() {
    // z is bound, a is not: the optional pattern binds it
    assertThat(rows("MATCH (z:Q {x: 4}) OPTIONAL MATCH (b:$(a.name))<-[:R]-(a) RETURN z.x AS z, b.x AS b ORDER BY b")).containsExactly("4,5");
  }

  @Test
  void aVariableAnEarlierClauseBindsStillNarrowsTheScan() {
    assertThat(rows("MATCH (a:Q) MATCH (n:$(a.name)) RETURN a.x AS a, n.x AS n ORDER BY a, n"))
        .containsExactly("2,2", "2,4", "4,1", "4,3", "4,5");
    assertThat(rows("MATCH (a:Q)-[:R*1..2]->(b:$(a.name)) RETURN a.x AS a, b.x AS b ORDER BY a, b")).containsExactly("4,5");
    assertThat(rows("UNWIND ['P', 'Q'] AS l MATCH (n:$(l)) RETURN l, count(n) AS c ORDER BY l")).containsExactly("P,3", "Q,2");
  }

  private List<String> rows(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder sb = new StringBuilder();
        for (final String name : row.getPropertyNames()) {
          if (sb.length() > 0)
            sb.append(',');
          sb.append(String.valueOf(row.<Object>getProperty(name)));
        }
        rows.add(sb.toString());
      }
    }
    return rows;
  }
}
