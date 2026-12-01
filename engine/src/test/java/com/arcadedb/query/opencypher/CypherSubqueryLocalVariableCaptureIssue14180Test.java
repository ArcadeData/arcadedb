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
 * Issue #14180: a name an {@code EXISTS { }}, {@code COUNT { }} or {@code COLLECT { }} body, or a pattern comprehension, declares for itself
 * is local to it while no earlier clause binds it. A later {@code MATCH (x:Label)} clause binding the same name made the cost-based
 * optimizer push the whole predicate onto the scan of that node, where the body correlated with it, and the query answered other rows.
 * Every expected answer is what Neo4j 5.26 returns.
 */
class CypherSubqueryLocalVariableCaptureIssue14180Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})-[:R {w: 1}]->(:P {id: 2}), (:P {id: 3})"));
  }

  @Test
  void aSubqueryBodyNameIsLocalWhenALaterMatchBindsTheSameName() {
    // a is any of the 3 P, the body is true for every a (one P has an outgoing R): 3 a x 3 x
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).containsExactly("9");
    assertThat(rows("MATCH (a:P) WHERE EXISTS { (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).containsExactly("9");
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH ()-[x]->() } MATCH (x:P) RETURN count(*) AS c")).containsExactly("9");
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() WHERE x.id = 1 } MATCH (x:P) RETURN count(*) AS c")).containsExactly("9");
    assertThat(rows("MATCH (a:P) WHERE NOT EXISTS { MATCH (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).containsExactly("0");
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH (q) WHERE EXISTS { MATCH (x)-[:R]->() } } MATCH (x:P) RETURN count(*) AS c"))
        .containsExactly("9");
  }

  @Test
  void countCollectAndPatternComprehensionBodies() {
    assertThat(rows("MATCH (a:P) WHERE COUNT { MATCH (x)-[:R]->() } > 0 MATCH (x:P) RETURN count(*) AS c")).containsExactly("9");
    assertThat(rows("MATCH (a:P) WHERE size(COLLECT { MATCH (x)-[:R]->() RETURN 1 }) > 0 MATCH (x:P) RETURN count(*) AS c")).containsExactly("9");
    assertThat(rows("MATCH (a:P) WHERE size([(x)-[:R]->() | 1]) > 0 MATCH (x:P) RETURN count(*) AS c")).containsExactly("9");
  }

  @Test
  void otherPositionsOfThePredicate() {
    assertThat(rows("MATCH (a:P) WHERE a.id > 0 AND EXISTS { MATCH (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).containsExactly("9");
    assertThat(rows("MATCH (a:P WHERE EXISTS { MATCH (x)-[:R]->() }) MATCH (x:P) RETURN count(*) AS c")).containsExactly("9");
  }

  @Test
  void theRowsAreEveryPairNotOnlyTheOnesTheBodyNamed() {
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } MATCH (x:P) RETURN a.id AS a, x.id AS x ORDER BY a, x"))
        .containsExactly("1,1", "1,2", "1,3", "2,1", "2,2", "2,3", "3,1", "3,2", "3,3");
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH (b)-[:R]->() WHERE b.id = 1 } MATCH (b:P) WHERE b.id > 1 RETURN a.id AS a, b.id AS b ORDER BY a, b"))
        .containsExactly("1,2", "1,3", "2,2", "2,3", "3,2", "3,3");
  }

  @Test
  void aLaterMatchThatConnectsToTheBoundNode() {
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } MATCH (a)-[r:R]->(x:P) RETURN count(*) AS c")).containsExactly("1");
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH (b)-[:R]->() } MATCH (a)-[:R]->(b:P) RETURN count(*) AS c")).containsExactly("1");
  }

  @Test
  void aNameBoundBeforeTheSubqueryStillCorrelates() {
    assertThat(rows("MATCH (x:P) MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c")).containsExactly("3");
    assertThat(rows("MATCH (x:P) MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN a.id AS a, x.id AS x ORDER BY a, x"))
        .containsExactly("1,1", "2,1", "3,1");
    assertThat(rows("MATCH (a:P), (x:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c")).containsExactly("3");
  }

  @Test
  void theShapesThatWereAlreadyRight() {
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } MATCH (x) RETURN count(*) AS c")).containsExactly("9");
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } WITH a MATCH (x:P) RETURN count(*) AS c")).containsExactly("9");
    assertThat(rows("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } MATCH (y:P) MATCH (x:P) RETURN count(*) AS c")).containsExactly("27");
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
          sb.append(String.valueOf((Object) row.getProperty(name)));
        }
        rows.add(sb.toString());
      }
    }
    return rows;
  }
}
