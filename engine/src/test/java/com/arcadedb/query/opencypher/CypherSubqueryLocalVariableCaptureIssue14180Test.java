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

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14180: a name an EXISTS / COUNT / COLLECT body or a pattern comprehension declares for itself, in the WHERE of a MATCH
 * clause, was taken by the optimizer for the variable a LATER MATCH clause binds under the same name: the predicate was pushed onto
 * the scan of that later variable and decided against it, so the query answered other rows. The name is local to the body there,
 * as in Neo4j, whose answers are the expected ones.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherSubqueryLocalVariableCaptureIssue14180Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})-[:R {w: 1}]->(:P {id: 2}), (:P {id: 3})"));
  }

  @Test
  void aBodyNameIsNotTheVariableOfALaterMatch() {
    assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
    assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH ()-[x]->() } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
    assertThat(count("MATCH (a:P) WHERE NOT EXISTS { MATCH (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(0L);
    assertThat(count("MATCH (a:P) WHERE COUNT { MATCH (x)-[:R]->() } > 0 MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
    assertThat(count("MATCH (a:P) WHERE size(COLLECT { MATCH (x)-[:R]->() RETURN 1 }) > 0 MATCH (x:P) RETURN count(*) AS c"))
        .isEqualTo(9L);
    assertThat(count("MATCH (a:P) WHERE size([(x)-[:R]->() | 1]) > 0 MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
    assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() WHERE x.id = 1 } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
    assertThat(count("MATCH (a:P) WHERE EXISTS { (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
    assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (q) WHERE EXISTS { MATCH (x)-[:R]->() } } MATCH (x:P) RETURN count(*) AS c"))
        .isEqualTo(9L);
    assertThat(count("MATCH (a:P) WHERE a.id > 0 AND EXISTS { MATCH (x)-[:R]->() } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
    assertThat(count("MATCH (a:P WHERE EXISTS { MATCH (x)-[:R]->() }) MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
  }

  @Test
  void aBodyWhoseReadsCannotBeListedIsNotMovedEither() {
    // RETURN *, WITH * and CALL { } leave the names a body reads unknown, so it must not be decided after the later MATCH
    assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() RETURN * } MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
    assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() WITH * RETURN 1 AS one } MATCH (x:P) RETURN count(*) AS c"))
        .isEqualTo(9L);
    assertThat(count("MATCH (a:P) WHERE COUNT { MATCH (x)-[:R]->() RETURN * } > 0 MATCH (x:P) RETURN count(*) AS c")).isEqualTo(9L);
    assertThat(count(
        "MATCH (a:P) WHERE a.id > 0 AND EXISTS { MATCH (x)-[:R]->() CALL { RETURN 1 AS one } RETURN one } MATCH (x:P) RETURN count(*) AS c"))
        .isEqualTo(9L);
    assertThat(count(
        "MATCH (a:P) WHERE size([(x)-[:R]->() WHERE EXISTS { MATCH (x) RETURN * } | 1]) > 0 MATCH (x:P) RETURN count(*) AS c"))
        .isEqualTo(9L);
    assertThat(count("MATCH (a:P)-[:R]->(b:P) WHERE EXISTS { MATCH (x)-[:R]->() RETURN * } MATCH (x:P) RETURN count(*) AS c"))
        .isEqualTo(3L);
    assertThat(count("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() RETURN * } MATCH (a)-[:R]->(x:P) RETURN count(*) AS c"))
        .isEqualTo(1L);
  }

  @Test
  void aBodyNameInAnInlinePropertyMapIsNotTheVariableOfALaterMatch() {
    // the optimizer pools an inline property map with the WHERE predicates: only the P with id 1 matches a, for each of the 3 x
    assertThat(count("MATCH (a:P {id: COUNT { MATCH (x)-[:R]->() }}) MATCH (x:P) RETURN count(*) AS c")).isEqualTo(3L);
    assertThat(count("MATCH (a:P {id: size([(x)-[:R]->() | 1])}) MATCH (x:P) RETURN count(*) AS c")).isEqualTo(3L);
  }

  @Test
  void aNameBoundBeforeTheBodyIsStillTheOuterVariable() {
    // here the body correlates with x: only x = 1 has an outgoing R, for each of the 3 a
    assertThat(count("MATCH (x:P) MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c")).isEqualTo(3L);
    // and the conjunct of the later clause that reads x is still decided on x
    assertThat(count("MATCH (a:P) MATCH (x:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c")).isEqualTo(3L);
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
