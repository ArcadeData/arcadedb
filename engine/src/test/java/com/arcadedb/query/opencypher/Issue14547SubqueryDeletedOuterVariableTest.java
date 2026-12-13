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
import com.arcadedb.exception.DeletedEntityException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #14547: a node or a relationship deleted inside {@code CALL { WITH a DELETE a }} was not marked
 * deleted for the outer query. {@code labels(a)} answered the old labels and committed, while {@code a.v}, {@code keys(a)} and
 * {@code SET a.v} failed with a raw RecordNotFoundException. As after a top-level DELETE (TCK Return2 [16]), and as Neo4j
 * refuses them, they raise DeletedEntityAccess; {@code id(a)} still answers.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14547SubqueryDeletedOuterVariableTest extends TestHelper {
  private static final String DELETED_IN_BODY = "MATCH (a:A {v: 1}) CALL { WITH a DELETE a } ";

  @BeforeEach
  void createNodes() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {v: 1}), (:A {v: 2})"));
  }

  @Test
  void labelsOfANodeDeletedInTheBodyRaiseDeletedEntityAccess() {
    assertDeletedEntityAccess(DELETED_IN_BODY + "RETURN labels(a) AS x");
  }

  @Test
  void aPropertyOfANodeDeletedInTheBodyRaisesDeletedEntityAccess() {
    assertDeletedEntityAccess(DELETED_IN_BODY + "RETURN a.v AS x");
  }

  @Test
  void keysOfANodeDeletedInTheBodyRaiseDeletedEntityAccess() {
    assertDeletedEntityAccess(DELETED_IN_BODY + "RETURN keys(a) AS x");
  }

  @Test
  void aSetOfANodeDeletedInTheBodyRaisesDeletedEntityAccess() {
    assertDeletedEntityAccess(DELETED_IN_BODY + "SET a.v = 9");
  }

  @Test
  void anotherAliasOfTheNodeDeletedInTheBodyRaisesDeletedEntityAccess() {
    assertDeletedEntityAccess("MATCH (a:A {v: 1}) WITH a, a AS b CALL { WITH a DELETE a } RETURN b.v AS x");
  }

  @Test
  void theIdOfANodeDeletedInTheBodyStillAnswers() {
    final Object[] ids = new Object[2];
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:A {v: 1}) RETURN id(a) AS id")) {
      ids[0] = rs.next().getProperty("id");
    }
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", DELETED_IN_BODY + "RETURN id(a) AS id")) {
        ids[1] = rs.next().getProperty("id");
      }
    });
    assertThat(ids[1]).isEqualTo(ids[0]);
    assertThat(nodesLeft()).isEqualTo(1L);
  }

  @Test
  void aPropertyOfARelationshipDeletedInTheBodyRaisesDeletedEntityAccess() {
    database.transaction(() -> database.command("opencypher", "MATCH (a:A {v: 1}), (b:A {v: 2}) CREATE (a)-[:R {w: 1}]->(b)"));
    assertDeletedEntityAccess("MATCH ()-[r:R]->() CALL { WITH r DELETE r } RETURN r.w AS x");
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:R]->() RETURN count(r) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
    }
  }

  @Test
  void aNodeTheBodyDidNotDeleteStillReadsItsWrites() {
    // control: the body writes, the outer variable reads the write (issue #4182)
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "MATCH (a:A {v: 1}) CALL { WITH a SET a.v = 5 } RETURN a.v AS x")) {
        assertThat(rs.next().<Number>getProperty("x").longValue()).isEqualTo(5L);
      }
    });
  }

  /** The statement is refused with DeletedEntityAccess and rolled back: both nodes are still there. */
  private void assertDeletedEntityAccess(final String statement) {
    assertThatThrownBy(() -> database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement)) {
        while (rs.hasNext())
          rs.next();
      }
    })).as(statement).hasStackTraceContaining(DeletedEntityException.class.getName()).hasStackTraceContaining("DeletedEntityAccess");
    assertThat(nodesLeft()).isEqualTo(2L);
  }

  private long nodesLeft() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN count(n) AS c")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
