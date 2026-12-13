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
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #14545: after {@code DELETE p} on a path variable, {@code p} was replaced by the deleted-entity
 * marker, so {@code length(p)}, {@code nodes(p)} and {@code relationships(p)} failed with a type mismatch naming an internal
 * class and rolled the statement back, and {@code RETURN p} answered the string {@code "<deleted>"}. As in Neo4j, and as through
 * a FOREACH, the path stays a path read through the deletion view: its structure answers, a property of a member raises
 * DeletedEntityAccess.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14545DeletedPathVariableTest extends TestHelper {
  private static final String PATH = "MATCH p = (:A {v: 1})-->() ";

  @BeforeEach
  void createPath() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {v: 1})-[:R]->(:A {v: 2})"));
  }

  @Test
  void lengthOfADeletedPathAnswers() {
    assertThat(longOf(PATH + "DELETE p RETURN length(p) AS x")).isEqualTo(1L);
    assertThat(nodesLeft()).isZero();
  }

  @Test
  void lengthOfADetachDeletedPathAnswers() {
    assertThat(longOf(PATH + "DETACH DELETE p RETURN length(p) AS x")).isEqualTo(1L);
    assertThat(nodesLeft()).isZero();
  }

  @Test
  void nodesOfADeletedPathAnswer() {
    assertThat(longOf(PATH + "DELETE p RETURN size(nodes(p)) AS x")).isEqualTo(2L);
  }

  @Test
  void relationshipsOfADeletedPathAnswer() {
    assertThat(longOf(PATH + "DELETE p RETURN size(relationships(p)) AS x"))
        .isEqualTo(1L);
  }

  @Test
  void aDeletedPathIsStillAPath() {
    final Object value = valueOf(PATH + "DELETE p RETURN p", "p");
    assertThat(value).isNotEqualTo("<deleted>");
    assertThat(value).isInstanceOf(TraversalPath.class);
    assertThat(((TraversalPath) value).length()).isEqualTo(1);
  }

  @Test
  void aPropertyOfAMemberOfADeletedPathRaisesDeletedEntityAccess() {
    assertThatThrownBy(() -> valueOf(PATH + "DELETE p RETURN nodes(p)[0].v AS x", "x"))
        .hasStackTraceContaining(DeletedEntityException.class.getName()).hasStackTraceContaining("DeletedEntityAccess");
    // the statement rolled back
    assertThat(nodesLeft()).isEqualTo(2L);
  }

  @Test
  void aPathDeletedThroughAForeachAnswersTheSame() {
    assertThat(longOf(PATH + "FOREACH (y IN [p] | DELETE y) RETURN length(p) AS x"))
        .isEqualTo(1L);
  }

  private long longOf(final String statement) {
    return ((Number) valueOf(statement, "x")).longValue();
  }

  private Object valueOf(final String statement, final String column) {
    final Object[] answer = new Object[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement)) {
        assertThat(rs.hasNext()).isTrue();
        answer[0] = rs.next().getProperty(column);
        assertThat(rs.hasNext()).isFalse();
      }
    });
    return answer[0];
  }

  private long nodesLeft() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN count(n) AS c")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
