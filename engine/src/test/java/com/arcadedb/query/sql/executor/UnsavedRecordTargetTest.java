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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A record that was never saved has no RID. Used as the target of a statement (a document built with {@code newDocument()} and bound
 * as a parameter, a vertex built with {@code newVertex()}, or {@code $record} of a BEFORE CREATE trigger, which runs before the record
 * is stored) it ended in a raw {@code NullPointerException}; it is a client error that names the cause.
 */
class UnsavedRecordTargetTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    database.command("sql", "CREATE VERTEX TYPE V").close();
  }

  @Test
  void anUnsavedDocumentIsRefusedAsTheTargetOfAStatement() {
    database.begin();
    try {
      final MutableDocument unsaved = database.newDocument("T").set("x", 1);
      final Map<String, Object> params = Map.of("d", unsaved);

      for (final String sql : List.of("UPDATE :d SET y = 1", "SELECT FROM :d", "DELETE FROM :d", "SELECT FROM [:d]"))
        assertThatThrownBy(() -> database.command("sql", sql, params).close()).as(sql).isInstanceOf(InvalidArgumentException.class)
            .hasMessageContaining("not saved yet");
    } finally {
      database.rollback();
    }
  }

  @Test
  void anUnsavedVertexIsRefusedAsTheSourceOfATraversal() {
    database.begin();
    try {
      final MutableVertex unsaved = database.newVertex("V").set("x", 1);
      final Map<String, Object> params = Map.of("v", unsaved);

      for (final String sql : List.of("SELECT expand(out()) FROM :v", "TRAVERSE out() FROM :v"))
        assertThatThrownBy(() -> database.command("sql", sql, params).close()).as(sql).isInstanceOf(InvalidArgumentException.class)
            .hasMessageContaining("not saved yet");
    } finally {
      database.rollback();
    }
  }

  @Test
  void aBeforeCreateTriggerCannotUpdateTheRecordItRunsFor() {
    database.command("sql", "CREATE TRIGGER num BEFORE CREATE ON TYPE T EXECUTE SQL 'UPDATE $record SET n = 7'").close();

    database.begin();
    final Throwable refused = catchThrowable(() -> database.command("sql", "INSERT INTO T SET x = 1").close());
    database.rollback();

    assertThat(refused).hasMessageContaining("not saved yet");
    assertThat(refused).isNotInstanceOf(NullPointerException.class);
    assertThat(database.countType("T", false)).isZero();
  }

  @Test
  void aSavedRecordIsStillATarget() {
    database.begin();
    final MutableDocument saved = database.newDocument("T").set("x", 1).save();
    database.command("sql", "UPDATE :d SET y = 2", Map.of("d", saved)).close();
    database.commit();

    try (final ResultSet rs = database.query("sql", "SELECT y FROM T")) {
      assertThat(rs.next().<Integer>getProperty("y")).isEqualTo(2);
    }
  }
}
