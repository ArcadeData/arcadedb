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
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14698: an openCypher CREATE of a node that a before-create trigger vetoed returned the node as created (no identity) and
 * counted it, and a path holding such a node failed with a raw IllegalArgumentException. A vetoed node now drops its row, as SQL
 * returns no row for a vetoed record, and is not counted; a path or a MERGE that needs the node fails with RecordVetoedException.
 */
class Issue14698CypherVetoedCreateTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE EDGE TYPE E");
    database.command("sql", "CREATE TRIGGER pos BEFORE CREATE ON TYPE V EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");
  }

  @Test
  void aVetoedNodeReturnsNoRowAndIsNotCounted() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CREATE (a:V {x: -1}) RETURN a.x AS x, id(a) AS id")) {
        assertThat(rs.hasNext()).isFalse();
        assertThat(rs.getStatistics().get().getNodesCreated()).isZero();
      }
    });
    assertThat(database.countType("V", false)).isZero();
  }

  @Test
  void aSetAfterAVetoedNodeIsNotApplied() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CREATE (a:V {x: -1}) SET a.y = 1 RETURN a")) {
        assertThat(rs.hasNext()).isFalse();
      }
    });
    assertThat(database.countType("V", false)).isZero();
  }

  @Test
  void onlyTheRowsOfTheVetoedNodesAreDropped() {
    final List<Integer> returned = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "UNWIND [1, -1, 2] AS i CREATE (a:V {x: i}) RETURN a.x AS x")) {
        while (rs.hasNext())
          returned.add(rs.next().<Number>getProperty("x").intValue());
        assertThat(rs.getStatistics().get().getNodesCreated()).isEqualTo(2);
      }
    });
    assertThat(returned).containsExactly(1, 2);
    assertThat(database.countType("V", false)).isEqualTo(2);
  }

  @Test
  void aPathWithAVetoedNodeFailsWithRecordVetoedException() {
    final Throwable thrown = catchThrowable(() -> database.transaction(
        () -> database.command("opencypher", "CREATE (a:V {x: -1})-[:E]->(b:V {x: 1}) RETURN a, b").close()));

    assertThat(thrown).hasStackTraceContaining(RecordVetoedException.class.getSimpleName());
    assertThat(database.countType("V", false)).isZero();
    assertThat(database.countType("E", false)).isZero();
  }

  @Test
  void aMergeThatCreatesAVetoedNodeFailsWithRecordVetoedException() {
    final Throwable thrown = catchThrowable(
        () -> database.transaction(() -> database.command("opencypher", "MERGE (a:V {x: -1}) RETURN a.x AS x, id(a) AS id").close()));

    assertThat(thrown).hasStackTraceContaining(RecordVetoedException.class.getSimpleName());
    assertThat(database.countType("V", false)).isZero();
  }

  @Test
  void aFoldedSetOnATypeWithDefaultsAsksTheListenerOnce() {
    database.getSchema().createVertexType("W").createProperty("d", Type.INTEGER).setDefaultValue(0);
    final AtomicInteger asked = new AtomicInteger();
    final BeforeRecordCreateListener veto = record -> {
      asked.incrementAndGet();
      return false;
    };
    database.getSchema().getType("W").getEvents().registerListener(veto);
    try {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "CREATE (a:W {x: 1}) SET a.y = 1 RETURN a")) {
          assertThat(rs.stream().map(Result::toMap).toList()).isEmpty();
        }
      });
    } finally {
      database.getSchema().getType("W").getEvents().unregisterListener(veto);
    }
    assertThat(asked.get()).isEqualTo(1);
    assertThat(database.countType("W", false)).isZero();
  }
}
