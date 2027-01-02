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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag("vector")
class FineGrainedVectorAccessTest {
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void firstSearchAfterReopenDoesNotPublishTheReadersView(final boolean persisted, @TempDir final Path directory) {
    try (final DatabaseFactory factory = new DatabaseFactory(directory.resolve("vectors").toString()).setSecurity(db -> {
    })) {
      final Database db = factory.create();
      db.getSchema().createDocumentType("Doc").createProperty("vector", Type.ARRAY_OF_FLOATS);
      db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { 'dimensions': 3, 'similarity': 'COSINE' }");
      db.transaction(() -> {
        for (int i = 0; i < 12; i++)
          db.newDocument("Doc").set("id", i, "secret", i == 0, "vector", new float[] { 1, i, i * i }).save();
      });
      if (persisted) {
        assertThat(neighbours(db, 1)).containsExactly(0);
        db.close();
      } else
        ((DatabaseInternal) db).closeForReopen();

      try (final Database reopened = factory.open()) {
        final String[] read = { "readRecord" };
        PolicyTestUser.forDatabase(reopened).type("Doc", read, FineGrainedRecordAccessTest.DENY_SECRET).bind();
        try {
          assertThat(neighbours(reopened, 12)).contains(1).doesNotContain(0);
          // the build ran with the read rules suspended: they are back in force for the next query of the same user
          assertThat(neighbours(reopened, 12)).hasSize(11).doesNotContain(0);
          try (final ResultSet rows = reopened.query("sql", "SELECT count(*) AS c FROM Doc")) {
            assertThat(rows.next().<Long>getProperty("c")).isEqualTo(11L);
          }
        } finally {
          PolicyTestUser.unbind(reopened);
        }
        assertThat(neighbours(reopened, 1)).containsExactly(0);
      }
      try (final Database reopened = factory.open()) {
        PolicyTestUser.forDatabase(reopened).type("Doc", new String[] { "readRecord" },
            "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"secret\"]}").bind();
        try (final ResultSet rows = reopened.query("sql", "SELECT expand(vector.neighbors('Doc[vector]', [1,0,0], 1))")) {
          final var row = rows.next();
          assertThat(row.<Integer>getProperty("id")).isZero();
          assertThat((Object) row.getProperty("secret")).isNull();
        } finally {
          PolicyTestUser.unbind(reopened);
        }
        assertThat(neighbours(reopened, 1)).containsExactly(0);
      }
    }
  }

  @Test
  void aSearchRankingByAVectorTheUserMayNotReadIsRefused(@TempDir final Path directory) {
    try (final DatabaseFactory factory = new DatabaseFactory(directory.resolve("masked").toString()).setSecurity(db -> {
    })) {
      final Database db = factory.create();
      try {
        db.getSchema().createDocumentType("Doc").createProperty("vector", Type.ARRAY_OF_FLOATS);
        db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { 'dimensions': 3, 'similarity': 'COSINE' }");
        db.transaction(() -> {
          for (int i = 0; i < 4; i++)
            db.newDocument("Doc").set("id", i, "vector", new float[] { 1, i, i * i }).save();
        });

        PolicyTestUser.forDatabase(db).type("Doc", new String[] { "readRecord" },
            "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"vector\"]}").bind();
        try {
          // the ranking is by the stored vector, which the user may not read: the order alone would disclose it
          assertThatThrownBy(() -> neighbours(db, 2)).satisfies(e -> {
            boolean refused = false;
            for (Throwable t = e; t != null; t = t.getCause())
              refused |= t instanceof SecurityException;
            assertThat(refused).as("a SecurityException in %s", e).isTrue();
          });
        } finally {
          PolicyTestUser.unbind(db);
        }
        assertThat(neighbours(db, 1)).containsExactly(0);
      } finally {
        db.drop();
      }
    }
  }

  private static List<Integer> neighbours(final Database db, final int k) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rows = db.query("sql", "SELECT expand(vector.neighbors('Doc[vector]', [1,0,0], ?))", k)) {
      while (rows.hasNext())
        ids.add(rows.next().getProperty("id"));
    }
    return ids;
  }
}
