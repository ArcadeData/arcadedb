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
package com.arcadedb;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.TypeBuilder;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Database settings whose value is a count or a size the engine loops over or allocates for are refused out of range by the
 * administrative writers (ALTER DATABASE, and so {@code set database setting}) before they are stored: a stored value past the
 * range left types without buckets, types that cannot be created, SQL statements that cannot be parsed, or a database that
 * could not be opened again (issue #15054).
 */
class GlobalConfigurationRangeTest {
  @TempDir
  Path dir;

  @Test
  void theRangesComeFromTheLimitsTheEngineEnforces() {
    assertThat(GlobalConfiguration.TYPE_DEFAULT_BUCKETS.getMinimum()).isEqualTo(1);
    assertThat(GlobalConfiguration.TYPE_DEFAULT_BUCKETS.getMaximum()).isEqualTo(TypeBuilder.MAX_BUCKETS);
    assertThat(GlobalConfiguration.TX_WAL_FILES.getMinimum()).isNull();
    assertThat(GlobalConfiguration.TX_WAL_FILES.getMaximum()).isEqualTo(TransactionManager.MAX_WAL_FILES);
    assertThat(GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH.getMinimum()).isEqualTo(1);
    assertThat(GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH.getMinimum()).isEqualTo(1);
    assertThat(GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH.getMaximum()).isNull();
  }

  /**
   * The entry point every administrative writer goes through ({@code ALTER DATABASE}, {@code set database setting},
   * {@code set server setting}), and the process-wide writer.
   */
  @Test
  void theSharedWritersRefuseOutOfRangeValues() {
    assertThatThrownBy(() -> GlobalConfiguration.TX_WAL_FILES.coerceFromAdminCommand("2147483647"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Maximum is " + TransactionManager.MAX_WAL_FILES);
    assertThatThrownBy(() -> GlobalConfiguration.TYPE_DEFAULT_BUCKETS.coerceFromAdminCommand("33"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Maximum is " + TypeBuilder.MAX_BUCKETS);
    assertThatThrownBy(() -> GlobalConfiguration.TYPE_DEFAULT_BUCKETS.coerceFromAdminCommand("0"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Minimum is 1");
    assertThatThrownBy(() -> GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH.coerceFromAdminCommand("0"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Minimum is 1");
    assertThat(GlobalConfiguration.TX_WAL_FILES.coerceFromAdminCommand("1024")).isEqualTo(1024);
    assertThat(GlobalConfiguration.TX_WAL_FILES.coerceFromAdminCommand("0")).isEqualTo(0);

    final Object before = GlobalConfiguration.TYPE_DEFAULT_BUCKETS.getValue();
    assertThatThrownBy(() -> GlobalConfiguration.TYPE_DEFAULT_BUCKETS.setValue(64)).isInstanceOf(IllegalArgumentException.class);
    assertThat(GlobalConfiguration.TYPE_DEFAULT_BUCKETS.getValueAsInteger()).isEqualTo(before);
  }

  @Test
  void outOfRangeValuesAreRefusedAndNotStored() {
    final String path = dir.resolve("db").toString();
    try (final DatabaseFactory factory = new DatabaseFactory(path)) {
      try (final Database db = factory.create()) {
        refused(db, GlobalConfiguration.TYPE_DEFAULT_BUCKETS, "0", "-1", "33", "2147483647", "-2147483648");
        refused(db, GlobalConfiguration.TX_WAL_FILES, "1025", "2147483647");
        refused(db, GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH, "0", "-1", "-2147483648");
        refused(db, GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH, "0", "-1", "-2147483648");

        assertDefaults(db);
      }

      // nothing refused reached configuration.json
      final Database db = factory.open();
      try {
        assertDefaults(db);
        db.command("sql", "CREATE VERTEX TYPE A").close();
        db.transaction(() -> db.command("sql", "INSERT INTO A SET k = (1 + 1)").close());
        try (final ResultSet rs = db.query("opencypher", "MATCH (a:A) RETURN a.k AS k")) {
          assertThat(rs.next().<Integer>getProperty("k")).isEqualTo(2);
        }
      } finally {
        db.drop();
      }
    }
  }

  @Test
  void theEdgesOfTheRangeAreAccepted() {
    try (final DatabaseFactory factory = new DatabaseFactory(dir.resolve("db2").toString())) {
      final Database db = factory.create();
      try {
        acceptedAll(db);
      } finally {
        db.drop();
      }
    }
  }

  private static void acceptedAll(final Database db) {
    accepted(db, GlobalConfiguration.TYPE_DEFAULT_BUCKETS, 32);
    accepted(db, GlobalConfiguration.TYPE_DEFAULT_BUCKETS, 1);

    // 0 and the negative values keep their documented meaning: as many files as there are cores
    accepted(db, GlobalConfiguration.TX_WAL_FILES, 0);
    accepted(db, GlobalConfiguration.TX_WAL_FILES, -1);
    accepted(db, GlobalConfiguration.TX_WAL_FILES, 1024);

    accepted(db, GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH, 1);
    accepted(db, GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH, 200);
    accepted(db, GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH, 1);
    accepted(db, GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH, 200);
  }

  /**
   * A database whose configuration.json already holds an out-of-range value (written before this fix, or by hand) opens with the
   * defaults instead: the file is read through the same check, which reports the value and keeps the default. A stored
   * txWalFiles of 2147483647 made every open fail with an OutOfMemoryError.
   */
  @Test
  void aDatabaseWhoseConfigurationFileHoldsOutOfRangeValuesOpensWithTheDefaults() throws IOException {
    final String path = dir.resolve("db3").toString();
    try (final DatabaseFactory factory = new DatabaseFactory(path)) {
      factory.create().close();

      final JSONObject settings = new JSONObject()//
          .put("txWalFiles", Integer.MAX_VALUE)//
          .put("typeDefaultBuckets", 0)//
          .put("sql.maxExpressionDepth", 0)//
          .put("cypher.maxExpressionDepth", 0);
      Files.writeString(Path.of(path, LocalDatabase.CONFIGURATION_FILE_NAME), new JSONObject().put("configuration", settings).toString(),
          StandardCharsets.UTF_8);

      final Database db = factory.open();
      try {
        assertDefaults(db);
        assertThat(db.getConfiguration().getValueAsInteger(GlobalConfiguration.TX_WAL_FILES)).isEqualTo(
            GlobalConfiguration.TX_WAL_FILES.getDefValue());

        db.command("sql", "CREATE VERTEX TYPE V2").close();
        assertThat(db.getSchema().getType("V2").getBuckets(false)).hasSize(1);
        db.transaction(() -> db.command("sql", "INSERT INTO V2 SET k = (1 + 1)").close());
        try (final ResultSet rs = db.query("opencypher", "MATCH (v:V2) WHERE (v.k = 2) RETURN count(v) AS c")) {
          assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
        }
      } finally {
        db.drop();
      }
    }
  }

  private static void assertDefaults(final Database db) {
    final ContextConfiguration configuration = db.getConfiguration();
    assertThat(configuration.getValueAsInteger(GlobalConfiguration.TYPE_DEFAULT_BUCKETS)).isEqualTo(1);
    assertThat(configuration.getValueAsInteger(GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH)).isEqualTo(200);
    assertThat(configuration.getValueAsInteger(GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH)).isEqualTo(200);
    assertThat(configuration.getValueAsInteger(GlobalConfiguration.TX_WAL_FILES)).isLessThanOrEqualTo(TransactionManager.MAX_WAL_FILES);
  }

  private static void accepted(final Database db, final GlobalConfiguration setting, final int value) {
    db.command("sql", "ALTER DATABASE `" + setting.getKey() + "` " + value).close();
    assertThat(db.getConfiguration().getValueAsInteger(setting)).as("%s = %s", setting.getKey(), value).isEqualTo(value);
  }

  private static void refused(final Database db, final GlobalConfiguration setting, final String... values) {
    for (final String value : values)
      assertThatThrownBy(() -> db.command("sql", "ALTER DATABASE `" + setting.getKey() + "` " + value).close())
          .as("%s = %s", setting.getKey(), value).hasMessageContaining(setting.getKey()).hasMessageContaining("is not valid");
  }
}
