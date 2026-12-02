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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Database settings whose value is a count or a size the engine loops over or allocates for are refused out of range by the
 * administrative writers (ALTER DATABASE, and so {@code set database setting}) before they are stored: a stored value past the
 * range left types without buckets, types that cannot be created, SQL statements that cannot be parsed, or a database that
 * could not be opened again.
 */
class GlobalConfigurationRangeTest {
  @TempDir
  Path dir;

  @Test
  void outOfRangeValuesAreRefusedAndNotStored() {
    try (final DatabaseFactory factory = new DatabaseFactory(dir.resolve("db").toString()); final Database db = factory.create()) {
      refused(db, GlobalConfiguration.TYPE_DEFAULT_BUCKETS, "0", "-1", "33", "2147483647", "-2147483648");
      refused(db, GlobalConfiguration.TX_WAL_FILES, "1025", "2147483647");
      refused(db, GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH, "0", "-1", "-2147483648");

      assertThat(db.getConfiguration().getValueAsInteger(GlobalConfiguration.TYPE_DEFAULT_BUCKETS)).isEqualTo(1);
      assertThat(db.getConfiguration().getValueAsInteger(GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH)).isEqualTo(200);
    }
  }

  @Test
  void theEdgesOfTheRangeAreAccepted() {
    try (final DatabaseFactory factory = new DatabaseFactory(dir.resolve("db2").toString()); final Database db = factory.create()) {
      db.command("sql", "ALTER DATABASE `arcadedb.typeDefaultBuckets` 32").close();
      assertThat(db.getConfiguration().getValueAsInteger(GlobalConfiguration.TYPE_DEFAULT_BUCKETS)).isEqualTo(32);
      db.command("sql", "ALTER DATABASE `arcadedb.typeDefaultBuckets` 1").close();
      assertThat(db.getConfiguration().getValueAsInteger(GlobalConfiguration.TYPE_DEFAULT_BUCKETS)).isEqualTo(1);

      // 0 and the negative values keep their documented meaning: as many files as there are cores
      db.command("sql", "ALTER DATABASE `arcadedb.txWalFiles` 0").close();
      db.command("sql", "ALTER DATABASE `arcadedb.txWalFiles` -1").close();
      db.command("sql", "ALTER DATABASE `arcadedb.txWalFiles` 1024").close();
      db.command("sql", "ALTER DATABASE `arcadedb.sql.maxExpressionDepth` 1").close();
      db.command("sql", "ALTER DATABASE `arcadedb.sql.maxExpressionDepth` 200").close();
      assertThat(db.getConfiguration().getValueAsInteger(GlobalConfiguration.SQL_MAX_EXPRESSION_DEPTH)).isEqualTo(200);
    }
  }

  private static void refused(final Database db, final GlobalConfiguration setting, final String... values) {
    for (final String value : values)
      assertThatThrownBy(() -> db.command("sql", "ALTER DATABASE `" + setting.getKey() + "` " + value).close())
          .as("%s = %s", setting.getKey(), value).hasMessageContaining(setting.getKey());
  }
}
