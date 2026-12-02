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
package com.arcadedb.integration.exporter;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14642: a JSONL import created each property with its DEFAULT before it loaded the records, so each record the export held
 * without the property got the default, and a {@code sysdate()} default stored the time of the import. The records must come back as
 * they were exported, and the defaults must still apply to the records written after the import.
 */
class Issue14642JsonlImportDefaultsTest {
  private static final String SOURCE_PATH = "target/databases/issue14642-source";
  private static final String TARGET_PATH = "target/databases/issue14642-target";
  private static final String FILE        = "issue14642.jsonl.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File("exports/" + FILE).delete();
  }

  @Test
  void aRecordWithoutTheDefaultedPropertyComesBackWithoutIt() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Doc");
      source.command("sql", "INSERT INTO Doc SET k = 1");
      source.command("sql", "CREATE PROPERTY Doc.status STRING (DEFAULT 'new')");
      source.command("sql", "CREATE PROPERTY Doc.created DATETIME (DEFAULT sysdate())");
      source.command("sql", "INSERT INTO Doc SET k = 2, status = 'done'");
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath());

      final Document before = first(target, "SELECT FROM Doc WHERE k = 1");
      assertThat(before.has("status")).isFalse();
      assertThat(before.has("created")).isFalse();

      final Document after = first(target, "SELECT FROM Doc WHERE k = 2");
      assertThat(after.getString("status")).isEqualTo("done");
      assertThat(after.has("created")).isTrue();

      // the defaults are part of the restored schema, for the records written from now on
      target.command("sql", "INSERT INTO Doc SET k = 3");
      final Document inserted = first(target, "SELECT FROM Doc WHERE k = 3");
      assertThat(inserted.getString("status")).isEqualTo("new");
      assertThat(inserted.has("created")).isTrue();
    }
  }

  private static Document first(final Database database, final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return rs.next().getElement().get();
    }
  }
}
