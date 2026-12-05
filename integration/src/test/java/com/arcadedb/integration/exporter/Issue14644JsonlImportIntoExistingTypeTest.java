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
import com.arcadedb.integration.TestHelper;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14644: a JSONL import into a database that already has one of the exported types is refused, but it made the types before
 * that one first, and a schema change is not part of the transaction the refusal rolls back. The refused import must leave the
 * schema as it was, so the same import can run again once the database is fixed.
 */
class Issue14644JsonlImportIntoExistingTypeTest {
  private static final String SOURCE_PATH = "target/databases/issue14644-source";
  private static final String TARGET_PATH = "target/databases/issue14644-target";
  private static final String FILE        = "issue14644.jsonl.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File("exports/" + FILE).delete();
  }

  @Test
  void aRefusedImportLeavesNoTypeBehind() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE A");
      source.command("sql", "CREATE DOCUMENT TYPE B");
      source.command("sql", "CREATE DOCUMENT TYPE C");
      source.command("sql", "INSERT INTO C SET x = 1");
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    final String file = new File("exports/" + FILE).getAbsolutePath();
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.command("sql", "CREATE DOCUMENT TYPE C");

      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + file)).hasStackTraceContaining("'C'");
      assertThat(target.getSchema().getTypes().stream().map(DocumentType::getName).toList()).containsExactly("C");

      // once the database is fixed, the same import runs
      target.command("sql", "DROP TYPE C");
      target.command("sql", "IMPORT DATABASE file://" + file);
      assertThat(target.getSchema().existsType("A")).isTrue();
      assertThat(target.getSchema().existsType("B")).isTrue();
      assertThat(target.countType("C", false)).isEqualTo(1L);
    }
  }
}
