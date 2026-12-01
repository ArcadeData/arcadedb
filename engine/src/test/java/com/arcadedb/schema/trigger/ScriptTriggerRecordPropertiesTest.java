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
package com.arcadedb.schema.trigger;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The trigger documentation reads and writes the properties of the record as members of the script object: {@code record.email},
 * {@code record.role = "user"}, {@code record["@rid"]}. A JavaScript trigger saw {@code undefined} for all of them and its assignments
 * were silently dropped, so the documented validation trigger rejected every record (or none) and the documented defaults were never set.
 */
class ScriptTriggerRecordPropertiesTest extends TestHelper {
  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE User").close();
    database.command("sql", "CREATE DOCUMENT TYPE Audit").close();
  }

  private void insert(final String sql) {
    database.transaction(() -> database.command("sql", sql).close());
  }

  private Object scalar(final String sql, final String property) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty(property);
    }
  }

  @Test
  void aValidationTriggerFromTheDocumentationSeesTheProperties() {
    database.command("sql", "CREATE TRIGGER validate_email BEFORE CREATE ON TYPE User EXECUTE JAVASCRIPT "
        + "'if (!record.email || !record.email.includes(\"@\")) { throw new Error(\"Invalid email address\"); }'").close();

    insert("INSERT INTO User SET email = 'a@b.c'");
    final Throwable refused = catchThrowable(() -> insert("INSERT INTO User SET email = 'nope'"));

    assertThat(refused).hasMessageContaining("Invalid email address");
    assertThat(database.countType("User", false)).isEqualTo(1);
  }

  @Test
  void aBeforeCreateTriggerCanSetDefaultsByAssignment() {
    database.command("sql", "CREATE TRIGGER set_defaults BEFORE CREATE ON TYPE User EXECUTE JAVASCRIPT "
        + "'record.createdAt = new Date(); if (!record.role) { record.role = \"user\"; } record.level = 3;'").close();

    insert("INSERT INTO User SET name = 'a'");
    insert("INSERT INTO User SET name = 'b', role = 'admin'");

    assertThat(scalar("SELECT role FROM User WHERE name = 'a'", "role")).isEqualTo("user");
    assertThat(scalar("SELECT role FROM User WHERE name = 'b'", "role")).isEqualTo("admin");
    assertThat(scalar("SELECT level FROM User WHERE name = 'a'", "level")).isEqualTo(3);
    assertThat(scalar("SELECT createdAt FROM User WHERE name = 'a'", "createdAt")).isNotNull();
  }

  @Test
  void bracketAccessAttributesAndMethodsOfTheRecordApiWork() {
    database.command("sql", "CREATE TRIGGER audit AFTER CREATE ON TYPE User EXECUTE JAVASCRIPT "
        + "'database.command(\"sql\", \"INSERT INTO Audit SET a = ?, b = ?, c = ?, d = ?, e = ?\", "
        + "record[\"name\"], record.get(\"name\"), record[\"@rid\"].toString(), record[\"@type\"], String(record.missing))'").close();

    insert("INSERT INTO User SET name = 'n'");

    assertThat(scalar("SELECT a FROM Audit", "a")).isEqualTo("n");
    assertThat(scalar("SELECT b FROM Audit", "b")).isEqualTo("n");
    assertThat((String) scalar("SELECT c FROM Audit", "c")).startsWith("#");
    assertThat(scalar("SELECT d FROM Audit", "d")).isEqualTo("User");
    assertThat(scalar("SELECT e FROM Audit", "e")).isEqualTo("undefined");
  }
}
