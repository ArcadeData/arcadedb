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
import com.arcadedb.exception.CommandSQLParsingException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The grammar accepts {@code CREATE INDEX `name` <index type>} without an ON clause (the legacy OrientDB shape, which the parser
 * tests pin), but the statement names neither the type nor the properties: executing it ended in a NullPointerException.
 */
class CreateIndexWithoutOnClauseTest extends TestHelper {

  @Test
  void aStatementWithoutAnOnClauseIsRefusedWithAParsingError() {
    database.getSchema().createDocumentType("Person").createProperty("age", Integer.class);
    final int indexesBefore = database.getSchema().getIndexes().length;

    for (final String sql : new String[] { "CREATE INDEX `Person.age` NOTUNIQUE", "CREATE INDEX `idx` UNIQUE", "CREATE INDEX `id` IF NOT EXISTS FULL_TEXT",
        "CREATE INDEX `Person.age` UNIQUE ENGINE LSM" })
      assertThatThrownBy(() -> database.command("sql", sql).close()).as(sql).isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("ON clause");

    assertThat(database.getSchema().getIndexes()).hasSize(indexesBefore);
  }

  @Test
  void theStatementWithAnOnClauseStillCreatesTheIndex() {
    database.getSchema().createDocumentType("Person").createProperty("age", Integer.class);

    database.command("sql", "CREATE INDEX ON Person (age) NOTUNIQUE").close();

    assertThat(database.getSchema().existsIndex("Person[age]")).isTrue();
  }
}
