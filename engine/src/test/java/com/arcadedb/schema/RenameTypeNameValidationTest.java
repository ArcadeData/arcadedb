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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Renaming a type follows the rules of CREATE TYPE for a name: not empty, no ',' and a name its buckets can carry. A refused name changes nothing.
 */
class RenameTypeNameValidationTest extends TestHelper {

  private DocumentType createPopulatedType() {
    final DocumentType type = database.getSchema().createVertexType("Source");
    database.transaction(() -> database.newVertex("Source").set("id", 1).save());
    return type;
  }

  private void assertUntouched() {
    assertThat(database.getSchema().existsType("Source")).isTrue();
    assertThat(database.getSchema().getType("Source").getBuckets(false)).extracting(b -> b.getName()).containsExactly("Source_0");
    assertThat(database.countType("Source", false)).isEqualTo(1);
    assertThat(database.getSchema().getTypes()).hasSize(1);
  }

  @Test
  void emptyNameIsRefused() {
    final DocumentType type = createPopulatedType();
    assertThatThrownBy(() -> type.rename("")).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Missing type");
    assertUntouched();
  }

  @Test
  void commaInTheNameIsRefusedAsCreateTypeDoes() {
    final DocumentType type = createPopulatedType();
    assertThatThrownBy(() -> database.getSchema().createVertexType("a,b")).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("non valid characters");
    assertThatThrownBy(() -> type.rename("a,b")).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("non valid characters");
    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE Source NAME `a,b`")).hasMessageContaining("non valid characters");
    assertUntouched();
  }

  @Test
  void nameThatNoBucketFileCanCarryIsRefusedAsCreateTypeDoes() {
    final DocumentType type = createPopulatedType();
    assertThatThrownBy(() -> database.getSchema().createVertexType("a*b")).isInstanceOf(SchemaException.class)
        .hasMessageContaining("cannot contain '*'");
    assertThatThrownBy(() -> type.rename("a*b")).isInstanceOf(SchemaException.class).hasMessageContaining("cannot contain '*'");
    assertUntouched();
  }

  @Test
  void validNamesStillRename() {
    createPopulatedType();
    database.command("sql", "ALTER TYPE Source NAME `a-b c`").close();
    assertThat(database.getSchema().existsType("a-b c")).isTrue();
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM `a-b c`")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
    }
  }
}
