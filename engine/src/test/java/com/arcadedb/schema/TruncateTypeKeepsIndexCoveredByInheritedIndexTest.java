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
import com.arcadedb.index.TypeIndex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code TRUNCATE TYPE} drops the indexes of the type, deletes the records and builds the indexes again. An index of the type that an
 * index of its super type covers as well (the type had it before it was linked to the super type) is refused by the create path once it
 * is dropped, so the statement failed after every record was deleted and the index was gone for good. Such an index is left in place.
 */
class TruncateTypeKeepsIndexCoveredByInheritedIndexTest extends TestHelper {

  private void createHierarchy(final String baseIndex, final String subIndex) {
    database.command("sql", "CREATE DOCUMENT TYPE Base").close();
    database.command("sql", "CREATE PROPERTY Base.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Base (k) " + baseIndex).close();
    database.command("sql", "CREATE DOCUMENT TYPE Sub").close();
    database.command("sql", "CREATE PROPERTY Sub.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Sub (k) " + subIndex).close();
    database.command("sql", "ALTER TYPE Sub SUPERTYPE +Base").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Base SET k = 1").close();
      database.command("sql", "INSERT INTO Sub SET k = 2").close();
      database.command("sql", "INSERT INTO Sub SET k = 3").close();
    });
  }

  private List<String> indexes() {
    final List<String> names = new ArrayList<>();
    for (final String type : new String[] { "Base", "Sub" })
      for (final TypeIndex index : database.getSchema().getType(type).getAllIndexes(false))
        names.add(index.getName() + (index.isUnique() ? " UNIQUE" : " NOTUNIQUE"));
    return names;
  }

  @Test
  void anIndexAnInheritedEquivalentIndexCoversSurvivesTheTruncate() {
    createHierarchy("UNIQUE", "NOTUNIQUE");
    final List<String> before = indexes();

    database.command("sql", "TRUNCATE TYPE Sub UNSAFE").close();

    assertThat(database.countType("Sub", false)).isZero();
    assertThat(database.countType("Base", false)).isEqualTo(1);
    assertThat(indexes()).isEqualTo(before);

    reopenDatabase();
    assertThat(indexes()).isEqualTo(before);
  }

  @Test
  void anIndexWhoseDefinitionDiffersFromTheInheritedOneSurvivesTheTruncate() {
    createHierarchy("NOTUNIQUE", "UNIQUE");
    final List<String> before = indexes();

    database.command("sql", "TRUNCATE TYPE Sub UNSAFE").close();

    assertThat(database.countType("Sub", false)).isZero();
    assertThat(indexes()).isEqualTo(before);
  }

  @Test
  void theIndexesAreMaintainedByTheTruncateThatKeptThem() {
    createHierarchy("UNIQUE", "NOTUNIQUE");

    database.command("sql", "TRUNCATE TYPE Sub UNSAFE").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Sub SET k = 2").close();
    });

    // the key was freed by the truncate: the unique index of the super type holds it once, for the new record
    assertThat(database.query("sql", "SELECT FROM Base WHERE k = 2").stream().count()).isEqualTo(1);
    assertThat(database.query("sql", "SELECT FROM Base WHERE k = 3").stream().count()).isZero();
  }

  @Test
  void aTruncateOfATypeWhoseIndexesNothingCoversStillDropsAndRebuildsThem() {
    database.command("sql", "CREATE DOCUMENT TYPE Plain").close();
    database.command("sql", "CREATE PROPERTY Plain.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Plain (k) UNIQUE").close();
    database.transaction(() -> database.command("sql", "INSERT INTO Plain SET k = 1").close());

    database.command("sql", "TRUNCATE TYPE Plain UNSAFE").close();

    assertThat(database.countType("Plain", false)).isZero();
    assertThat(database.getSchema().getType("Plain").getAllIndexes(false)).hasSize(1);
    assertThat(database.getSchema().getType("Plain").getAllIndexes(false).iterator().next().isUnique()).isTrue();
  }
}
