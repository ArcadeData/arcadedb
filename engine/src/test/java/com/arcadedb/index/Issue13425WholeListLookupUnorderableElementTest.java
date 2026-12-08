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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13425: a whole-value LIST index compared a lookup list with the stored lists element by element, and an element pair
 * the comparison cannot order (a date against a non-date string) threw, while the scan answers no rows.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class Issue13425WholeListLookupUnorderableElementTest extends TestHelper {

  @Test
  void sqlLookupListWithUnorderableElementAnswersNoRowAsTheScan() {
    database.command("sql", "CREATE VERTEX TYPE S");
    database.command("sql", "CREATE PROPERTY S.tags LIST OF STRING");
    database.transaction(() -> database.command("sql", "INSERT INTO S SET tags = ['s']"));

    final String query = "SELECT FROM S WHERE tags = [date('2020-01-01', 'yyyy-MM-dd')]";
    assertThat(count("sql", query)).isEqualTo(0);

    database.command("sql", "CREATE INDEX ON S (tags) NOTUNIQUE");
    assertThat(count("sql", query)).isEqualTo(0);
  }

  @Test
  void untypedListIndexHoldsListsWhoseElementsCannotBeOrderedAgainstEachOther() {
    database.command("sql", "CREATE VERTEX TYPE S");
    database.command("sql", "CREATE PROPERTY S.tags LIST");
    database.command("sql", "CREATE INDEX ON S (tags) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO S SET tags = ['s']");
      database.command("sql", "INSERT INTO S SET tags = [date('2020-01-01', 'yyyy-MM-dd')]");
      database.command("sql", "INSERT INTO S SET tags = ['t']");
    });

    assertThat(count("sql", "SELECT FROM S WHERE tags = [date('2020-01-01', 'yyyy-MM-dd')]")).isEqualTo(1);
    assertThat(count("sql", "SELECT FROM S WHERE tags = ['s']")).isEqualTo(1);
    assertThat(count("sql", "SELECT FROM S WHERE tags = [date('2021-01-01', 'yyyy-MM-dd')]")).isEqualTo(0);
  }

  @Test
  void cypherLookupListWithUnorderableElementAnswersNoRowAsTheScan() {
    database.command("sql", "CREATE VERTEX TYPE S");
    database.command("sql", "CREATE PROPERTY S.tags LIST OF STRING");
    database.transaction(() -> database.command("sql", "INSERT INTO S SET tags = ['s']"));

    final String query = "MATCH (n:S) WHERE n.tags = [date('2020-01-01')] RETURN n";
    assertThat(count("opencypher", query)).isEqualTo(0);

    database.command("sql", "CREATE INDEX ON S (tags) NOTUNIQUE");
    assertThat(count("opencypher", query)).isEqualTo(0);
  }

  private long count(final String language, final String query) {
    try (final ResultSet rs = database.query(language, query)) {
      return rs.stream().count();
    }
  }
}
