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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.function.coll;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * coll.indexOf and apoc.coll.indexOf. Issue #13814: {@code apoc.coll.indexOf} answers -1 for a null value, and for a null list, as
 * APOC does: a value that is not in the list. ArcadeDB's own {@code coll.indexOf} keeps answering null for them (issue #3445).
 */
class CollIndexOfTest extends TestHelper {

  @Test
  void apocAnswersMinusOneForANullValue() {
    assertThat(value("RETURN apoc.coll.indexOf([1, 2, 3], null) AS v")).isEqualTo(-1L);
    assertThat(value("RETURN apoc.coll.indexOf([null], null) AS v")).isEqualTo(-1L);
  }

  @Test
  void apocAnswersMinusOneForANullList() {
    assertThat(value("RETURN apoc.coll.indexOf(null, 'a') AS v")).isEqualTo(-1L);
  }

  @Test
  void apocStillFindsAValue() {
    assertThat(value("RETURN apoc.coll.indexOf([1, 2], 2) AS v")).isEqualTo(1L);
    assertThat(value("RETURN apoc.coll.indexOf([1, 2], 9) AS v")).isEqualTo(-1L);
  }

  @Test
  void theOwnNamespaceKeepsItsNull() {
    assertThat(value("RETURN coll.indexOf(['a'], null) AS v")).isNull();
    assertThat(value("RETURN coll.indexOf(null, 'a') AS v")).isNull();
    assertThat(value("RETURN coll.indexOf([1, 2], 2) AS v")).isEqualTo(1L);
  }

  @Test
  void sqlReachesTheApocAnswerToo() {
    assertThat(value("sql", "SELECT apoc.coll.indexOf([1, 2, 3], null) AS v")).isEqualTo(-1L);
    assertThat(value("sql", "SELECT apoc.coll.indexOf([1, 2, 3], 3) AS v")).isEqualTo(2L);
  }

  private Object value(final String query) {
    return value("opencypher", query);
  }

  private Object value(final String language, final String query) {
    try (final ResultSet rs = database.query(language, query)) {
      final Object value = rs.next().getProperty("v");
      return value instanceof Number n ? (Object) n.longValue() : value;
    }
  }
}
