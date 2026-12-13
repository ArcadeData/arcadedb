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
package com.arcadedb.query.sql.method.string;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14647: {@code format()} on an empty list, an empty map or a collection of only nulls took the "collection of dates"
 * path and answered a list ({@code []} or {@code [null]}). Such a value holds no date, so it is formatted as text, as the
 * {@code format()} function formats it.
 */
class Issue14647FormatEmptyCollectionTest extends TestHelper {
  @Test
  void collectionWithNoDateIsFormattedAsText() {
    assertThat(value("SELECT [].format('%s') AS v")).isEqualTo("[]");
    assertThat(value("SELECT [null].format('%s') AS v")).isEqualTo("[null]");
    assertThat(value("SELECT {}.format('%s') AS v")).isEqualTo("{}");
    assertThat(value("SELECT {'k':null}.format('%s') AS v")).isEqualTo("{k=null}");
  }

  @Test
  void sameAnswerAsTheFunction() {
    assertThat(value("SELECT [].format('%s') AS v")).isEqualTo(value("SELECT format('%s', []) AS v"));
    assertThat(value("SELECT [null].format('%s') AS v")).isEqualTo(value("SELECT format('%s', [null]) AS v"));
    assertThat(value("SELECT {}.format('%s') AS v")).isEqualTo(value("SELECT format('%s', {}) AS v"));
  }

  @Test
  void collectionOfDatesIsStillFormattedElementByElement() {
    assertThat(value("SELECT [date('2024-01-02', 'yyyy-MM-dd')].format('yyyy/MM/dd') AS v")).isEqualTo(List.of("2024/01/02"));
    assertThat(value("SELECT [1].format('%s') AS v")).isEqualTo("[1]");
  }

  @Test
  void nullsBesideADateAreStillSkippedByTheDatePath() {
    assertThat(value("SELECT [date('2024-01-02', 'yyyy-MM-dd'), null].format('yyyy/MM/dd') AS v")).isEqualTo(
        Arrays.asList("2024/01/02", null));
    assertThat(value("SELECT {'k': date('2024-01-02', 'yyyy-MM-dd')}.format('yyyy/MM/dd') AS v")).isEqualTo(List.of("2024/01/02"));
  }

  @Test
  void collectionWithNoDateAndADatePatternAnswersWhatTheFunctionAnswers() {
    assertThat(value("SELECT [].format('yyyy-MM-dd') AS v")).isEqualTo("yyyy-MM-dd");
    assertThat(value("SELECT [].format('yyyy-MM-dd') AS v")).isEqualTo(value("SELECT format('yyyy-MM-dd', []) AS v"));
    assertThat(value("SELECT [null].format('yyyy-MM-dd') AS v")).isEqualTo(value("SELECT format('yyyy-MM-dd', [null]) AS v"));
  }

  private Object value(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty("v");
    }
  }
}
