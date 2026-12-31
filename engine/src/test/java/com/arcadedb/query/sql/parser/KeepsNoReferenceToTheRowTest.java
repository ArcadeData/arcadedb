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
package com.arcadedb.query.sql.parser;

import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16310: a scan uses the memory of a rejected record again only when the condition keeps nothing of it. A wrong "yes" is the
 * content of another record in the hands of whoever kept it, so anything but a comparison of properties with constants says no.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class KeepsNoReferenceToTheRowTest {
  @ParameterizedTest
  @ValueSource(strings = { "a = 1", "a < 1", "a >= :p", "a <> ?", "a like 'x%'", "a = b", "a between 1 and 5", "a is null", "a is not null",
      "a = 1 and b > 2", "a = 1 or (b > 2 and c < 3)", "not (a = 1)", "(a = 1)", "@rid = #1:1" })
  void aComparisonWithConstantsKeepsNothing(final String condition) {
    assertThat(where(condition).keepsNoReferenceToTheRow()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = { "a.toLowerCase() = 'x'", "abs(a) = 1", "`my.fun`(@this) = 1", "a = (select 1)", "a in (select b from T)", "$current.a = 1",
      "$parent.a = 1", "out('E').size() > 1", "a.b = 1", "a[0] = 1", "a + 1 > 2", "a between 1 and abs(b)", "a = 1 and abs(b) = 1",
      "a = 1 or abs(b) = 1", "not (abs(a) = 1)", "(abs(a) = 1)", "a contains (b = 1)", "a = $x" })
  void anythingElseMayKeepTheRow(final String condition) {
    assertThat(where(condition).keepsNoReferenceToTheRow()).isFalse();
  }

  private static WhereClause where(final String condition) {
    return ((SelectStatement) new SQLAntlrParser(null).parse("select from T where " + condition)).getWhereClause();
  }
}
