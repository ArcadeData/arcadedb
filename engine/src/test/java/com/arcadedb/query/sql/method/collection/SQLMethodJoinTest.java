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
package com.arcadedb.query.sql.method.collection;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.SQLMethod;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SQLMethodJoinTest {

    private SQLMethod method;

    @BeforeEach
    void setUp() {
        method = new SQLMethodJoin();
    }

    @Test
    void nullValue() {
        Object result = method.execute(null, null, null, null);
        assertThat(result).isNull();
    }

    @Test
    void joinEmptyList() {
        final Object result = method.execute(Collections.emptyList(), null, null, null);
        assertThat(result).isInstanceOf(String.class);
        assertThat(result).isEqualTo("");
    }

    @Test
    void joinAnInteger() {
        final Object result = method.execute(10, null, null, null);
        assertThat(result).isInstanceOf(String.class);
        assertThat(result).isEqualTo("10");
    }

    @Test
    void joinByDefaultSeparator() {
        final Object result = method.execute(List.of("first", "second"), null, null, null);
        assertThat(result).isInstanceOf(String.class);
        assertThat(result).isEqualTo("first,second");
    }

    @Test
    void joinByDefaultSeparatorWithNullParams() {
        Object result = method.execute(List.of("first", "second"), null, null, new Object[]{null});
        assertThat(result).isEqualTo("first,second");
    }

    @Test
    void joinByProvidedSeparator() {
        final Object result = method.execute(List.of("first", "second"), null, null, new String[]{";"});
        assertThat(result).isInstanceOf(String.class);
        assertThat(result).isEqualTo("first;second");
    }

    @Test
    void joinAnArrayReceiver() {
        // Issue #7027: what split() used to answer, and what a JSON array parameter still arrives as
        assertThat(method.execute(new String[] { "first", "second" }, null, null, new Object[] { "-" })).isEqualTo("first-second");
        assertThat(method.execute(new int[] { 3, 1, 2 }, null, null, new Object[] { "-" })).isEqualTo("3-1-2");
    }

    @Test
    void joinASetHonoursTheSeparator() {
        // Issue #7027: a Set receiver used to come back as the set's own toString(), separator ignored
        final Object result = method.execute(new LinkedHashSet<>(List.of("first", "second")), null, null, new Object[] { "-" });
        assertThat(result).isEqualTo("first-second");
    }

    @Test
    void joinAnIterableReceiver() {
        final Iterable<String> iterable = () -> List.of("a", "b").iterator();
        assertThat(method.execute(iterable, null, null, new Object[] { "|" })).isEqualTo("a|b");
    }

    @Test
    void joinAnIteratorReceiver() {
        assertThat(method.execute(List.of("a", "b").iterator(), null, null, new Object[] { "|" })).isEqualTo("a|b");
    }

  /**
   * Regression test for #12083: {@code join()} without a separator was refused at parse time ("expects 1 argument but
   * got 0") although the documented default separator is {@code ','}.
   */
  @Nested
  class DefaultSeparator extends TestHelper {

    // Regression: #12083
    @Test
    void listWithoutSeparatorUsesComma() {
      assertThat(single("SELECT [1,2,3].join() AS r")).isEqualTo("1,2,3");
    }

    // Regression: #12083
    @Test
    void arrayWithoutSeparatorUsesComma() {
      assertThat(single("SELECT 'a,b,c'.split(',').join() AS r")).isEqualTo("a,b,c");
    }

    // Regression: #12083
    @Test
    void scalarReceiverWithoutSeparator() {
      assertThat(single("SELECT 'abc'.join() AS r")).isEqualTo("abc");
    }

    // Regression: #12083
    @Test
    void nullReceiverWithoutSeparator() {
      assertThat(single("SELECT null.join() AS r")).isNull();
    }

    // Regression: #12083
    @Test
    void explicitSeparatorUnchanged() {
      assertThat(single("SELECT [1,2,3].join(',') AS r")).isEqualTo("1,2,3");
      assertThat(single("SELECT [1,2,3].join('|') AS r")).isEqualTo("1|2|3");
    }

    // Regression: #12083
    @Test
    void nullSeparatorFallsBackToComma() {
      assertThat(single("SELECT [1,2,3].join(null) AS r")).isEqualTo("1,2,3");
    }

    // Regression: #12083
    @Test
    void twoArgumentsStillRefused() {
      assertThatThrownBy(() -> single("SELECT [1,2,3].join(',', '|') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("join");
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("sql", query)) {
        return rs.next().getProperty("r");
      }
    }
  }
}
