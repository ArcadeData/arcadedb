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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code ORDER BY} together with {@code UNWIND}. An ORDER BY key that is not a projected column was never computed, so the sort read
 * it as null on every row and the rows came back in scan order (a LIMIT kept the wrong ones). A key that reads the unwound value or
 * an alias only the projected row holds must keep being evaluated on the unwound row.
 */
class UnwindOrderByTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.transaction(() -> database.command("sql", "INSERT INTO P CONTENT [{\"k\":1,\"v\":30,\"l\":[\"a\",\"z\"]},"
        + "{\"k\":2,\"v\":10,\"l\":[\"b\"]},{\"k\":3,\"v\":20,\"l\":[\"c\"]},{\"k\":4,\"v\":40,\"l\":[\"d\"]}]"));
  }

  // Regression: #14720
  @Test
  void unprojectedKeySortsTheUnwoundRows() {
    assertThat(rows("SELECT k, l FROM P ORDER BY v, l UNWIND l")).containsExactly("2:b", "3:c", "1:a", "1:z", "4:d");
    assertThat(rows("SELECT k, l FROM P ORDER BY v DESC, l UNWIND l")).containsExactly("4:d", "1:a", "1:z", "3:c", "2:b");
    assertThat(rows("SELECT k, l FROM P ORDER BY v, l UNWIND l LIMIT 2")).containsExactly("2:b", "3:c");
    assertThat(rows("SELECT k, l FROM P ORDER BY v, l UNWIND l SKIP 2 LIMIT 2")).containsExactly("1:a", "1:z");
    assertThat(rows("SELECT k, l FROM P ORDER BY v * -1, l UNWIND l")).containsExactly("4:d", "1:a", "1:z", "3:c", "2:b");
    // a key on a projected column and one that is not, in one ORDER BY
    assertThat(rows("SELECT k, l FROM P ORDER BY l DESC, v UNWIND l")).containsExactly("1:z", "4:d", "3:c", "2:b", "1:a");
  }

  // Regression: #14720
  @Test
  void generatedColumnDoesNotLeakIntoTheRows() {
    assertThat(names("SELECT k, l FROM P ORDER BY v, l UNWIND l")).containsExactly("k", "l");
    assertThat(names("SELECT k, l FROM P ORDER BY v UNWIND l LIMIT 1")).containsExactly("k", "l");
    assertThat(names("SELECT k FROM P ORDER BY v UNWIND l AS x")).containsExactly("k", "x");
    assertThat(names("SELECT k, l FROM P GROUP BY k, l ORDER BY max(v), l UNWIND l")).containsExactly("k", "l");
  }

  // Regression: #14720
  @Test
  void unwindAliasIsKeptWhenTheKeyIsNotProjected() {
    assertThat(column("SELECT k FROM P ORDER BY v, x UNWIND l AS x", "x")).containsExactly("b", "c", "a", "z", "d");
  }

  // Regression: #14720
  @Test
  void aggregateKeyUnderGroupBySortsTheUnwoundRows() {
    assertThat(rows("SELECT k, l FROM P GROUP BY k, l ORDER BY max(v), l UNWIND l")).containsExactly("2:b", "3:c", "1:a", "1:z", "4:d");
    assertThat(rows("SELECT k, l FROM P GROUP BY k, l ORDER BY max(v) DESC, l UNWIND l LIMIT 2")).containsExactly("4:d", "1:a");
  }

  // Regression: #14720
  @Test
  void keysReadOnTheUnwoundRowAreUnchanged() {
    // the unwound value itself
    assertThat(rows("SELECT k, l FROM P ORDER BY l DESC UNWIND l")).containsExactly("1:z", "4:d", "3:c", "2:b", "1:a");
    // the alias of UNWIND <operand> AS <alias>
    assertThat(column("SELECT k FROM P ORDER BY x DESC UNWIND l AS x", "x")).containsExactly("z", "d", "c", "b", "a");
    // an alias the projection computes, which the record does not hold
    assertThat(column("SELECT v * 2 AS k2, l FROM P ORDER BY -k2 UNWIND l", "k2")).map(o -> ((Number) o).intValue())
        .containsExactly(80, 60, 60, 40, 20);
    // a projected column
    assertThat(rows("SELECT k, l FROM P ORDER BY -k, l UNWIND l")).containsExactly("4:d", "3:c", "2:b", "1:a", "1:z");
    assertThat(rows("SELECT k, l FROM P ORDER BY k DESC, l UNWIND l")).containsExactly("4:d", "3:c", "2:b", "1:a", "1:z");
    assertThat(rows("SELECT k, l FROM P ORDER BY @rid DESC UNWIND l")).containsExactly("4:d", "3:c", "2:b", "1:a", "1:z");
  }

  // Regression: #14720
  @Test
  void recordAttributeKeySortsTheUnwoundRows() {
    // the unwound row has no identity: the attribute is read off the record, before the unwind, like any other unprojected key
    assertThat(rows("SELECT k, l FROM P ORDER BY @rid DESC, l UNWIND l")).containsExactly("4:d", "3:c", "2:b", "1:a", "1:z");
    assertThat(rows("SELECT k, l FROM P ORDER BY @rid DESC, l UNWIND l LIMIT 2")).containsExactly("4:d", "3:c");
    assertThat(rows("SELECT k, l FROM P ORDER BY l, @rid DESC UNWIND l")).containsExactly("1:a", "2:b", "3:c", "4:d", "1:z");
    assertThat(names("SELECT k, l FROM P ORDER BY @rid DESC, l UNWIND l")).containsExactly("k", "l");
    // a projected attribute is still read off the row
    assertThat(rows("SELECT k, l, @rid FROM P ORDER BY @rid DESC, l UNWIND l")).containsExactly("4:d", "3:c", "2:b", "1:a", "1:z");
  }

  // Regression: #14720
  @Test
  void excludedFieldKeySortsTheUnwoundRows() {
    // an excluded field is still the record's field: it is computed before the unwind and stays excluded from the rows (#12453)
    assertThat(rows("SELECT *, !v FROM P ORDER BY v, l UNWIND l")).containsExactly("2:b", "3:c", "1:a", "1:z", "4:d");
    assertThat(names("SELECT *, !v FROM P ORDER BY v, l UNWIND l")).doesNotContain("v");
  }

  // Regression: #14720
  @Test
  void sameOrderAsWithoutUnwind() {
    final List<Object> plain = column("SELECT k FROM P ORDER BY v", "k");
    final List<Object> unwound = new ArrayList<>();
    for (final Object k : column("SELECT k, l FROM P ORDER BY v UNWIND l", "k"))
      if (unwound.isEmpty() || !unwound.getLast().equals(k))
        unwound.add(k);
    assertThat(unwound).isEqualTo(plain);
  }

  private List<String> rows(final String sql) {
    final List<String> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        out.add(row.<Number>getProperty("k").intValue() + ":" + row.getProperty("l"));
      }
    }
    return out;
  }

  private List<Object> column(final String sql, final String name) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        out.add(rs.next().getProperty(name));
    }
    return out;
  }

  private Set<String> names(final String sql) {
    final Set<String> out = new TreeSet<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        out.addAll(rs.next().getPropertyNames());
    }
    return out;
  }
}
