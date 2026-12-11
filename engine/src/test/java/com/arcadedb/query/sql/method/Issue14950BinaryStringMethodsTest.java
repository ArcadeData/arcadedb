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
package com.arcadedb.query.sql.method;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14950: the SQL string methods, {@code +} and {@code concat()} read a BINARY ({@code byte[]}) or ARRAY_OF_* value with
 * its {@code toString()}, which is the JVM identity ({@code "[B@2c23e407"}): {@code b.length()} was 11 for 3 bytes,
 * {@code b.toUpperCase()} was {@code "[B@2C23E407"}, and {@code b.hash()} changed with every statement. They now read the value
 * as {@code asString()} does.
 */
class Issue14950BinaryStringMethodsTest extends TestHelper {
  private static final String   SHA256_ABC = "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD";
  private static final String[] METHODS    = { "toUpperCase()", "toLowerCase()", "trim()", "length()", "charAt(0)", "left(2)",
      "right(2)", "substring(0, 2)", "indexOf('b')", "lastIndexOf(',')", "append('!')", "prefix('>')", "replace('a', 'z')",
      "split(',')", "capitalize()", "normalize()", "trimPrefix('[')", "trimSuffix(']')", "format('%s')", "hash()" };

  @BeforeEach
  void createRecord() {
    database.command("sql", "CREATE DOCUMENT TYPE X");
    database.command("sql", "CREATE PROPERTY X.b BINARY");
    database.command("sql", "CREATE PROPERTY X.v ARRAY_OF_FLOATS");
    database.command("sql", "CREATE PROPERTY X.l ARRAY_OF_LONGS");
    database.command("sql", "CREATE PROPERTY X.n1 BINARY");
    database.command("sql", "CREATE PROPERTY X.n2 BINARY");
    database.transaction(() -> database.command("sql",
        "INSERT INTO X SET b = decode('YWJj', 'base64'), v = [1.5, 2.5], l = [1234567890123456, 2], n1 = decode('/w==', 'base64'),"
            + " n2 = decode('/g==', 'base64')"));
  }

  /** Every string method reads a stored BINARY, ARRAY_OF_FLOATS and ARRAY_OF_LONGS value as the text asString() gives. */
  @Test
  void everyStringMethodReadsTheValueAsAsStringDoes() {
    for (final String field : new String[] { "b", "v", "l" })
      for (final String method : METHODS) {
        final Result row = row("SELECT " + field + "." + method + " AS actual, " + field + ".asString()." + method + " AS expected FROM X");
        assertThat((Object) row.getProperty("actual")).as(field + "." + method).isEqualTo(row.getProperty("expected"));
      }
  }

  @Test
  void binaryReadsAsItsDecodedText() {
    final Result row = row("SELECT b.asString() AS s, b.toUpperCase() AS u, b.length() AS n, b.left(2) AS l2 FROM X");
    assertThat((Object) row.getProperty("s")).isEqualTo("abc");
    assertThat((Object) row.getProperty("u")).isEqualTo("ABC");
    assertThat((Object) row.getProperty("n")).isEqualTo(3);
    assertThat((Object) row.getProperty("l2")).isEqualTo("ab");
    assertThat(row("SELECT count(*) AS c FROM X WHERE b.toUpperCase() = 'ABC'").<Long>getProperty("c")).isEqualTo(1L);
  }

  @Test
  void arraysReadAsTheirElements() {
    final Result row = row("SELECT v.toUpperCase() AS fv, l.toUpperCase() AS fl, v.asString('MATLAB') AS m FROM X");
    assertThat((Object) row.getProperty("fv")).isEqualTo("[1.5, 2.5]");
    assertThat((Object) row.getProperty("fl")).isEqualTo("[1234567890123456, 2]");
    assertThat((Object) row.getProperty("m")).isEqualTo("[1.5 2.5]");
  }

  /** The digest of a BINARY value is stable across statements, and is the digest of its bytes. */
  @Test
  void hashOfBinaryIsTheDigestOfItsBytes() {
    assertThat(row("SELECT b.hash() AS h FROM X").<String>getProperty("h")).isEqualTo(SHA256_ABC);
    assertThat(row("SELECT b.hash() AS h FROM X").<String>getProperty("h")).isEqualTo(SHA256_ABC);
    assertThat(row("SELECT 'abc'.hash() AS h").<String>getProperty("h")).isEqualTo(SHA256_ABC);

    // 0xFF and 0xFE are not UTF-8: decoded, both are U+FFFD and would share a digest. Their bytes do not.
    final Result row = row("SELECT n1.hash() AS h1, n2.hash() AS h2 FROM X");
    assertThat(row.<String>getProperty("h1")).isNotEqualTo(row.<String>getProperty("h2"));
    assertThat(row.<String>getProperty("h1")).isEqualTo("A8100AE6AA1940D0B663BB31CD466142EBBDBD5187131B92D93818987832EB89");
  }

  @Test
  void concatenationReadsTheValueAsAsStringDoes() {
    final Result row = row("SELECT b + '' AS r1, '<' + b AS r2, 'x' + v AS r3, concat(b) AS r4, 'x'.append(b) AS r5,"
        + " 'x'.prefix(b) AS r6, format('%s|%d', b, 7) AS r7 FROM X");
    assertThat((Object) row.getProperty("r1")).isEqualTo("abc");
    assertThat((Object) row.getProperty("r2")).isEqualTo("<abc");
    assertThat((Object) row.getProperty("r3")).isEqualTo("x[1.5, 2.5]");
    assertThat((Object) row.getProperty("r4")).isEqualTo("abc");
    assertThat((Object) row.getProperty("r5")).isEqualTo("xabc");
    assertThat((Object) row.getProperty("r6")).isEqualTo("abcx");
    assertThat((Object) row.getProperty("r7")).isEqualTo("abc|7");
  }

  /** The text ARGUMENT of a string method is read as the receiver is: 'xabcx'.indexOf(b) searched for "[B@...". */
  @Test
  void textArgumentsReadTheValueAsAsStringDoes() {
    final Result row = row("SELECT 'xabcx'.indexOf(b) AS r1, 'xabcxabc'.lastIndexOf(b) AS r2, 'xabcx'.replace(b, '-') AS r3,"
        + " 'x-x'.replace('-', b) AS r4, '1abc2'.split(b) AS r5, 'abcx'.trimPrefix(b) AS r6, 'xabc'.trimSuffix(b) AS r7,"
        + " 'x[1.5, 2.5]'.trimSuffix(v) AS r8, 'x[1234567890123456, 2]y'.indexOf(l) AS r9 FROM X");
    assertThat((Object) row.getProperty("r1")).isEqualTo(1);
    assertThat((Object) row.getProperty("r2")).isEqualTo(5);
    assertThat((Object) row.getProperty("r3")).isEqualTo("x-x");
    assertThat((Object) row.getProperty("r4")).isEqualTo("xabcx");
    assertThat(row.<List<String>>getProperty("r5")).containsExactly("1", "2");
    assertThat((Object) row.getProperty("r6")).isEqualTo("x");
    assertThat((Object) row.getProperty("r7")).isEqualTo("x");
    assertThat((Object) row.getProperty("r8")).isEqualTo("x");
    assertThat((Object) row.getProperty("r9")).isEqualTo(1);
  }

  /** concat() aggregated over several rows reads both the value and the delimiter as text. */
  @Test
  void concatOverSeveralRowsReadsValueAndDelimiterAsText() {
    database.transaction(() -> {
      database.command("sql", "INSERT INTO X SET b = decode('YWJj', 'base64')");
      database.command("sql", "INSERT INTO X SET b = decode('YWJj', 'base64')");
    });
    // decode('LA==', 'base64') is the one byte ','
    final Result row = row("SELECT concat(b, '-') AS r1, concat(b, decode('LA==', 'base64')) AS r2, concat(b) AS r3 FROM X");
    assertThat((Object) row.getProperty("r1")).isEqualTo("abc-abc-abc");
    assertThat((Object) row.getProperty("r2")).isEqualTo("abc,abc,abc");
    assertThat((Object) row.getProperty("r3")).isEqualTo("abcabcabc");
  }

  /** A receiver that is not an array keeps its type: format() still sees a number. */
  @Test
  void otherValuesAreUnchanged() {
    final Result row = row("SELECT (12).format('%04d') AS r1, 'abc'.toUpperCase() AS r2, (12).length() AS r3, 'a' + 1 AS r4");
    assertThat((Object) row.getProperty("r1")).isEqualTo("0012");
    assertThat((Object) row.getProperty("r2")).isEqualTo("ABC");
    assertThat((Object) row.getProperty("r3")).isEqualTo(2);
    assertThat((Object) row.getProperty("r4")).isEqualTo("a1");
  }

  private Result row(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next();
    }
  }
}
