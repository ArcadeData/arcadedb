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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * How {@code LOAD CSV} reads a well-formed file, as Neo4j 5 does: an unquoted empty field is null and a quoted one the empty string,
 * a blank line is no row, a UTF-8 byte order mark is no part of the first field, and a quote left open at the end of the file is an
 * error, not the text of one field.
 */
class CypherLoadCsvNeo4jReadingTest extends TestHelper {
  @TempDir
  private Path dataDir;

  @Test
  void anUnquotedEmptyFieldIsNullAndAQuotedOneIsTheEmptyString() throws IOException {
    final String url = write("empty.csv", "a,,\"\",b,\n,x\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).containsExactly(//
        Arrays.asList("a", null, "", "b", null), //
        Arrays.asList(null, "x"));
  }

  @Test
  void withHeadersAnEmptyFieldIsNullAndAMissingOneIsNull() throws IOException {
    final String url = write("headers.csv", "id,name,note\n1,,\"\"\n2\n");

    final List<Object> rows = read("LOAD CSV WITH HEADERS FROM '" + url + "' AS row RETURN row");
    assertThat(rows).hasSize(2);
    final Map<?, ?> first = (Map<?, ?>) rows.get(0);
    assertThat(first.get("id")).isEqualTo("1");
    assertThat(first.get("name")).isNull();
    assertThat(first.get("note")).isEqualTo("");
    final Map<?, ?> second = (Map<?, ?>) rows.get(1);
    assertThat(second.get("id")).isEqualTo("2");
    assertThat(second.get("name")).isNull();
    assertThat(second.get("note")).isNull();
  }

  @Test
  void aBlankLineIsNoRowAndTakesNoLineNumber() throws IOException {
    final String url = write("blank.csv", "id,name\n1,a\n\n2,b\n\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).containsExactly(//
        List.of("id", "name"), List.of("1", "a"), List.of("2", "b"));
    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN [row[0], linenumber()] AS row")).containsExactly(//
        List.of("id", 1), List.of("1", 2), List.of("2", 3));
  }

  @Test
  void aByteOrderMarkIsNotPartOfTheFirstHeader() throws IOException {
    final String url = writeBom("bom.csv", "id,name\r\n1,a\r\n");

    final List<Object> rows = read("LOAD CSV WITH HEADERS FROM '" + url + "' AS row RETURN row");
    assertThat(rows).hasSize(1);
    final Map<?, ?> row = (Map<?, ?>) rows.get(0);
    assertThat(row.keySet().stream().map(Object::toString).toList()).containsExactly("id", "name");
    assertThat(row.get("id")).isEqualTo("1");
  }

  @Test
  void aByteOrderMarkBeforeAQuotedFirstFieldDoesNotSplitIt() throws IOException {
    final String url = writeBom("bomquoted.csv", "\"first\nline\",b\n1,2\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).containsExactly(//
        List.of("first\nline", "b"), List.of("1", "2"));
  }

  @Test
  void aQuoteLeftOpenAtTheEndOfTheFileIsAnError() throws IOException {
    final String url = write("open.csv", "id,name\n1,\"unterminated\n2,b\n");

    assertThatThrownBy(() -> read("LOAD CSV WITH HEADERS FROM '" + url + "' AS row RETURN row"))//
        .hasMessageContaining("not closed");
  }

  @Test
  void aQuotedEmptyRecordShorterThanALongTerminatorIsOneEmptyString() throws IOException {
    final String url = writeBom("short.csv", "\"\"\n\"\"|||x\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row FIELDTERMINATOR '|||' RETURN row")).containsExactly(//
        List.of(""), List.of("", "x"));
  }

  /** The {@code row} column of every result of {@code query}. */
  private List<Object> read(final String query) {
    final List<Object> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result result = rs.next();
        rows.add(result.getProperty("row"));
      }
    }
    return rows;
  }

  private String write(final String fileName, final String content) throws IOException {
    final Path file = dataDir.resolve(fileName);
    Files.writeString(file, content);
    return file.toAbsolutePath().toUri().toString();
  }

  private String writeBom(final String fileName, final String content) throws IOException {
    final Path file = dataDir.resolve(fileName);
    Files.writeString(file, "\uFEFF" + content, StandardCharsets.UTF_8);
    return file.toAbsolutePath().toUri().toString();
  }
}
