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
import com.arcadedb.exception.ExternalResourceException;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What {@code LOAD CSV} makes of an ordinary source, as Neo4j reads it (issue #14186): a field with nothing in it is null
 * while a quoted empty one is the empty string, a blank line is no row, a byte order mark is not data, and a quoted field
 * the source ends inside is an error.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherLoadCsvSourceReadingTest extends TestHelper {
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
  void anUnquotedEmptyFieldIsNullUnderHeaders() throws IOException {
    final String url = write("emptyheaders.csv", "id,name,note,last\n1,,\"\",\n2,bob,n\n");

    assertThat(read("LOAD CSV WITH HEADERS FROM '" + url
        + "' AS row RETURN [row.id, row.name IS NULL, row.note, row.last IS NULL, coalesce(row.name, 'none')] AS row"))//
        .containsExactly(//
            List.of("1", true, "", true, "none"), //
            Arrays.asList("2", false, "n", true, "bob"));

    assertThat(read("LOAD CSV WITH HEADERS FROM '" + url + "' AS row WITH row WHERE row.name IS NULL RETURN row.id AS row"))//
        .containsExactly("1");
  }

  @Test
  void anUnquotedEmptyFieldIsNullWithALongerFieldTerminator() throws IOException {
    final String url = write("terminator.csv", "a||||\"\"||b||\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row FIELDTERMINATOR '||' RETURN row")).containsExactly(
        Arrays.asList("a", null, "", "b", null));
  }

  @Test
  void aRecordShorterThanTheFieldTerminatorIsRead() throws IOException {
    final String url = write("short.csv", "\"\"\n\"\"|||x\nab\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row FIELDTERMINATOR '|||' RETURN row")).containsExactly(//
        List.of(""), //
        List.of("", "x"), //
        List.of("ab"));
  }

  @Test
  void aBlankLineIsNoRowAndTakesNoLineNumber() throws IOException {
    final String url = write("blank.csv", "\nid,name\n1,a\n\n\r\n2,b\n\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN [row, linenumber()] AS row")).containsExactly(//
        List.of(List.of("id", "name"), 1), //
        List.of(List.of("1", "a"), 2), //
        List.of(List.of("2", "b"), 3));

    assertThat(read("LOAD CSV WITH HEADERS FROM '" + url + "' AS row RETURN [row.id, row.name, linenumber()] AS row"))//
        .containsExactly(//
            List.of("1", "a", 2), //
            List.of("2", "b", 3));
  }

  @Test
  void aBlankLineInsideAQuotedFieldBelongsToTheField() throws IOException {
    final String url = write("blankinside.csv", "1,\"one\n\ntwo\"\n\n2,b\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).containsExactly(//
        List.of("1", "one\n\ntwo"), //
        List.of("2", "b"));
  }

  @Test
  void aSourceOfBlankLinesOnlyHasNoRow() throws IOException {
    final String url = write("onlyblank.csv", "\n\n\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).isEmpty();
    assertThat(read("LOAD CSV WITH HEADERS FROM '" + url + "' AS row RETURN row")).isEmpty();
  }

  @Test
  void aByteOrderMarkIsNotPartOfTheFirstHeader() throws IOException {
    final String url = write("bom.csv", "﻿id,name\n1,a\n");

    assertThat(read("LOAD CSV WITH HEADERS FROM '" + url + "' AS row RETURN [row.id, keys(row)] AS row")).containsExactly(
        List.of("1", List.of("id", "name")));
    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row[0] AS row")).containsExactly("id", "1");
  }

  @Test
  void aByteOrderMarkDoesNotHideTheQuoteThatOpensTheFirstField() throws IOException {
    final String url = write("bomquoted.csv", "﻿\"first\nfield\",x\n1,a\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).containsExactly(//
        List.of("first\nfield", "x"), //
        List.of("1", "a"));
  }

  @Test
  void aSourceThatIsOnlyAByteOrderMarkHasNoRow() throws IOException {
    final String url = write("bomonly.csv", "﻿");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).isEmpty();
  }

  @Test
  void aQuotedFieldTheSourceEndsInsideIsAnError() throws IOException {
    final String spanning = write("open.csv", "id,name\n1,\"unterminated\n2,b\n");
    final String lastLine = write("openlast.csv", "id,name\n1,\"unterminated");
    final String header = write("openheader.csv", "id,\"name\n1,a\n");

    for (final String headers : new String[] { "", "WITH HEADERS " }) {
      assertThatThrownBy(() -> read("LOAD CSV " + headers + "FROM '" + spanning + "' AS row RETURN row"))//
          .isInstanceOf(ExternalResourceException.class)//
          .hasMessageContaining(spanning)//
          .hasMessageContaining("record 2")//
          .hasMessageContaining("never closed");

      assertThatThrownBy(() -> read("LOAD CSV " + headers + "FROM '" + lastLine + "' AS row RETURN row"))//
          .isInstanceOf(ExternalResourceException.class)//
          .hasMessageContaining("record 2");
    }

    assertThatThrownBy(() -> read("LOAD CSV WITH HEADERS FROM '" + header + "' AS row RETURN row"))//
        .isInstanceOf(ExternalResourceException.class)//
        .hasMessageContaining("record 1");
  }

  @Test
  void aQuotedFieldClosedOnTheLastLineWithoutALineBreakIsRead() throws IOException {
    final String url = write("closedlast.csv", "1,\"one\ntwo\"");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).containsExactly(List.of("1", "one\ntwo"));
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
    Files.writeString(file, content, StandardCharsets.UTF_8);
    return file.toAbsolutePath().toUri().toString();
  }
}
