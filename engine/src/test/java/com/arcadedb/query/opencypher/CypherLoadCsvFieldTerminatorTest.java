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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.opencypher.ast.LoadCSVClause;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What {@code LOAD CSV ... FIELDTERMINATOR} accepts: one character or more.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherLoadCsvFieldTerminatorTest extends TestHelper {
  private static final String MESSAGE = "FIELDTERMINATOR must be at least one character";

  @TempDir
  private Path dataDir;

  @Test
  void theFieldTerminatorIsCheckedBeforeTheSourceIsOpened() {
    // The source does not exist: a statement that got as far as opening it would fail on that instead
    final String url = dataDir.resolve("missing.csv").toUri().toString();

    for (final String headers : new String[] { "", "WITH HEADERS " })
      for (final String terminator : new String[] { "''", "\"\"" })
        assertThatThrownBy(
            () -> read("LOAD CSV " + headers + "FROM '" + url + "' AS row FIELDTERMINATOR " + terminator + " RETURN row"))//
            .isInstanceOf(CommandSemanticException.class)//
            .hasMessageContaining(MESSAGE);
  }

  @Test
  void aClauseNeedsAFieldTerminatorOfAtLeastOneCharacter() {
    assertThatThrownBy(() -> new LoadCSVClause(null, "row", false, ""))//
        .isInstanceOf(CommandSemanticException.class)//
        .hasMessageContaining(MESSAGE);
  }

  @Test
  void aFieldTerminatorOfOneOrMoreCharactersSplitsTheLine() throws IOException {
    // A field with nothing in it is null (issue #14186)
    assertThat(read("LOAD CSV FROM '" + write("one.csv", "a;b;;c\n") + "' AS row FIELDTERMINATOR ';' RETURN row"))//
        .containsExactly(Arrays.asList("a", "b", null, "c"));

    assertThat(read("LOAD CSV FROM '" + write("two.csv", "a||b||||c\n") + "' AS row FIELDTERMINATOR '||' RETURN row"))//
        .containsExactly(Arrays.asList("a", "b", null, "c"));

    assertThat(read("LOAD CSV FROM '" + write("tab.csv", "a\tb\tc\n") + "' AS row FIELDTERMINATOR '\\t' RETURN row"))//
        .containsExactly(List.of("a", "b", "c"));

    assertThat(read("LOAD CSV FROM '" + write("space.csv", "a b c\n") + "' AS row FIELDTERMINATOR ' ' RETURN row"))//
        .containsExactly(List.of("a", "b", "c"));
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
}
