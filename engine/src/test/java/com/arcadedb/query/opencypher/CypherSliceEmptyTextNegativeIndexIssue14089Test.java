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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14089: every slice of the empty text is the empty text, so {@code substring('', start[, length])} and {@code left('', length)}
 * answer {@code ''} whatever the start or the length, as Neo4j does; they used to refuse a negative one. A text with content still
 * refuses a negative start or length, and {@code right()} refuses a negative length on any text, as Neo4j does too.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherSliceEmptyTextNegativeIndexIssue14089Test extends TestHelper {
  @Test
  void theEmptyTextAnswersTheEmptyText() {
    assertThat(value("RETURN substring('', 2, -1) AS x")).isEqualTo("");
    assertThat(value("RETURN substring('', -3) AS x")).isEqualTo("");
    assertThat(value("RETURN substring('', -3, 2) AS x")).isEqualTo("");
    assertThat(value("RETURN left('', -2) AS x")).isEqualTo("");
  }

  @Test
  void theEmptyTextFromAPropertyAnswersTheEmptyText() {
    database.transaction(() -> database.command("opencypher", "CREATE (:N {s: ''})"));
    assertThat(value("MATCH (n:N) RETURN substring(n.s, -1, 1) AS x")).isEqualTo("");
    assertThat(value("MATCH (n:N) RETURN left(n.s, -1) AS x")).isEqualTo("");
  }

  @Test
  void aValidIndexOnTheEmptyTextAnswersAsBefore() {
    assertThat(value("RETURN substring('', 0) AS x")).isEqualTo("");
    assertThat(value("RETURN substring('', 2) AS x")).isEqualTo("");
    assertThat(value("RETURN substring('', 0, 3) AS x")).isEqualTo("");
    assertThat(value("RETURN left('', 0) AS x")).isEqualTo("");
    assertThat(value("RETURN right('', 0) AS x")).isEqualTo("");
  }

  @Test
  void nullStillAnswersNull() {
    assertThat(value("RETURN substring('', null) AS x")).isNull();
    assertThat(value("RETURN substring('', -1, null) AS x")).isNull();
    assertThat(value("RETURN left('', null) AS x")).isNull();
    assertThat(value("RETURN substring(null, -1) AS x")).isNull();
  }

  @Test
  void aWrongTypeIsStillRefused() {
    assertThatThrownBy(() -> value("RETURN substring('', 'a') AS x")).isInstanceOf(CommandParsingException.class);
    assertThatThrownBy(() -> value("RETURN left('', [1]) AS x")).isInstanceOf(CommandParsingException.class);
  }

  @Test
  void aNegativeIndexOnATextWithContentIsStillRefused() {
    assertThatThrownBy(() -> value("RETURN substring('hello', 2, -1) AS x")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("negative length");
    assertThatThrownBy(() -> value("RETURN substring('hello', -3) AS x")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("negative start");
    assertThatThrownBy(() -> value("RETURN left('hello', -2) AS x")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("negative length");
    assertThatThrownBy(() -> value("RETURN right('hello', -2) AS x")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("negative length");
    assertThatThrownBy(() -> value("RETURN right('', -2) AS x")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("negative length");
  }

  private Object value(final String query) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      assertThat(rs.hasNext()).isTrue();
      final Object value = rs.next().getProperty("x");
      assertThat(rs.hasNext()).isFalse();
      return value;
    }
  }
}
