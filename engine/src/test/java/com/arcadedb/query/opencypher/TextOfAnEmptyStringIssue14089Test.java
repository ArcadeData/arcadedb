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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #14089: {@code substring()} and {@code left()} answer the empty text when the text is
 * empty, the way the reference implementation answers it.
 * <p>
 * The expected values are the ones the reference implementation answers, measured on the live Neo4j 2025.10.1
 * (Cypher 5.25) before the issue was filed:
 * <ul>
 *   <li>{@code substring('', 2, -1)} is {@code ''}, and so are {@code substring('', -3)} and {@code left('', -2)}:
 *   there is nothing in an empty text to slice</li>
 *   <li>{@code right('', -2)} is refused by the reference implementation, so it stays refused here</li>
 *   <li>a text that is not empty is refused with a negative start or length, the way it always was</li>
 * </ul>
 */
class TextOfAnEmptyStringIssue14089Test extends TestHelper {

  @Test
  void anEmptyTextIsAnsweredAsItIs() {
    assertThat(single("RETURN substring('', 2, -1) AS r")).isEqualTo("");
    assertThat(single("RETURN substring('', -3) AS r")).isEqualTo("");
    assertThat(single("RETURN substring('', -3, 2) AS r")).isEqualTo("");
    assertThat(single("RETURN left('', -2) AS r")).isEqualTo("");
  }

  @Test
  void anEmptyTextWithAValidIndexIsAnsweredTheSameWay() {
    assertThat(single("RETURN substring('', 0) AS r")).isEqualTo("");
    assertThat(single("RETURN substring('', 2) AS r")).isEqualTo("");
    assertThat(single("RETURN substring('', 0, 2) AS r")).isEqualTo("");
    assertThat(single("RETURN left('', 0) AS r")).isEqualTo("");
    assertThat(single("RETURN right('', 0) AS r")).isEqualTo("");
    assertThat(single("RETURN size('') AS r")).isEqualTo(0L);
    // an explicitly written null length propagates, the text apart
    assertThat(single("RETURN substring('', 0, null) AS r")).isNull();
    assertThat(single("RETURN substring('abc', 0, null) AS r")).isNull();
  }

  @Test
  void aTextThatIsNotEmptyIsStillRefused() {
    assertThatThrownBy(() -> consume("RETURN substring('hello', 2, -1) AS r"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("negative length");
    assertThatThrownBy(() -> consume("RETURN substring('hello', -3) AS r"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("negative start index");
    assertThatThrownBy(() -> consume("RETURN left('hello', -2) AS r"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("negative length");
    assertThatThrownBy(() -> consume("RETURN right('hello', -2) AS r"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("negative length");
    // the reference implementation refuses a negative length on an empty text too, so the empty text apart it does not
    assertThatThrownBy(() -> consume("RETURN right('', -2) AS r"))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("negative length");
  }

  @Test
  void aTextThatIsNotEmptyIsAnsweredAsItIs() {
    assertThat(single("RETURN substring('hello', 2, 3) AS r")).isEqualTo("llo");
    assertThat(single("RETURN substring('hello', 2) AS r")).isEqualTo("llo");
    assertThat(single("RETURN left('hello', 2) AS r")).isEqualTo("he");
    assertThat(single("RETURN right('hello', 2) AS r")).isEqualTo("lo");
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().getProperty("r");
    }
  }

  private void consume(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}
