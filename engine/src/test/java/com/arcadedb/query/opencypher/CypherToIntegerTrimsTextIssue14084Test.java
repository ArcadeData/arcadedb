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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14084: the text of {@code toInteger()} (and of {@code toIntegerOrNull()}, of
 * {@code toIntegerList()} and of {@code toFloat()}) is read the way the reference implementation reads it.
 * <p>
 * The expected values are the ones the reference implementation answers, measured on the live Neo4j 2025.10.1
 * (Cypher 5.25) before the issue was filed:
 * <ul>
 *   <li>{@code toInteger(' 12 ')} is {@code 12}: the surrounding whitespace is not part of the number</li>
 *   <li>{@code toInteger('0x10')} is {@code 16} and {@code toFloat('0x10')} is {@code 16.0}: the hexadecimal
 *   form is read too</li>
 *   <li>{@code toInteger('not a number')} is still {@code null}</li>
 * </ul>
 */
class CypherToIntegerTrimsTextIssue14084Test extends TestHelper {

  @Test
  void anIntegerTextIsTrimmed() {
    assertThat(single("RETURN toInteger(' 12 ') AS r")).isEqualTo(12L);
    assertThat(single("RETURN toInteger('12 ') AS r")).isEqualTo(12L);
    assertThat(single("RETURN toInteger(' 12') AS r")).isEqualTo(12L);
    assertThat(single("RETURN toInteger('\\t12\\n') AS r")).isEqualTo(12L);
    assertThat(single("RETURN toInteger('  1e3  ') AS r")).isEqualTo(1000L);
    assertThat(single("RETURN toInteger(' 12.5 ') AS r")).isEqualTo(12L);
    assertThat(single("RETURN toInteger(' -12 ') AS r")).isEqualTo(-12L);
  }

  @Test
  void theOrNullAndListFormsTrimTheTextToo() {
    assertThat(single("RETURN toIntegerOrNull(' 12 ') AS r")).isEqualTo(12L);
    assertThat(list("RETURN toIntegerList([' 12 ']) AS r")).containsExactly(12L);
    assertThat(list("RETURN toIntegerList([' 12 ', 'not a number']) AS r")).containsExactly(12L, null);
  }

  @Test
  void theHexadecimalFormIsRead() {
    assertThat(single("RETURN toInteger('0x10') AS r")).isEqualTo(16L);
    assertThat(single("RETURN toInteger(' 0x10 ') AS r")).isEqualTo(16L);
    assertThat(single("RETURN toInteger('-0x10') AS r")).isEqualTo(-16L);
    assertThat(single("RETURN toInteger('0x7fffffffffffffff') AS r")).isEqualTo(Long.MAX_VALUE);
    assertThat(single("RETURN toFloat('0x10') AS r")).isEqualTo(16.0d);
    assertThat(single("RETURN toFloat(' 0x10 ') AS r")).isEqualTo(16.0d);
  }

  @Test
  void aHexadecimalTextThatIsNotOneIsNotANumber() {
    assertThat(single("RETURN toInteger('0x') AS r")).isNull();
    assertThat(single("RETURN toInteger('0X10') AS r")).isNull();
    assertThat(single("RETURN toInteger('0xzz') AS r")).isNull();
    assertThat(single("RETURN toInteger('#10') AS r")).isNull();
    // a value that does not fit a long is not a number
    assertThat(single("RETURN toInteger('0x8000000000000000') AS r")).isNull();
  }

  @Test
  void aTextThatIsNotANumberIsStillNull() {
    assertThat(single("RETURN toInteger('not a number') AS r")).isNull();
    assertThat(single("RETURN toInteger('12abc') AS r")).isNull();
    assertThat(single("RETURN toInteger('') AS r")).isNull();
    assertThat(single("RETURN toInteger('4 2') AS r")).isNull();
    assertThat(single("RETURN toInteger(' ') AS r")).isNull();
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().getProperty("r");
    }
  }

  @SuppressWarnings("unchecked")
  private List<Object> list(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).isTrue();
      return (List<Object>) rs.next().getProperty("r");
    }
  }
}
