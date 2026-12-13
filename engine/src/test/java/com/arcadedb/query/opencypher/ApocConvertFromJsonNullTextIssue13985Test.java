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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13985: {@code apoc.convert.fromJsonMap} and {@code fromJsonList} answer null for an empty text and for the JSON literal null (whitespace around it
 * allowed), as APOC 5.26 does; a blank text, {@code NULL} and a value of the wrong kind stay errors.
 */
class ApocConvertFromJsonNullTextIssue13985Test extends TestHelper {
  @Test
  void anEmptyTextAndTheNullLiteralAreNoValue() {
    for (final String function : new String[] { "apoc.convert.fromJsonMap", "apoc.convert.fromJsonList", "convert.fromJsonMap", "convert.fromJsonList" })
      for (final String text : new String[] { "''", "'null'", "'  null '", "'\\tnull\\n'" })
        assertThat(value("RETURN " + function + "(" + text + ") AS v")).as(function + "(" + text + ")").isNull();
  }

  @Test
  void aBlankTextAndOtherLiteralsAreStillErrors() {
    for (final String call : new String[] { "apoc.convert.fromJsonMap(' ')", "apoc.convert.fromJsonMap('NULL')", "apoc.convert.fromJsonMap('[]')", "apoc.convert.fromJsonMap('1')",
        "apoc.convert.fromJsonList(' ')", "apoc.convert.fromJsonList('{}')", "apoc.convert.fromJsonList('\"x\"')" })
      assertThatThrownBy(() -> value("RETURN " + call + " AS v")).as(call).isInstanceOf(RuntimeException.class);
  }

  @Test
  void documentsStillParse() {
    assertThat(value("RETURN apoc.convert.fromJsonMap('{}') AS v")).isEqualTo(Map.of());
    assertThat(value("RETURN apoc.convert.fromJsonMap('{\"a\": {\"b\": [1, null]}}') AS v")).isEqualTo(Map.of("a", Map.of("b", Arrays.asList(1, null))));
    assertThat(value("RETURN apoc.convert.fromJsonList('[]') AS v")).isEqualTo(List.of());
    assertThat(value("RETURN apoc.convert.fromJsonList('[1, null, {\"a\": [2]}]') AS v")).isEqualTo(Arrays.asList(1, null, Map.of("a", List.of(2))));
    assertThat(value("RETURN apoc.convert.fromJsonMap(null) AS v")).isNull();
  }

  private Object value(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }
}
