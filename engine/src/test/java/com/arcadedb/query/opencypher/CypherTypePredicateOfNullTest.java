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

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Whether null conforms to a type, pinned after a mutation batch on IsTypedExpression found that {@code null IS :: NOTHING} answering true instead of false went
 * unnoticed. Every answer was read from a live Neo4j 5.26.33.
 */
class CypherTypePredicateOfNullTest extends TestHelper {
  @Test
  void nullConformsToANullableTypeButNeverToNothing() {
    final Object[][] rows = { { "null IS :: NOTHING", false }, { "null IS :: NOTHING NOT NULL", false }, { "1 IS :: NOTHING", false }, { "null IS NOT :: NOTHING", true },
        { "null IS :: NULL", true }, { "null IS :: INTEGER", true }, { "null IS :: INTEGER NOT NULL", false }, { "null IS :: ANY", true },
        { "null IS :: ANY NOT NULL", false }, { "[null] IS :: LIST<NOTHING>", false }, { "[] IS :: LIST<NOTHING>", true }, { "[1] IS :: LIST<NOTHING>", false } };
    for (final Object[] row : rows)
      assertThat(value((String) row[0])).as((String) row[0]).isEqualTo(row[1]);
  }

  private Object value(final String expression) {
    try (final ResultSet rs = database.command("opencypher", "RETURN " + expression + " AS v", Map.of())) {
      return rs.next().getProperty("v");
    }
  }
}
