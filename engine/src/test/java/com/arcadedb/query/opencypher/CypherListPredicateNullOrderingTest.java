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
 * The three-valued answer of {@code all}, {@code any}, {@code none} and {@code single} over a list that holds null: a mutation batch on ListPredicateExpression found that
 * {@code all(x IN [null, false] WHERE x)} (false: a false element decides it whatever a null before it says) was not pinned. Every answer was read from a live Neo4j 5.26.33.
 */
class CypherListPredicateNullOrderingTest extends TestHelper {
  @Test
  void aNullElementLeavesTheAnswerOpenUnlessAnotherElementDecidesIt() {
    for (final String row : new String[] {
        "all [null,false] false",
        "all [false,null] false",
        "all [null,true] null",
        "all [true,null] null",
        "all [null] null",
        "all [null,null] null",
        "all [true,true,null] null",
        "all [true,null,true] null",
        "any [null,false] null",
        "any [false,null] null",
        "any [null,true] true",
        "any [true,null] true",
        "any [null] null",
        "any [null,null] null",
        "any [true,true,null] true",
        "any [true,null,true] true",
        "none [null,false] null",
        "none [false,null] null",
        "none [null,true] false",
        "none [true,null] false",
        "none [null] null",
        "none [null,null] null",
        "none [true,true,null] false",
        "none [true,null,true] false",
        "single [null,false] null",
        "single [false,null] null",
        "single [null,true] null",
        "single [true,null] null",
        "single [null] null",
        "single [null,null] null",
        "single [true,true,null] false",
        "single [true,null,true] false"
    }) {
      final String[] parts = row.split(" ");
      final Object expected = switch (parts[2]) {
        case "true" -> true;
        case "false" -> false;
        default -> null;
      };
      try (final ResultSet rs = database.command("opencypher", "RETURN " + parts[0] + "(x IN " + parts[1] + " WHERE x) AS v", Map.of())) {
        assertThat((Object) rs.next().getProperty("v")).as(row).isEqualTo(expected);
      }
    }
  }
}
