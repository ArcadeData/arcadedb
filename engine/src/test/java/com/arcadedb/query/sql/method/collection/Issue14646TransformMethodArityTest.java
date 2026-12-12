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
package com.arcadedb.query.sql.method.collection;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14646: {@code transform()} runs each named method with no arguments. A method that needs an argument read
 * {@code params[0]} and failed with an {@code ArrayIndexOutOfBoundsException} (HTTP 500). It is now refused with the message
 * a direct call with no arguments gives.
 */
class Issue14646TransformMethodArityTest extends TestHelper {
  // THE 15 METHODS THE ISSUE LISTS (AIOOBE BEFORE THE FIX), THEN THE ONES WITH A MINIMUM OF 1 THAT ANSWERED A MEANINGLESS VALUE
  private static final List<String> METHODS_THAT_NEED_AN_ARGUMENT = List.of("charAt", "convert", "field", "format", "ifnull",
      "indexOf", "lastIndexOf", "left", "prefix", "replace", "right", "split", "substring", "trimPrefix", "trimSuffix", "append",
      "include", "exclude", "ifempty", "remove", "removeAll");

  @Test
  void methodThatNeedsAnArgumentIsRefusedWithTheMessageOfTheDirectCall() {
    for (final String method : METHODS_THAT_NEED_AN_ARGUMENT) {
      final Throwable direct = catchThrowable(() -> value("SELECT 'abc'." + method + "() AS v"));
      assertThat(direct).as(method).isInstanceOf(CommandSemanticException.class);
      assertThat(direct.getMessage()).as(method).containsIgnoringCase("Method '" + method + "' expects");

      assertThatThrownBy(() -> value("SELECT ['abc'].transform('" + method + "') AS v")).as(method)
          .isInstanceOf(CommandSemanticException.class).hasMessage(direct.getMessage());
    }
  }

  @Test
  void sameMessageAsTheDirectCall() {
    assertThatThrownBy(() -> value("SELECT ['abc'].transform('left') AS v")).hasMessageContaining(
        "Method 'left' expects 1 argument but got 0");
    assertThatThrownBy(() -> value("SELECT 'abc'.left() AS v")).hasMessageContaining("Method 'left' expects 1 argument but got 0");
  }

  @Test
  void refusedWhateverTheReceiverHolds() {
    // A DIRECT CALL CHECKS THE ARGUMENTS BEFORE IT LOOKS AT THE VALUE, SO A NULL, AN EMPTY LIST OR A MAP DO NOT HIDE THE MISTAKE
    assertThatThrownBy(() -> value("SELECT missing.left() AS v")).isInstanceOf(CommandSemanticException.class);
    for (final String receiver : List.of("missing", "[]", "{'a': 'abc'}"))
      assertThatThrownBy(() -> value("SELECT " + receiver + ".transform('left') AS v")).as(receiver)
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Method 'left' expects 1 argument but got 0");
  }

  @Test
  void methodWithNoRequiredArgumentStillRuns() {
    assertThat(value("SELECT [' a ', 'b'].transform('trim', 'toUpperCase') AS v")).isEqualTo(List.of("A", "B"));
    assertThat(value("SELECT ['abc'].transform('length') AS v")).isEqualTo(List.of(3));
    assertThat(value("SELECT missing.transform('toUpperCase') AS v")).isNull();
  }

  private Object value(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty("v");
    }
  }
}
