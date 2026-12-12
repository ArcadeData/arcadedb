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
package com.arcadedb.query.sql.parser.operators;

import com.arcadedb.query.sql.parser.ContainsKeyOperator;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 */
class ContainsKeyOperatorTest {

  @Test
  void test() {
        final ContainsKeyOperator op = new ContainsKeyOperator();

      assertThat(op.execute(null, null, null)).isFalse();
      assertThat(op.execute(null, null, "foo")).isFalse();

        final Map<Object, Object> originMap = new HashMap<Object, Object>();
      assertThat(op.execute(null, originMap, "foo")).isFalse();
      assertThat(op.execute(null, originMap, null)).isFalse();

        originMap.put("foo", "bar");
        originMap.put(1, "baz");

      assertThat(op.execute(null, originMap, "foo")).isTrue();
      assertThat(op.execute(null, originMap, 1)).isTrue();
      assertThat(op.execute(null, originMap, "fooz")).isFalse();
    }

  /** Issue #14948: the keys are compared under the rule of {@code =}, which converts the operand to the class of the key. */
  @Test
  void keysAreComparedAsEqualsComparesValues() {
    final ContainsKeyOperator op = new ContainsKeyOperator();

    final Map<Object, Object> stringKeys = new HashMap<>();
    stringKeys.put("1", "x");
    stringKeys.put("true", "y");
    assertThat(op.execute(null, stringKeys, 1)).isTrue();
    assertThat(op.execute(null, stringKeys, 1L)).isTrue();
    assertThat(op.execute(null, stringKeys, true)).isTrue();
    assertThat(op.execute(null, stringKeys, 2)).isFalse();
    // the text of 1.0 is '1.0', as "'1' = 1.0" is false
    assertThat(op.execute(null, stringKeys, 1.0D)).isFalse();

    // a key of another class (a map built through the API) is compared too, the operand converted to its class
    final Map<Object, Object> numberKeys = new HashMap<>();
    numberKeys.put(1, "x");
    assertThat(op.execute(null, numberKeys, "1")).isTrue();
    assertThat(op.execute(null, numberKeys, 1L)).isTrue();
    assertThat(op.execute(null, numberKeys, "2")).isFalse();

    // a sorted map refuses a lookup by a key of another class: the walk over its keys answers instead of an exception
    final Map<Object, Object> sortedNumberKeys = new TreeMap<>();
    sortedNumberKeys.put(1, "x");
    assertThat(op.execute(null, sortedNumberKeys, "1")).isTrue();
    assertThat(op.execute(null, sortedNumberKeys, "2")).isFalse();
    final Map<Object, Object> sortedStringKeys = new TreeMap<>();
    sortedStringKeys.put("1", "x");
    assertThat(op.execute(null, sortedStringKeys, 1)).isTrue();
    assertThat(op.execute(null, sortedStringKeys, 2)).isFalse();
  }

  /** A null operand matches no key, not even a null key: SQL null semantics, as {@code =} answers it. */
  @Test
  void nullOperandMatchesNoKey() {
    final ContainsKeyOperator op = new ContainsKeyOperator();

    final Map<Object, Object> nullKey = new HashMap<>();
    nullKey.put(null, "x");
    nullKey.put("a", "y");
    assertThat(op.execute(null, nullKey, null)).isFalse();
    assertThat(op.execute(null, nullKey, "a")).isTrue();
    // a null key is skipped by the walk, it never matches an operand
    assertThat(op.execute(null, nullKey, 1)).isFalse();
  }
}
