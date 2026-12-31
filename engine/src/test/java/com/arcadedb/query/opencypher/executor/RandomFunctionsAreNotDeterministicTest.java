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
package com.arcadedb.query.opencypher.executor;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A function that answers differently on each call must not be folded to one value, nor taken as the same for every row of a
 * statement (an index seek key, a predicate): the random functions of {@code apoc.coll} and {@code apoc.text} say so by name.
 */
class RandomFunctionsAreNotDeterministicTest {

  @Test
  void theRandomFunctionsAreNotDeterministic() {
    for (final String name : new String[] { "rand", "apoc.coll.shuffle", "coll.shuffle", "apoc.coll.randomItem", "coll.randomItem",
        "apoc.coll.randomItems", "coll.randomItems", "apoc.text.random", "text.random" })
      assertThat(ExpressionOptimizer.isDeterministicFunction(name)).as(name).isFalse();
  }

  @Test
  void aOrdinaryFunctionStaysDeterministic() {
    assertThat(ExpressionOptimizer.isDeterministicFunction("apoc.coll.sort")).isTrue();
    assertThat(ExpressionOptimizer.isDeterministicFunction("toLower")).isTrue();
  }
}
