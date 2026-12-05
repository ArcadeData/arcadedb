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
package com.arcadedb.function;

import com.arcadedb.function.util.UtilSha384;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13800: apoc.util.sha384 answers the SHA-384 of the concatenated string forms of the
 * values, as APOC 5.26.33 does.
 */
class Issue13800UtilSha384Test {

  private final UtilSha384 fn = new UtilSha384();

  @Test
  void hashesTheConcatenatedValues() {
    assertThat(fn.execute(new Object[] { List.of("a") }, null)).isEqualTo(
        "54a59b9f22b0b80880d8427e548b7c23abd873486e1f035dce9cd697e85175033caa88e6d57bc35efae0b5afd3145f31");
  }

  @Test
  void hashesTheConcatenationOfTwoValues() {
    assertThat(fn.execute(new Object[] { List.of("a", "b") }, null)).isEqualTo(
        fn.execute(new Object[] { List.of("ab") }, null));
  }

  @Test
  void hashesTheStringFormsOfTheValues() {
    assertThat(fn.execute(new Object[] { List.of(1, 2) }, null)).isEqualTo(
        fn.execute(new Object[] { List.of("12") }, null));
  }

  @Test
  void nullValuesAnswerNull() {
    assertThat(fn.execute(new Object[] { null }, null)).isNull();
  }
}
