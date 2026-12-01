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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ValidationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A DECIMAL property declared (or given a MIN / MAX) after records were written holds those records' values as DOUBLE, FLOAT or
 * integers. Saving such a record has to compare the value with the bound, not fail with a ClassCastException.
 */
class DecimalBoundOnNonDecimalValueTest extends TestHelper {

  @Test
  void updateOfAnotherPropertyOverADoubleHeldByADecimalWithMax() {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    database.transaction(() -> database.command("sql", "INSERT INTO T SET a = 1, h = 1.25").close());
    database.command("sql", "CREATE PROPERTY T.h DECIMAL (max 4, min 1)").close();

    database.transaction(() -> database.command("sql", "UPDATE T SET a = 2").close());

    assertThat(database.query("sql", "SELECT a FROM T").next().<Integer>getProperty("a")).isEqualTo(2);
  }

  @Test
  void integerHeldByADecimalWithBoundsStillSavesAndANewValueOverTheBoundIsRefused() {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    database.transaction(() -> database.newDocument("T").set("a", 1).set("n", 7L).save());
    database.command("sql", "CREATE PROPERTY T.n DECIMAL (min 1, max 10)").close();

    database.transaction(() -> database.command("sql", "UPDATE T SET a = 2").close());
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE T SET n = 50").close()))
        .isInstanceOf(ValidationException.class);
  }
}
