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
 * A DOUBLE or FLOAT property with a MIN or a MAX refused the infinities and accepted NaN: NaN is neither above the MAX nor below
 * the MIN, so the comparisons that decide the refusal never fired. It is not within any range.
 */
class NaNOutsideMinMaxBoundsTest extends TestHelper {

  @Test
  void aDoubleWithMinAndMaxRefusesNaN() {
    database.command("sql", "CREATE DOCUMENT TYPE Reading");
    database.command("sql", "CREATE PROPERTY Reading.value DOUBLE");
    database.command("sql", "ALTER PROPERTY Reading.value MIN 0");
    database.command("sql", "ALTER PROPERTY Reading.value MAX 10");

    assertThat(save("Reading", 5.0d)).isTrue();
    assertThat(save("Reading", Double.NaN)).as("NaN").isFalse();
    assertThat(save("Reading", Double.POSITIVE_INFINITY)).as("+Infinity").isFalse();
    assertThat(save("Reading", Double.NEGATIVE_INFINITY)).as("-Infinity").isFalse();
  }

  @Test
  void aFloatWithOnlyAMaxOrOnlyAMinRefusesNaN() {
    database.command("sql", "CREATE DOCUMENT TYPE Capped");
    database.command("sql", "CREATE PROPERTY Capped.value FLOAT");
    database.command("sql", "ALTER PROPERTY Capped.value MAX 10");
    database.command("sql", "CREATE DOCUMENT TYPE Floored");
    database.command("sql", "CREATE PROPERTY Floored.value FLOAT");
    database.command("sql", "ALTER PROPERTY Floored.value MIN 0");

    assertThat(save("Capped", 1.5f)).isTrue();
    assertThat(save("Capped", Float.NaN)).as("NaN under a MAX").isFalse();
    assertThat(save("Floored", 1.5f)).isTrue();
    assertThat(save("Floored", Float.NaN)).as("NaN over a MIN").isFalse();
  }

  @Test
  void aPropertyWithoutBoundsStillTakesNaN() {
    database.command("sql", "CREATE DOCUMENT TYPE Free");
    database.command("sql", "CREATE PROPERTY Free.value DOUBLE");

    assertThat(save("Free", Double.NaN)).isTrue();
  }

  @Test
  void aBoundAddedOverAStoredNaNIsRefused() {
    database.command("sql", "CREATE DOCUMENT TYPE Stored");
    database.command("sql", "CREATE PROPERTY Stored.value DOUBLE");
    assertThat(save("Stored", Double.NaN)).isTrue();

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Stored.value MAX 10")).isInstanceOf(ValidationException.class);
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Stored.value MIN 0")).isInstanceOf(ValidationException.class);
  }

  private boolean save(final String type, final Object value) {
    try {
      database.transaction(() -> database.newDocument(type).set("value", value).save());
      return true;
    } catch (final ValidationException e) {
      return false;
    }
  }
}
