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
package com.arcadedb.security;

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.security.PropertyCondition.Operator;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PropertyConditionTest extends TestHelper {

  @BeforeEach
  void createType() {
    database.getSchema().createDocumentType("T");
  }

  private MutableDocument doc() {
    return database.newDocument("T");
  }

  @Test
  void equalityAcrossNumericTypes() {
    final MutableDocument d = doc().set("n", 5);
    assertThat(new PropertyCondition("n", Operator.EQ, 5L).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("n", Operator.EQ, 5.0d).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("n", Operator.EQ, 6).evaluate(d)).isEqualTo(PropertyCondition.NO_MATCH);
    assertThat(new PropertyCondition("n", Operator.NE, 6).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("n", Operator.NE, 5L).evaluate(d)).isEqualTo(PropertyCondition.NO_MATCH);
  }

  @Test
  void ordering() {
    final MutableDocument d = doc().set("n", 5).set("s", "m");
    assertThat(new PropertyCondition("n", Operator.LT, 6).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("n", Operator.LT, 5).evaluate(d)).isEqualTo(PropertyCondition.NO_MATCH);
    assertThat(new PropertyCondition("n", Operator.LE, 5).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("n", Operator.GT, 4.5d).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("n", Operator.GE, 6).evaluate(d)).isEqualTo(PropertyCondition.NO_MATCH);
    assertThat(new PropertyCondition("s", Operator.GT, "a").evaluate(d)).isEqualTo(PropertyCondition.MATCH);
  }

  @Test
  void inAndNotIn() {
    final MutableDocument d = doc().set("level", "INTERNAL");
    assertThat(new PropertyCondition("level", Operator.IN, List.of("PUBLIC", "INTERNAL")).evaluate(d))
        .isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("level", Operator.IN, List.of("PUBLIC")).evaluate(d)).isEqualTo(PropertyCondition.NO_MATCH);
    assertThat(new PropertyCondition("level", Operator.NOT_IN, List.of("PUBLIC")).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("level", Operator.NOT_IN, List.of("INTERNAL")).evaluate(d))
        .isEqualTo(PropertyCondition.NO_MATCH);
    // nothing comparable in the list
    assertThat(new PropertyCondition("level", Operator.IN, List.of(1, 2)).evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);
    assertThat(new PropertyCondition("level", Operator.NOT_IN, List.of(1, 2)).evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);
  }

  @Test
  void missingOrNullPropertyIsUnknownExceptForNullTests() {
    final MutableDocument d = doc().set("present", 1);
    for (final Operator op : new Operator[] { Operator.EQ, Operator.NE, Operator.LT, Operator.LE, Operator.GT, Operator.GE })
      assertThat(new PropertyCondition("missing", op, 1).evaluate(d)).as(op.symbol).isEqualTo(PropertyCondition.UNKNOWN);
    assertThat(new PropertyCondition("missing", Operator.IN, List.of(1)).evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);
    assertThat(new PropertyCondition("missing", Operator.NOT_IN, List.of(1)).evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);

    assertThat(new PropertyCondition("missing", Operator.IS_NULL, null).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("missing", Operator.IS_NOT_NULL, null).evaluate(d)).isEqualTo(PropertyCondition.NO_MATCH);
    assertThat(new PropertyCondition("present", Operator.IS_NULL, null).evaluate(d)).isEqualTo(PropertyCondition.NO_MATCH);
    assertThat(new PropertyCondition("present", Operator.IS_NOT_NULL, null).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
  }

  @Test
  void incomparableTypesAreUnknown() {
    final MutableDocument d = doc().set("s", "text").set("n", 3).set("b", true);
    assertThat(new PropertyCondition("s", Operator.EQ, 5).evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);
    assertThat(new PropertyCondition("n", Operator.EQ, "3").evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);
    assertThat(new PropertyCondition("n", Operator.LT, "3").evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);
    assertThat(new PropertyCondition("b", Operator.EQ, "true").evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);
    assertThat(new PropertyCondition("b", Operator.EQ, true).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
  }

  @Test
  void fromJsonParsesAndValidates() {
    final PropertyCondition c = PropertyCondition.fromJSON(
        new JSONObject("{\"property\":\"level\",\"operator\":\"in\",\"value\":[\"A\",\"B\"]}"));
    assertThat(c.evaluate(doc().set("level", "B"))).isEqualTo(PropertyCondition.MATCH);

    assertThat(PropertyCondition.fromJSON(new JSONObject("{\"property\":\"x\",\"operator\":\"isNull\"}"))
        .evaluate(doc())).isEqualTo(PropertyCondition.MATCH);

    assertThatThrownBy(() -> PropertyCondition.fromJSON(new JSONObject("{\"property\":\"x\",\"operator\":\"~\",\"value\":1}")))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> PropertyCondition.fromJSON(new JSONObject("{\"operator\":\"=\",\"value\":1}")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("property");
    assertThatThrownBy(() -> PropertyCondition.fromJSON(new JSONObject("{\"property\":\"x\",\"operator\":\"=\"}")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("value");
    assertThatThrownBy(() -> PropertyCondition.fromJSON(new JSONObject("{\"property\":\"x\",\"operator\":\"in\",\"value\":1}")))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> PropertyCondition.fromJSON(new JSONObject("{\"property\":\"x\",\"operator\":\"isNull\",\"value\":1}")))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void anEmptyListMatchesNoPresentValueAndLeavesAMissingOneUnknown() {
    final MutableDocument d = doc().set("level", "A");
    assertThat(new PropertyCondition("level", Operator.IN, List.of()).evaluate(d)).isEqualTo(PropertyCondition.NO_MATCH);
    assertThat(new PropertyCondition("level", Operator.NOT_IN, List.of()).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("missing", Operator.IN, List.of()).evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);
    assertThat(new PropertyCondition("missing", Operator.NOT_IN, List.of()).evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);
    // an array value is taken as the list
    assertThat(new PropertyCondition("level", Operator.IN, new Object[] { "B", "A" }).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
  }

  @Test
  void aConditionWithoutAPropertyOperatorOrUsableValueIsRefused() {
    assertThatThrownBy(() -> new PropertyCondition(null, Operator.EQ, 1)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("needs a 'property'");
    assertThatThrownBy(() -> new PropertyCondition("", Operator.EQ, 1)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("needs a 'property'");
    assertThatThrownBy(() -> new PropertyCondition("x", null, 1)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("needs an 'operator'");
    assertThatThrownBy(() -> PropertyCondition.fromJSON(new JSONObject("{\"property\":\"\",\"operator\":\"=\",\"value\":1}")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("needs a 'property'");
    assertThatThrownBy(() -> PropertyCondition.fromJSON(new JSONObject("{\"property\":\"x\",\"operator\":\"=\",\"value\":null}")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("needs a 'value'");
    assertThatThrownBy(() -> PropertyCondition.fromJSON(new JSONObject("{\"property\":\"x\",\"operator\":\"=\",\"value\":[1,2]}")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("needs a scalar 'value'");
    assertThatThrownBy(() -> new PropertyCondition("x", Operator.LT, new Object[] { 1 })).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("needs a scalar 'value'");
  }

  @Test
  void textOfAnyCharSequenceClassIsComparable() {
    assertThat(PropertyCondition.comparable("a", new StringBuilder("a"))).isTrue();
    assertThat(PropertyCondition.comparable(true, Boolean.FALSE)).isTrue();
    assertThat(PropertyCondition.comparable(true, "true")).isFalse();
  }

  @Test
  void aJsonListIsReadAsTheValuesOfAnInCondition() {
    final PropertyCondition c = PropertyCondition.fromJSON(new JSONObject("{\"property\":\"n\",\"operator\":\"in\",\"value\":[5,\"x\",null]}"));
    assertThat(c.evaluate(doc().set("n", 5))).isEqualTo(PropertyCondition.MATCH);
    assertThat(c.evaluate(doc().set("n", 6))).isEqualTo(PropertyCondition.NO_MATCH);
    // a null item is shown, not a failure of the rendering
    assertThat(c.toString()).startsWith("n in [").endsWith(", x, null]");
  }

  @Test
  void theTextOfAConditionNamesItsPartsForTheAdministrator() {
    assertThat(new PropertyCondition("level", Operator.EQ, "A").toString()).isEqualTo("level = A");
    assertThat(new PropertyCondition("x", Operator.IS_NULL, null).toString()).isEqualTo("x isNull");
    assertThat(new PropertyCondition("x", Operator.IN, List.of(1, 2)).toString()).isEqualTo("x in [1, 2]");
  }

  @Test
  void instantsOfDifferentClassesAreComparable() {
    final java.util.Date date = new java.util.Date(0);
    assertThat(PropertyCondition.comparable(date, java.time.LocalDateTime.of(2026, 1, 1, 0, 0))).isTrue();
    assertThat(PropertyCondition.comparable(java.util.Calendar.getInstance(), date)).isTrue();
    assertThat(PropertyCondition.comparable(java.time.Instant.EPOCH, java.util.Calendar.getInstance())).isTrue();
    assertThat(PropertyCondition.comparable(1, null)).isFalse();
  }

  @Test
  void temporalValuesAreComparableWithEachOther() {
    final java.time.LocalDateTime now = java.time.LocalDateTime.of(2026, 1, 1, 0, 0);
    final MutableDocument d = doc().set("t", now);
    assertThat(new PropertyCondition("t", Operator.LT, now.plusDays(1)).evaluate(d)).isEqualTo(PropertyCondition.MATCH);
    assertThat(new PropertyCondition("t", Operator.GT, now.plusDays(1)).evaluate(d)).isEqualTo(PropertyCondition.NO_MATCH);
    assertThat(new PropertyCondition("t", Operator.EQ, "2026-01-01").evaluate(d)).isEqualTo(PropertyCondition.UNKNOWN);
    assertThat(PropertyCondition.comparable(new java.util.Date(), new java.util.Date())).isTrue();
    assertThat(PropertyCondition.comparable(new java.util.Date(), "x")).isFalse();
    assertThat(PropertyCondition.comparable(java.util.List.of(), java.util.List.of())).isTrue();
    assertThat(PropertyCondition.comparable(java.util.List.of(), 1)).isFalse();
    assertThat(PropertyCondition.comparable(null, 1)).isFalse();
  }
}
