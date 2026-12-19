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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.StallAwareStopwatch;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code CUSTOM} values of one statement are applied to one copy of the map of the type or of the property, in one schema frame
 * (issue #14831). Each value used to be a copy of the whole map and a frame of its own, so a statement with n values cost n^2 / 2
 * map insertions while it held the database write lock, behind which every other writer waits.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CustomValuesBulkTest extends TestHelper {
  private static final int    SMALL        = 10_000;
  private static final int    LARGE        = 4 * SMALL;
  // Four times the values: about four times the time when each value costs the same, about sixteen when each costs the values before it
  private static final int    GROWTH_BOUND = 9;
  // Below this the small statement is too fast for its own time to be a unit of measure
  private static final long   FLOOR_MS     = 100;
  private static final String CLAIM        =
      "four times the CUSTOM values of a statement must cost about four times the time, not sixteen: every value used to copy the "
          + "map of all the values before it (#14831)";

  @Test
  void createTypeCostsTheNumberOfItsCustomValues() {
    // not measured: the parser, the frame and the map are loaded and compiled
    database.command("sql", createType("Warm0", SMALL)).close();
    database.command("sql", createType("Warm1", SMALL)).close();

    final String small = createType("Small", SMALL);
    final String large = createType("Large", LARGE);

    final StallAwareStopwatch smallWatch = StallAwareStopwatch.start();
    database.command("sql", small).close();
    final long smallMs = smallWatch.effectiveMs();

    final StallAwareStopwatch largeWatch = StallAwareStopwatch.start();
    database.command("sql", large).close();
    largeWatch.assertStayedUnder(GROWTH_BOUND * Math.max(smallMs, FLOOR_MS), CLAIM);

    final DocumentType type = database.getSchema().getType("Large");
    assertThat(type.getCustomKeys()).hasSize(LARGE);
    for (int i = 0; i < LARGE; i++)
      assertThat(type.getCustomValue("k" + i)).isEqualTo(i);
  }

  @Test
  void createPropertyCostsTheNumberOfItsCustomValues() {
    database.getSchema().createDocumentType("T");
    database.command("sql", createProperty("warm0", SMALL)).close();
    database.command("sql", createProperty("warm1", SMALL)).close();

    final String small = createProperty("small", SMALL);
    final String large = createProperty("large", LARGE);

    final StallAwareStopwatch smallWatch = StallAwareStopwatch.start();
    database.command("sql", small).close();
    final long smallMs = smallWatch.effectiveMs();

    final StallAwareStopwatch largeWatch = StallAwareStopwatch.start();
    database.command("sql", large).close();
    largeWatch.assertStayedUnder(GROWTH_BOUND * Math.max(smallMs, FLOOR_MS), CLAIM);

    final Property property = database.getSchema().getType("T").getProperty("large");
    assertThat(property.getCustomKeys()).hasSize(LARGE);
    for (int i = 0; i < LARGE; i++)
      assertThat(property.getCustomValue("k" + i)).isEqualTo(i);
  }

  @Test
  void alterTypeCostsTheNumberOfItsCustomItems() {
    database.getSchema().createDocumentType("Warm0");
    database.getSchema().createDocumentType("Warm1");
    database.getSchema().createDocumentType("Small");
    database.getSchema().createDocumentType("Large");
    database.command("sql", alterType("Warm0", SMALL)).close();
    database.command("sql", alterType("Warm1", SMALL)).close();

    final String small = alterType("Small", SMALL);
    final String large = alterType("Large", LARGE);

    final StallAwareStopwatch smallWatch = StallAwareStopwatch.start();
    database.command("sql", small).close();
    final long smallMs = smallWatch.effectiveMs();

    final StallAwareStopwatch largeWatch = StallAwareStopwatch.start();
    database.command("sql", large).close();
    largeWatch.assertStayedUnder(GROWTH_BOUND * Math.max(smallMs, FLOOR_MS), CLAIM);

    final DocumentType type = database.getSchema().getType("Large");
    assertThat(type.getCustomKeys()).hasSize(LARGE);
    for (int i = 0; i < LARGE; i++)
      assertThat(type.getCustomValue("k" + i)).isEqualTo(i);
  }

  @Test
  void alterTypeAppliesItsCustomItemsInTheOrderWrittenAroundTheOtherItems() {
    database.getSchema().createDocumentType("T").setCustomValue("removed", "r");

    database.command("sql",
        "ALTER TYPE T CUSTOM a = 1, CUSTOM b = 2, CUSTOM a = 3, NAME T2, CUSTOM removed = null, CUSTOM c = 4, CUSTOM c = null, CUSTOM d = 5")
        .close();

    final DocumentType type = database.getSchema().getType("T2");
    assertThat(customOf(type)).containsOnly(Map.entry("a", 3), Map.entry("b", 2), Map.entry("d", 5));

    reopenDatabase();
    assertThat(database.getSchema().getType("T2").getCustomKeys()).containsExactlyInAnyOrder("a", "b", "d");
  }

  @Test
  void aRefusedCustomItemOfAlterTypeLeavesTheCustomItemsBesideItUnset() {
    database.getSchema().createDocumentType("T");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM a = 1, CUSTOM nested = :deep, CUSTOM b = 2",
        Map.of("deep", tooDeep()))).isInstanceOf(SchemaException.class).hasMessageContaining("nested");
    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
  }

  /**
   * The schema load creates a property from its JSON definition with a handler that keeps what cannot be restored (#11301): each
   * refused custom value still reaches it by its key, and the others are set.
   */
  @Test
  void createPropertyFromJsonHandsEachRefusedCustomValueToItsHandler() {
    final DocumentType type = database.getSchema().createDocumentType("T");
    final JSONObject definition = new JSONObject().put("type", "STRING")
        .put("custom", new JSONObject().put("a", 1).put("nested", tooDeep()).put("b", 2));

    final List<String> reported = new ArrayList<>();
    final Property property = type.createProperty("p", definition, (attribute, refusal) -> reported.add(attribute));

    assertThat(reported).containsExactly("custom.nested");
    assertThat(property.getCustomKeys()).containsExactlyInAnyOrder("a", "b");
  }

  @Test
  void theCustomValuesOfAStatementAreAllStoredAndReadBack() {
    database.command("sql", createType("T", 500)).close();
    database.command("sql", createProperty("p", 500)).close();

    reopenDatabase();

    final DocumentType type = database.getSchema().getType("T");
    final Property property = type.getProperty("p");
    assertThat(type.getCustomKeys()).hasSize(500);
    assertThat(property.getCustomKeys()).hasSize(500);
    for (int i = 0; i < 500; i++) {
      assertThat(((Number) type.getCustomValue("k" + i)).intValue()).isEqualTo(i);
      assertThat(((Number) property.getCustomValue("k" + i)).intValue()).isEqualTo(i);
    }
  }

  @Test
  void aRefusedValueAmongManyLeavesNoTypeAndNoPropertyBehind() {
    final Map<String, Object> params = Map.of("deep", tooDeep());

    assertThatThrownBy(() -> database.command("sql", "CREATE DOCUMENT TYPE Refused CUSTOM a = 1, nested = :deep, b = 2", params))
        .isInstanceOf(SchemaException.class).hasMessageContaining("nested");
    assertThat(database.getSchema().existsType("Refused")).isFalse();

    database.getSchema().createDocumentType("T");
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.p STRING CUSTOM a = 1, nested = :deep, b = 2", params))
        .isInstanceOf(SchemaException.class).hasMessageContaining("nested");
    assertThat(database.getSchema().getType("T").existsProperty("p")).isFalse();
  }

  @Test
  void theValuesOfATypeAreSetReplacedAndRemovedTogether() {
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().createDocumentType("T");
    type.setCustomValue("kept", "k");
    type.setCustomValue("replaced", "old");
    type.setCustomValue("removed", "r");
    final Map<String, Object> before = customOf(type);

    final Map<String, Object> values = new LinkedHashMap<>();
    values.put("replaced", "new");
    values.put("removed", null);
    values.put("added", 7);
    values.put("absent", null);

    assertThat(SchemaSessionCounter.count((LocalDatabase) database, () -> type.setCustomValues(values)))
        .as("one schema publication for all the values").isEqualTo(1);
    assertThat(customOf(type)).containsOnly(Map.entry("kept", "k"), Map.entry("replaced", "new"), Map.entry("added", 7));
    assertThat(before).as("the map a reader held is not changed under it")
        .containsOnly(Map.entry("kept", "k"), Map.entry("replaced", "old"), Map.entry("removed", "r"));

    // A refused value leaves every value as it was, the ones before it in the statement included
    final Map<String, Object> refused = new LinkedHashMap<>();
    refused.put("first", 1);
    refused.put("nested", tooDeep());
    assertThatThrownBy(() -> type.setCustomValues(refused)).isInstanceOf(SchemaException.class).hasMessageContaining("nested");
    assertThat(type.getCustomKeys()).containsExactlyInAnyOrder("kept", "replaced", "added");

    reopenDatabase();
    assertThat(database.getSchema().getType("T").getCustomKeys()).containsExactlyInAnyOrder("kept", "replaced", "added");
  }

  @Test
  void theValuesOfAPropertyAreSetReplacedAndRemovedTogether() {
    final LocalProperty property = (LocalProperty) database.getSchema().createDocumentType("T").createProperty("p", Type.STRING);
    property.setCustomValue("kept", "k");
    property.setCustomValue("replaced", "old");
    property.setCustomValue("removed", "r");

    final Map<String, Object> values = new LinkedHashMap<>();
    values.put("replaced", "new");
    values.put("removed", null);
    values.put("added", 7);
    values.put("absent", null);

    assertThat(SchemaSessionCounter.count((LocalDatabase) database, () -> property.setCustomValues(values, null)))
        .as("one schema publication for all the values").isEqualTo(1);
    assertThat(customOf(property)).containsOnly(Map.entry("kept", "k"), Map.entry("replaced", "new"), Map.entry("added", 7));

    // Values that change nothing are not a schema change
    assertThat(SchemaSessionCounter.count((LocalDatabase) database, () -> property.setCustomValues(values, null)))
        .as("nothing to publish").isZero();

    // A refused value leaves every value as it was when nobody takes the refusal...
    final Map<String, Object> refused = new LinkedHashMap<>();
    refused.put("first", 1);
    refused.put("nested", tooDeep());
    refused.put("last", 2);
    assertThatThrownBy(() -> property.setCustomValues(refused, null)).isInstanceOf(SchemaException.class)
        .hasMessageContaining("nested");
    assertThat(property.getCustomKeys()).containsExactlyInAnyOrder("kept", "replaced", "added");

    // ...and is the only one left out when somebody does
    final List<String> reported = new ArrayList<>();
    property.setCustomValues(refused, (key, refusal) -> reported.add(key));
    assertThat(reported).containsExactly("nested");
    assertThat(property.getCustomKeys()).containsExactlyInAnyOrder("kept", "replaced", "added", "first", "last");

    reopenDatabase();
    assertThat(database.getSchema().getType("T").getProperty("p").getCustomKeys())
        .containsExactlyInAnyOrder("kept", "replaced", "added", "first", "last");
  }

  private static Map<String, Object> customOf(final DocumentType type) {
    final Map<String, Object> values = new HashMap<>();
    for (final String key : type.getCustomKeys())
      values.put(key, type.getCustomValue(key));
    return values;
  }

  private static Map<String, Object> customOf(final Property property) {
    final Map<String, Object> values = new HashMap<>();
    for (final String key : property.getCustomKeys())
      values.put(key, property.getCustomValue(key));
    return values;
  }

  private static String createType(final String name, final int values) {
    return custom(new StringBuilder("CREATE DOCUMENT TYPE ").append(name), values);
  }

  private static String createProperty(final String name, final int values) {
    return custom(new StringBuilder("CREATE PROPERTY T.").append(name).append(" STRING"), values);
  }

  private static String alterType(final String name, final int values) {
    final StringBuilder statement = new StringBuilder("ALTER TYPE ").append(name).append(' ');
    for (int i = 0; i < values; i++) {
      if (i > 0)
        statement.append(", ");
      statement.append("CUSTOM k").append(i).append(" = ").append(i);
    }
    return statement.toString();
  }

  private static String custom(final StringBuilder statement, final int values) {
    statement.append(" CUSTOM ");
    for (int i = 0; i < values; i++) {
      if (i > 0)
        statement.append(", ");
      statement.append('k').append(i).append(" = ").append(i);
    }
    return statement.toString();
  }

  private static List<Object> tooDeep() {
    List<Object> tooDeep = new ArrayList<>();
    for (int i = 0; i < SchemaValueNesting.MAX_DEPTH + 1; i++) {
      final List<Object> wrapper = new ArrayList<>();
      wrapper.add(tooDeep);
      tooDeep = wrapper;
    }
    return tooDeep;
  }
}
