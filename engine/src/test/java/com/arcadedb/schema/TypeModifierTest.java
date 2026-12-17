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
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.exception.ValueOutOfRangeException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The custom value {@code arcadedb_typeModifier} of a property: the length of a {@code varchar(n)} on a STRING property and the
 * precision and scale of a {@code numeric(p,s)} on a DECIMAL one, applied to the records that sql, openCypher and the Java API
 * write, and kept after the database is opened again.
 */
class TypeModifierTest extends TestHelper {

  @Test
  void everyLanguageRoundsAndRefuses() {
    declareProducts();

    command("sql", "INSERT INTO products SET id = 1, name = 'ab    ', price = 1.125, bulk = 12345");
    assertRow(1, "ab ", "1.13", "12300");
    command("sql", "UPDATE products SET price = 2 WHERE id = 1");
    assertRow(1, "ab ", "2.00", "12300");
    command("opencypher", "CREATE (:products {id: 2, name: 'xyz', price: -0.004})");
    assertRow(2, "xyz", "0.00", null);

    assertThatThrownBy(() -> command("sql", "INSERT INTO products SET id = 3, name = 'abcd'")).satisfies(
        TypeModifierTest::assertTooLong);
    assertThatThrownBy(() -> command("sql", "UPDATE products SET price = 999.999 WHERE id = 1")).satisfies(
        TypeModifierTest::assertOverflow);
    assertThatThrownBy(() -> command("opencypher", "MATCH (p:products {id: 2}) SET p.name = 'abcd'")).satisfies(
        TypeModifierTest::assertTooLong);
    assertThatThrownBy(() -> command("opencypher", "CREATE (:products {id: 4, price: 1000})")).satisfies(
        TypeModifierTest::assertOverflow);
    assertRow(1, "ab ", "2.00", "12300");
    assertRow(2, "xyz", "0.00", null);

    reopenDatabase();
    assertThatThrownBy(() -> command("sql", "INSERT INTO products SET id = 5, name = 'abcd'")).satisfies(
        TypeModifierTest::assertTooLong);
  }

  @Test
  void theJavaApiAndTheRemovalOfTheLimit() {
    declareProducts();

    database.transaction(() -> {
      final MutableVertex vertex = database.newVertex("products").set("id", 1).set("name", "abc  ").set("price", new BigDecimal("0.005"));
      vertex.save();
    });
    assertRow(1, "abc", "0.01", null);

    assertThatThrownBy(() -> database.transaction(() -> database.newVertex("products").set("id", 2).set("name", "abcd").save()))
        .satisfies(TypeModifierTest::assertTooLong);

    database.getSchema().getType("products").getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, null);
    command("sql", "INSERT INTO products SET id = 3, name = 'abcd'");
    assertRow(3, "abcd", null, null);
  }

  @Test
  void aModifierThatCannotBeAppliedRefusesTheWrite() {
    final DocumentType type = database.getSchema().createDocumentType("things");
    type.createProperty("amount", Type.INTEGER).setCustomValue(TypeModifier.CUSTOM_KEY, "3");

    assertThatThrownBy(() -> command("sql", "INSERT INTO things SET amount = 1")).satisfies(error -> {
      final ValidationException refused = CauseChain.find(error, ValidationException.class);
      assertThat(refused).isNotNull();
      assertThat(refused.getKind()).isEqualTo(ValidationException.Kind.TYPE);
      assertThat(refused.getMessage()).contains("arcadedb_typeModifier").contains("things.amount");
    });
  }

  @Test
  void aLengthCountsCharacters() {
    final TypeModifier two = TypeModifier.length(2);
    // two characters outside the basic plane are four UTF-16 units
    final String pair = new String(Character.toChars(0x1F600)).repeat(2);
    assertThat(two.assign(pair)).isEqualTo(pair);
    assertThat(two.assign(pair + "  ")).isEqualTo(pair);
    assertThatThrownBy(() -> two.assign(pair + "a")).isInstanceOf(ValidationException.class)
        .hasMessage("value too long for type character varying(2)");
  }

  @Test
  void aNumberFarFromTheScaleIsNotComputed() {
    final TypeModifier money = TypeModifier.numeric(10, 2);
    assertThat(money.assign(new BigDecimal("1E-100000000"))).isEqualTo(new BigDecimal("0.00"));
    assertThatThrownBy(() -> money.assign(new BigDecimal("1E+100000000"))).isInstanceOf(ValueOutOfRangeException.class)
        .hasMessageStartingWith("numeric field overflow");
  }

  @Test
  void aNumberStoredBeforeTheDeclarationIsLimitedToo() {
    final TypeModifier small = TypeModifier.numeric(3, 2);
    assertThatThrownBy(() -> small.assign(12345)).isInstanceOf(ValueOutOfRangeException.class);
    assertThat(small.assign(2)).isEqualTo(new BigDecimal("2.00"));
    assertThat(small.assign(1.005d)).isEqualTo(new BigDecimal("1.01"));
    assertThat(small.assign(Double.NaN)).isEqualTo(Double.NaN);
  }

  @Test
  void theChecksReadTheValueThatIsStored() {
    final VertexType type = database.getSchema().createVertexType("rated");
    final Property price = type.createProperty("price", Type.DECIMAL);
    price.setCustomValue(TypeModifier.CUSTOM_KEY, "5,2");
    price.setMax("1.235");
    // 1.235 passes the maximum as it is, and rounds to 1.24 above it
    assertThatThrownBy(() -> database.transaction(() -> database.newVertex("rated").set("price", new BigDecimal("1.235")).save()))
        .isInstanceOf(ValidationException.class);
    database.transaction(() -> database.newVertex("rated").set("price", new BigDecimal("1.234")).save());
    assertThat(database.countType("rated", false)).isEqualTo(1);
  }

  @Test
  void aLaterDeclarationOfTheSamePropertyIsAppliedBeforeTheEarlierOneIsChecked() {
    final VertexType first = database.getSchema().createVertexType("first");
    final Property firstName = first.createProperty("name", Type.STRING);
    firstName.setCustomValue(TypeModifier.CUSTOM_KEY, "4");
    firstName.setMin("3");
    final VertexType second = database.getSchema().createVertexType("second");
    second.createProperty("name", Type.STRING).setCustomValue(TypeModifier.CUSTOM_KEY, "2");
    database.getSchema().createVertexType("both").addSuperType("first").addSuperType("second");

    // "ab  " passes MIN 3 of the first declaration as it is, and the second one cuts it to "ab", which is what would be stored
    assertThatThrownBy(() -> database.transaction(() -> database.newVertex("both").set("name", "ab  ").save()))
        .satisfies(error -> {
          final ValidationException refused = CauseChain.find(error, ValidationException.class);
          assertThat(refused).isNotNull();
          assertThat(refused.getKind()).isEqualTo(ValidationException.Kind.MIN);
        });
    assertThat(database.countType("both", false)).isZero();
  }

  @Test
  void theDeclarationReadsBack() {
    assertThat(TypeModifier.length(3).declaration()).isEqualTo("3");
    assertThat(TypeModifier.numeric(5, 2).declaration()).isEqualTo("5,2");
    assertThat(TypeModifier.numeric(5, 2).isNumeric()).isTrue();
    assertThat(TypeModifier.length(3).isNumeric()).isFalse();
  }

  private void declareProducts() {
    final VertexType type = database.getSchema().createVertexType("products");
    type.createProperty("id", Type.INTEGER);
    type.createProperty("name", Type.STRING).setCustomValue(TypeModifier.CUSTOM_KEY, "3");
    type.createProperty("price", Type.DECIMAL).setCustomValue(TypeModifier.CUSTOM_KEY, "5,2");
    type.createProperty("bulk", Type.DECIMAL).setCustomValue(TypeModifier.CUSTOM_KEY, "3,-2");
  }

  private void assertRow(final int id, final String name, final String price, final String bulk) {
    try (final ResultSet rows = database.query("sql", "SELECT FROM products WHERE id = ?", id)) {
      final Result row = rows.next();
      assertThat(row.<String>getProperty("name")).isEqualTo(name);
      assertThat(text(row.getProperty("price"))).isEqualTo(price);
      assertThat(text(row.getProperty("bulk"))).isEqualTo(bulk);
    }
  }

  private static String text(final Object number) {
    return number == null ? null : ((BigDecimal) number).toPlainString();
  }

  private static void assertTooLong(final Throwable error) {
    final ValidationException refused = CauseChain.find(error, ValidationException.class);
    assertThat(refused).isNotNull();
    assertThat(refused.getKind()).isEqualTo(ValidationException.Kind.MAX_LENGTH);
    assertThat(refused.getMessage()).startsWith("value too long for type character varying(3)");
  }

  private static void assertOverflow(final Throwable error) {
    assertThat(CauseChain.find(error, ValueOutOfRangeException.class)).isNotNull()
        .satisfies(refused -> assertThat(refused.getMessage()).startsWith("numeric field overflow"));
  }

  private void command(final String language, final String statement) {
    database.transaction(() -> database.command(language, statement).close());
  }
}
