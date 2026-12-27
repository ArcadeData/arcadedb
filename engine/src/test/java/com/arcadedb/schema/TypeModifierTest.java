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
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.exception.ValueOutOfRangeException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The custom value {@code arcadedb_typeModifier} of a property: the length of a {@code varchar(n)} on a STRING property and the
 * precision and scale of a {@code numeric(p,s)} on a DECIMAL one, applied to the records that sql, openCypher and the Java API
 * write, and kept after the database is opened again.
 */
class TypeModifierTest extends TestHelper {
  @Test
  void aTypedConstraintThatCannotKeepTheModifierLeavesTheOriginalPropertyInPlace() {
    final VertexType type = database.getSchema().createVertexType("Product");
    final Property property = type.createProperty("code", Type.STRING);
    property.setCustomValue(TypeModifier.CUSTOM_KEY, "3");

    assertThatThrownBy(() -> database.command("opencypher", "CREATE CONSTRAINT FOR (n:Product) REQUIRE n.code IS :: INTEGER"))
        .hasStackTraceContaining(TypeModifier.CUSTOM_KEY);
    assertThat(type.getProperty("code")).isSameAs(property);
    assertThat(property.getCustomValue(TypeModifier.CUSTOM_KEY)).isEqualTo("3");
  }

  @Test
  void aLegacyModifierCannotAcquireANewMeaningByRetyping() {
    final VertexType type = database.getSchema().createVertexType("Product");
    final AbstractProperty code = (AbstractProperty) type.createProperty("code", Type.INTEGER);
    code.replaceCustomValue(TypeModifier.CUSTOM_KEY, "3");
    assertThatThrownBy(() -> database.command("opencypher", "CREATE CONSTRAINT FOR (n:Product) REQUIRE n.code IS :: STRING"))
        .hasStackTraceContaining(TypeModifier.CUSTOM_KEY);
    assertThat(type.getProperty("code")).isSameAs(code);
    assertThat(code.getCustomValue(TypeModifier.CUSTOM_KEY)).isEqualTo("3");
  }

  @Test
  void overflowAfterSaveRollsBackWithTheSameExceptionAsAtSave() {
    database.getSchema().createVertexType("Product").createProperty("price", Type.DECIMAL)
        .setCustomValue(TypeModifier.CUSTOM_KEY, "5,2");
    database.begin();
    final var rid = database.newVertex("Product").set("price", BigDecimal.ZERO).save().getIdentity();
    database.commit();
    database.begin();
    final MutableVertex vertex = database.lookupByRID(rid, true).asVertex().modify();
    vertex.set("price", BigDecimal.ONE).save();
    vertex.set("price", new BigDecimal("1000"));
    assertThatThrownBy(database::commit).isInstanceOf(ValueOutOfRangeException.class);
    assertThat(database.lookupByRID(rid, true).asVertex().get("price")).isEqualTo(new BigDecimal("0.00"));
  }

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
  void aModifierThatCannotBeAppliedIsRefusedWhenItIsSet() {
    final DocumentType type = database.getSchema().createDocumentType("things");
    final Property amount = type.createProperty("amount", Type.INTEGER);
    type.createProperty("label", Type.STRING);
    type.createProperty("price", Type.DECIMAL);

    assertThatThrownBy(() -> amount.setCustomValue(TypeModifier.CUSTOM_KEY, "3")).isInstanceOf(SchemaException.class)
        .hasMessageContaining("arcadedb_typeModifier").hasMessageContaining("things.amount").hasMessageContaining("cannot be applied");
    assertThatThrownBy(() -> command("sql", "ALTER PROPERTY things.label CUSTOM arcadedb_typeModifier = '3,2'")).satisfies(error -> {
      assertThat(CauseChain.find(error, SchemaException.class)).isNotNull();
      assertThat(error.getMessage()).contains("things.label").contains("cannot be applied");
    });
    assertThatThrownBy(() -> command("sql", "ALTER PROPERTY things.price CUSTOM arcadedb_typeModifier = 'abc'")).satisfies(
        error -> assertThat(CauseChain.find(error, SchemaException.class)).isNotNull());
    assertThatThrownBy(() -> type.getProperty("label").setCustomValue(TypeModifier.CUSTOM_KEY, "0")).isInstanceOf(SchemaException.class);
    assertThat(amount.getCustomValue(TypeModifier.CUSTOM_KEY)).isNull();
    assertThat(type.getProperty("label").getCustomValue(TypeModifier.CUSTOM_KEY)).isNull();
    command("sql", "INSERT INTO things SET amount = 1, label = 'a long label'");
  }

  @Test
  void aBadValueThatIsAlreadyStoredRefusesTheWrite() {
    final DocumentType type = database.getSchema().createDocumentType("things");
    final AbstractProperty amount = (AbstractProperty) type.createProperty("amount", Type.INTEGER);
    // the way a schema file that holds it is read: the declaration is not refused, the writes that meet it are
    amount.replaceCustomValue(TypeModifier.CUSTOM_KEY, "3");

    assertThatThrownBy(() -> command("sql", "INSERT INTO things SET amount = 1")).satisfies(error -> {
      final ValidationException refused = CauseChain.find(error, ValidationException.class);
      assertThat(refused).isNotNull();
      assertThat(refused.getKind()).isEqualTo(ValidationException.Kind.TYPE);
      assertThat(refused.getMessage()).contains("arcadedb_typeModifier").contains("things.amount");
    });
  }

  @Test
  void theRemedyForAnInheritedBadValueNamesTheTypeThatDeclaresIt() {
    final DocumentType parent = database.getSchema().createDocumentType("things");
    final AbstractProperty amount = (AbstractProperty) parent.createProperty("amount", Type.INTEGER);
    database.getSchema().createDocumentType("gadgets").addSuperType(parent);
    amount.replaceCustomValue(TypeModifier.CUSTOM_KEY, "3");

    final String remedy = "ALTER PROPERTY `things`.`amount` CUSTOM arcadedb_typeModifier = null";
    assertThatThrownBy(() -> command("sql", "INSERT INTO gadgets SET amount = 1")).satisfies(
        error -> assertThat(CauseChain.find(error, ValidationException.class).getMessage()).contains("gadgets.amount").endsWith(remedy));

    command("sql", remedy);
    command("sql", "INSERT INTO gadgets SET amount = 1");
  }

  @Test
  void theLimitIsSetAndChangedWithSqlAndTheParsedFormFollowsIt() {
    final DocumentType type = database.getSchema().createDocumentType("labels");
    type.createProperty("name", Type.STRING);
    command("sql", "INSERT INTO labels SET name = 'abcdef'");

    command("sql", "ALTER PROPERTY labels.name CUSTOM arcadedb_typeModifier = '3'");
    assertThat(TypeModifier.of(type.getProperty("name"))).isEqualTo(TypeModifier.length(3));
    assertThatThrownBy(() -> command("sql", "INSERT INTO labels SET name = 'abcd'")).satisfies(TypeModifierTest::assertTooLong);

    command("sql", "ALTER PROPERTY labels.name CUSTOM arcadedb_typeModifier = '5'");
    assertThat(TypeModifier.of(type.getProperty("name"))).isEqualTo(TypeModifier.length(5));
    command("sql", "INSERT INTO labels SET name = 'abcd'");

    command("sql", "ALTER PROPERTY labels.name CUSTOM arcadedb_typeModifier = null");
    assertThat(TypeModifier.of(type.getProperty("name"))).isNull();
    command("sql", "INSERT INTO labels SET name = 'abcdefgh'");

    // a schema that is read again holds the declaration, parsed afresh
    command("sql", "ALTER PROPERTY labels.name CUSTOM arcadedb_typeModifier = '4'");
    reopenDatabase();
    assertThat(TypeModifier.of(database.getSchema().getType("labels").getProperty("name"))).isEqualTo(TypeModifier.length(4));
  }

  @Test
  void theCheapAnswerForATypeFollowsEveryChangeOfADeclaration() {
    final LocalDocumentType parent = (LocalDocumentType) database.getSchema().createDocumentType("parent");
    final LocalDocumentType child = (LocalDocumentType) database.getSchema().createDocumentType("child");
    final LocalDocumentType plain = (LocalDocumentType) database.getSchema().createDocumentType("plain");
    plain.createProperty("other", Type.STRING);
    parent.createProperty("name", Type.STRING);
    child.addSuperType(parent);
    assertThat(child.mayHaveTypeModifiers()).isFalse();
    assertThat(plain.mayHaveTypeModifiers()).isFalse();

    // a declaration in the super type reaches the type below it
    parent.getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, "2");
    assertThat(child.mayHaveTypeModifiers()).isTrue();
    assertThat(plain.mayHaveTypeModifiers()).isFalse();
    assertThatThrownBy(() -> command("sql", "INSERT INTO child SET name = 'abc'")).satisfies(error -> {
      final ValidationException refused = CauseChain.find(error, ValidationException.class);
      assertThat(refused).isNotNull();
      assertThat(refused.getKind()).isEqualTo(ValidationException.Kind.MAX_LENGTH);
    });

    parent.getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, null);
    assertThat(child.mayHaveTypeModifiers()).isFalse();
    command("sql", "INSERT INTO child SET name = 'abc'");

    // a type linked to a super type that declares one, and unlinked again
    parent.getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, "2");
    plain.addSuperType(parent);
    assertThat(plain.mayHaveTypeModifiers()).isTrue();
    plain.removeSuperType(parent);
    assertThat(plain.mayHaveTypeModifiers()).isFalse();

    // a declaration of the type's own property, and the property dropped
    plain.getProperty("other").setCustomValue(TypeModifier.CUSTOM_KEY, "3");
    assertThat(plain.mayHaveTypeModifiers()).isTrue();
    plain.dropProperty("other");
    assertThat(plain.mayHaveTypeModifiers()).isFalse();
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
    assertThat(small.assign(1.125f)).isEqualTo(new BigDecimal("1.13"));
    assertThatThrownBy(() -> small.assign(123.5f)).isInstanceOf(ValueOutOfRangeException.class);
    assertThat(small.assign(Double.NaN)).isEqualTo(Double.NaN);
  }

  @Test
  void aValueThatBreaksAnEarlierDeclarationOnceALaterOneRoundedItIsRefused() {
    final VertexType first = database.getSchema().createVertexType("coarse");
    first.createProperty("price", Type.DECIMAL).setCustomValue(TypeModifier.CUSTOM_KEY, "3,2");
    final VertexType second = database.getSchema().createVertexType("whole");
    second.createProperty("price", Type.DECIMAL).setCustomValue(TypeModifier.CUSTOM_KEY, "3,0");
    database.getSchema().createVertexType("both").addSuperType("coarse").addSuperType("whole");

    // 9.99 fits "3,2", and "3,0" rounds it to 10, which "3,2" cannot hold: the record would store a value its own declaration refuses
    assertThatThrownBy(() -> database.transaction(() -> database.newVertex("both").set("price", new BigDecimal("9.99")).save()))
        .satisfies(TypeModifierTest::assertOverflow);
    assertThat(database.countType("both", false)).isZero();
    database.transaction(() -> database.newVertex("both").set("price", new BigDecimal("0.99")).save());
    assertThat(database.countType("both", false)).isEqualTo(1);
  }

  @Test
  void aDuplicateKeyProbeReadsTheValueThatIsStored() {
    final DocumentType type = database.getSchema().createDocumentType("tags");
    type.createProperty("name", Type.STRING).setCustomValue(TypeModifier.CUSTOM_KEY, "3");
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "tags", "name");
    command("sql", "INSERT INTO tags SET name = 'abc'");

    // 'abc  ' is cut to 'abc' by the modifier, which the unique index holds already: the row is skipped, not refused at commit
    command("sql", "INSERT INTO tags SET name = 'abc  ' ON DUPLICATE KEY SKIP");
    assertThat(database.countType("tags", false)).isEqualTo(1);
    command("sql", "INSERT INTO tags SET name = 'abd  ' ON DUPLICATE KEY SKIP");
    assertThat(database.countType("tags", false)).isEqualTo(2);
  }

  @Test
  void aSkippedRowIsNotValidatedOutsideItsKey() {
    final DocumentType type = database.getSchema().createDocumentType("people");
    type.createProperty("id", Type.INTEGER);
    type.createProperty("nick", Type.STRING).setCustomValue(TypeModifier.CUSTOM_KEY, "3");
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "people", "id");
    command("sql", "INSERT INTO people SET id = 1, nick = 'ann'");

    // the row clashes on id, so it is skipped, though its nick is too long for a row that is saved
    command("sql", "INSERT INTO people SET id = 1, nick = 'annabel' ON DUPLICATE KEY SKIP");
    assertThat(database.countType("people", false)).isEqualTo(1);
    assertThatThrownBy(() -> command("sql", "INSERT INTO people SET id = 2, nick = 'annabel' ON DUPLICATE KEY SKIP")).satisfies(
        TypeModifierTest::assertTooLongAnyLimit);
  }

  @Test
  void aTimeSeriesTypeRefusesTheDeclarationNobodyApplies() {
    command("sql", "CREATE TIMESERIES TYPE metrics TIMESTAMP ts FIELDS (label STRING) SHARDS 1");
    final Property label = database.getSchema().getType("metrics").getProperty("label");

    assertThatThrownBy(() -> command("sql", "ALTER PROPERTY metrics.label CUSTOM arcadedb_typeModifier = '3'")).satisfies(
        error -> assertThat(CauseChain.find(error, SchemaException.class)).isNotNull());
    assertThatThrownBy(() -> ((LocalProperty) label).setCustomValues(Map.of(TypeModifier.CUSTOM_KEY, "3"), null)).isInstanceOf(
        SchemaException.class).hasMessageContaining("TIMESERIES");
    assertThat(label.getCustomValue(TypeModifier.CUSTOM_KEY)).isNull();
    // taking it away stays allowed
    label.setCustomValue(TypeModifier.CUSTOM_KEY, null);
  }

  @Test
  void aModifierStoredOnATimeSeriesTypeStillLoadsAndIsIgnored() throws Exception {
    command("sql", "CREATE TIMESERIES TYPE metrics TIMESTAMP ts FIELDS (label STRING) SHARDS 1");
    database.close();

    // A schema written before the setter refused the declaration: edit the file, the setter paths cannot write it any more
    final Path schemaFile = Path.of(database.getDatabasePath(), "schema.json");
    final JSONObject schema = new JSONObject(Files.readString(schemaFile));
    final JSONObject label = schema.getJSONObject("types").getJSONObject("metrics").getJSONObject("properties").getJSONObject("label");
    label.put("custom", new JSONObject().put(TypeModifier.CUSTOM_KEY, "3"));
    Files.writeString(schemaFile, schema.toString());

    // the load succeeds and warns once, naming the statement that removes the value
    final Logger original = LogManager.instance().getLogger();
    final List<String> warnings = new CopyOnWriteArrayList<>();
    LogManager.instance().setLogger(new Logger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6,
          final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12,
          final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
        log(requester, level, message, exception, context, new Object[] { arg1, arg2, arg3, arg4, arg5, arg6 });
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object... args) {
        if (level == Level.WARNING)
          warnings.add(args == null || args.length == 0 ? message : String.format(message, args));
        original.log(requester, level, message, exception, context, args);
      }

      @Override
      public void flush() {
        original.flush();
      }
    });
    try {
      reopenDatabase();
    } finally {
      LogManager.instance().setLogger(original);
    }
    assertThat(warnings).filteredOn(w -> w.contains("metrics.label")).singleElement().asString()
        .contains("ALTER PROPERTY `metrics`.`label` CUSTOM arcadedb_typeModifier = null");
    final Property loaded = database.getSchema().getType("metrics").getProperty("label");
    assertThat(loaded.getCustomValue(TypeModifier.CUSTOM_KEY)).isEqualTo("3");

    // nothing applies it: a sample longer than the stored limit is written
    database.transaction(() -> database.command("sql", "INSERT INTO metrics SET ts = 1000, label = 'longer than three'").close());
    try (final ResultSet rs = database.query("sql", "SELECT label FROM metrics")) {
      assertThat(rs.next().<String>getProperty("label")).isEqualTo("longer than three");
    }

    // and the remedy the warning names removes it
    command("sql", "ALTER PROPERTY metrics.label CUSTOM arcadedb_typeModifier = null");
    assertThat(database.getSchema().getType("metrics").getProperty("label").getCustomValue(TypeModifier.CUSTOM_KEY)).isNull();
  }

  @Test
  void theBulkSetOfCustomValuesIsCheckedAndRetiresTheCheapAnswerToo() {
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().createDocumentType("bulk");
    final LocalProperty name = (LocalProperty) type.createProperty("name", Type.STRING);
    assertThat(type.mayHaveTypeModifiers()).isFalse();

    assertThatThrownBy(() -> name.setCustomValues(Map.of(TypeModifier.CUSTOM_KEY, "abc"), null)).isInstanceOf(SchemaException.class)
        .hasMessageContaining("cannot be applied");
    assertThat(name.getCustomValue(TypeModifier.CUSTOM_KEY)).isNull();

    name.setCustomValues(Map.of(TypeModifier.CUSTOM_KEY, "3"), null);
    assertThat(type.mayHaveTypeModifiers()).isTrue();
    name.setCustomValues(Map.of(TypeModifier.CUSTOM_KEY, "4"), null);
    assertThat(TypeModifier.of(name)).isEqualTo(TypeModifier.length(4));
  }

  @Test
  void aFloatAndADoubleAreLimitedThroughTheJavaApi() {
    database.getSchema().createDocumentType("floats").createProperty("price", Type.DECIMAL).setCustomValue(TypeModifier.CUSTOM_KEY, "3,2");
    database.transaction(() -> {
      database.newDocument("floats").set("id", 1).set("price", 1.125f).save();
      database.newDocument("floats").set("id", 2).set("price", 1.005d).save();
    });
    final String[] stored = new String[2];
    try (final ResultSet rows = database.query("sql", "SELECT price FROM floats ORDER BY id")) {
      stored[0] = text(rows.next().getProperty("price"));
      stored[1] = text(rows.next().getProperty("price"));
    }
    assertThat(stored).containsExactly("1.13", "1.01");
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument("floats").set("price", 12.5f).save())).satisfies(
        TypeModifierTest::assertOverflow);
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

  private static void assertTooLongAnyLimit(final Throwable error) {
    final ValidationException refused = CauseChain.find(error, ValidationException.class);
    assertThat(refused).isNotNull();
    assertThat(refused.getKind()).isEqualTo(ValidationException.Kind.MAX_LENGTH);
  }

  private static void assertOverflow(final Throwable error) {
    assertThat(CauseChain.find(error, ValueOutOfRangeException.class)).isNotNull()
        .satisfies(refused -> assertThat(refused.getMessage()).startsWith("numeric field overflow"));
  }

  private void command(final String language, final String statement) {
    database.transaction(() -> database.command(language, statement).close());
  }
}
