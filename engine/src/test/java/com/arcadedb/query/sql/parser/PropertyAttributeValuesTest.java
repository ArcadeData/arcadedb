/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.query.sql.parser;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Property;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The evaluation of the value of a schema statement with no record (issue #12809): a record attribute in it is refused, and the flag
 * that asks for it never outlives the call that set it, nor replaces the ask of a caller that made it first.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PropertyAttributeValuesTest extends TestHelper {

  private BasicCommandContext context() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    return context;
  }

  private Expression parse(final String expression) {
    return new SQLAntlrParser(database).parseExpression(expression);
  }

  @Test
  void aConstantIsEvaluatedAndTheFlagIsNotLeftBehind() {
    final BasicCommandContext context = context();

    assertThat(PropertyAttributeValues.evaluateConstant(parse("'x'"), context)).isEqualTo("x");
    assertThat(PropertyAttributeValues.evaluateConstant(parse("1 + 2"), context)).isEqualTo(3);
    assertThat(PropertyAttributeValues.evaluateConstant(parse("null"), context)).isNull();

    assertThat(context.getCachedValue(SuffixIdentifier.RECORD_ATTRIBUTE_NEEDS_RECORD)).isNull();
  }

  @Test
  void aRecordAttributeIsRefusedAndTheFlagIsNotLeftBehindEither() {
    final BasicCommandContext context = context();

    assertThatThrownBy(() -> PropertyAttributeValues.evaluateConstant(parse("@rid"), context)).isInstanceOf(
        CommandSemanticException.class).hasMessageContaining("'@rid'").hasMessageContaining("the value must be a constant");
    assertThatThrownBy(() -> PropertyAttributeValues.evaluateConstant(parse("@type + 'x'"), context)).isInstanceOf(
        CommandSemanticException.class);

    // the context is shared by the statements of a script: the next one reads a record attribute as null again
    assertThat(context.getCachedValue(SuffixIdentifier.RECORD_ATTRIBUTE_NEEDS_RECORD)).isNull();
    assertThat(parse("@rid").execute((Identifiable) null, context)).isNull();
  }

  @Test
  void theAskOfACallerThatMadeItFirstIsKept() {
    final BasicCommandContext context = context();
    context.setCachedValue(SuffixIdentifier.RECORD_ATTRIBUTE_NEEDS_RECORD, SuffixIdentifier.IN_EVERY_READ);

    assertThat(PropertyAttributeValues.evaluateConstant(parse("'x'"), context)).isEqualTo("x");
    assertThat(context.getCachedValue(SuffixIdentifier.RECORD_ATTRIBUTE_NEEDS_RECORD)).isSameAs(SuffixIdentifier.IN_EVERY_READ);

    assertThatThrownBy(() -> PropertyAttributeValues.evaluateConstant(parse("@rid"), context)).isInstanceOf(
        CommandSemanticException.class);
    assertThat(context.getCachedValue(SuffixIdentifier.RECORD_ATTRIBUTE_NEEDS_RECORD)).isSameAs(SuffixIdentifier.IN_EVERY_READ);
  }

  /*
   * Issue #13030: {@code ALTER PROPERTY <type>.<property> <attribute>} dereferenced the value of the attribute when the
   * statement named none, and answered HTTP 500 with a raw {@code NullPointerException}. The grammar lets the value be absent
   * and the engine's own rule for an absent value is that it means true for a flag attribute: {@code CREATE PROPERTY ...
   * (MANDATORY)} sets the flag, and the parser says so in as many words. An attribute that takes a value is refused with a
   * message that names it, as a client error.
   */
  private void createAlterPropertySchema() {
    database.command("sql", "CREATE DOCUMENT TYPE P BUCKETS 1");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE PROPERTY P.s STRING");
    database.transaction(() -> database.newDocument("P").set("k", 1).set("s", "x").save());
  }

  // Regression: #13030
  @Test
  void aFlagAttributeWithoutAValueIsTurnedOn() {
    createAlterPropertySchema();
    database.command("sql", "ALTER PROPERTY P.k MANDATORY");

    assertThat(property("k").isMandatory()).isTrue();
    // the record of the type has no value for it, so the statement is refused on the next one
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument("P").set("s", "y").save()))
        .hasMessageContaining("mandatory");
  }

  // Regression: #13030
  @Test
  void everyFlagAttributeWithoutAValueIsTurnedOn() {
    createAlterPropertySchema();
    database.command("sql", "ALTER PROPERTY P.k NOTNULL");
    assertThat(property("k").isNotNull()).isTrue();

    database.command("sql", "ALTER PROPERTY P.k READONLY");
    assertThat(property("k").isReadonly()).isTrue();

    database.command("sql", "ALTER PROPERTY P.k HIDDEN");
    assertThat(property("k").isHidden()).isTrue();

    database.command("sql", "ALTER PROPERTY P.k EXTERNAL");
    assertThat(property("k").isExternal()).isTrue();
  }

  // Regression: #13030
  @Test
  void aFlagAttributeWithAValueStillTurnsItOnAndOff() {
    createAlterPropertySchema();
    database.command("sql", "ALTER PROPERTY P.k MANDATORY true");
    assertThat(property("k").isMandatory()).isTrue();

    database.command("sql", "ALTER PROPERTY P.k MANDATORY false");
    assertThat(property("k").isMandatory()).isFalse();
  }

  // Regression: #13030
  @Test
  void anAttributeThatTakesAValueIsRefusedWithoutOne() {
    createAlterPropertySchema();
    final String compression = property("s").getCompression();

    for (final String attribute : new String[] { "MAX", "MIN", "REGEXP", "COMPRESSION" }) {
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY P.s " + attribute))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining(attribute);

      assertThat(property("s").getMax()).as("the MAX of the property").isNull();
      assertThat(property("s").getMin()).as("the MIN of the property").isNull();
      assertThat(property("s").getRegexp()).as("the REGEXP of the property").isNull();
      assertThat(property("s").getCompression()).as("the COMPRESSION of the property").isEqualTo(compression);
    }
  }

  // Regression: #13030
  @Test
  void aDefaultWithoutAValueIsRefused() {
    createAlterPropertySchema();
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY P.s DEFAULT"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("Default value");

    assertThat(property("s").getDefaultValueDefinition()).as("the default of the property").isNull();
  }

  // Regression: #13030
  @Test
  void aNameWithoutAValueIsRefused() {
    createAlterPropertySchema();
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY P.s NAME"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("NAME");

    assertThat(property("s")).as("the property keeps its name").isNotNull();
  }

  // Regression: #13030
  @Test
  void aFlagAttributeWithoutAValueIsRendered() {
    createAlterPropertySchema();
    final Statement statement = new SQLAntlrParser(null).parse("ALTER PROPERTY P.k MANDATORY");
    assertThat(statement.toString()).isEqualTo("ALTER PROPERTY P.k MANDATORY");

    // the rendering is what EXPLAIN and PROFILE answer as the statement's text
    final ResultSet explained = database.command("sql", "EXPLAIN ALTER PROPERTY P.k MANDATORY");
    assertThat(explained.hasNext()).isTrue();
    assertThat(explained.next().<String>getProperty("executionPlanAsString")).contains("ALTER PROPERTY P.k MANDATORY");
  }

  private Property property(final String name) {
    return database.getSchema().getType("P").getProperty(name);
  }
}
