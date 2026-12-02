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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.BasicCommandContext;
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
}
