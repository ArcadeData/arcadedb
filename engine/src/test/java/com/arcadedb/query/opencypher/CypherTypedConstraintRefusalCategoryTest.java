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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.ObjectInUseException;
import com.arcadedb.exception.ValidationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A {@code CREATE CONSTRAINT ... IS :: <type>} that the stored values, or the property's existing declaration, refuse is the caller's
 * to resolve, as an {@code IS NOT NULL} over nodes that lack the property is: it was a plain command failure, which every protocol
 * answered as a server fault (HTTP 500, Bolt {@code UnknownError}).
 */
class CypherTypedConstraintRefusalCategoryTest extends TestHelper {

  @Test
  void aStoredValueOfAnotherTypeRefusesTheConstraintAsAConflictNotAServerFault() {
    database.command("opencypher", "CREATE (:C {a: 1})").close();

    assertRefused("CREATE CONSTRAINT FOR (n:C) REQUIRE n.a IS :: STRING", "holds 1", ValidationException.class);
    // nothing was left behind: the same constraint over a type the data satisfies is accepted afterwards
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:C) REQUIRE n.a IS :: INTEGER").close();
  }

  @Test
  void aDeclarationThatCannotTakeTheTypeRefusesTheConstraintAsAConflictNotAServerFault() {
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE PROPERTY B.code STRING (regexp '[A-Z]+', max 4)");

    assertRefused("CREATE CONSTRAINT FOR (n:B) REQUIRE n.code IS :: INTEGER", "REGEXP", ObjectInUseException.class);
  }

  private void assertRefused(final String statement, final String messagePart, final Class<? extends Throwable> type) {
    final Throwable refusal = catchThrowable(() -> database.command("opencypher", statement).close());

    assertThat(refusal).as(statement).isNotNull();
    assertThat(CauseChain.contains(refusal, type)).as(statement).isTrue();
    assertThat(ErrorCategory.of(refusal)).as(statement).isEqualTo(ErrorCategory.VALIDATION);
    assertThat(refusal).hasMessageContaining(messagePart);
  }
}
