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
package com.arcadedb.schema.trigger;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.Record;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.ValidationException;
import org.graalvm.polyglot.PolyglotException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14980: a JavaScript trigger refusing a write with {@code throw new Error(...)} was a server fault on every protocol
 * ({@link ErrorCategory#SERVER}), and a Java exception a statement of the script raised sat under the polyglot wrapper. The
 * trigger failure now carries what failed as its cause.
 */
class Issue14980TriggerFailureCategoryTest extends TestHelper {

  @Test
  void aJavaScriptThrowIsAValidationFailure() {
    database.command("sql", "CREATE DOCUMENT TYPE Refused");
    database.command("sql",
        "CREATE TRIGGER refuse BEFORE CREATE ON TYPE Refused EXECUTE JAVASCRIPT 'throw new Error(\"too young\")'");

    final Throwable failure = catchThrowable(() -> database.transaction(() -> database.newDocument("Refused").save()));

    assertThat(failure).isInstanceOf(TriggerExecutionException.class).hasMessageContaining("too young");
    assertThat(failure.getCause()).isInstanceOf(ValidationException.class);
    assertThat(ErrorCategory.of(failure)).isEqualTo(ErrorCategory.VALIDATION);
  }

  @Test
  void aJavaExceptionOfAHostCallIsTheCauseItself() {
    database.command("sql", "CREATE DOCUMENT TYPE HostCall");
    database.command("sql", "CREATE TRIGGER host BEFORE CREATE ON TYPE HostCall EXECUTE JAVASCRIPT "
        + "'database.command(\"sql\", \"SELECT FROM NoSuchType\")'");

    final Throwable failure = catchThrowable(() -> database.transaction(() -> database.newDocument("HostCall").save()));

    assertThat(failure).isInstanceOf(TriggerExecutionException.class);
    assertThat(failure.getCause()).isInstanceOf(SchemaException.class);
    assertThat(ErrorCategory.of(failure)).isEqualTo(ErrorCategory.SCHEMA);
    // The polyglot exception holds the guest stack: it is not the cause any more, and it is not lost
    assertThat(failure.getSuppressed()).hasSize(1);
    assertThat(failure.getSuppressed()[0]).isInstanceOf(PolyglotException.class);
  }

  /**
   * CREATE TRIGGER refuses a script that does not parse, so one that fires is a trigger stored before that check or accepted
   * unchecked: a broken definition, which the writer cannot correct, and not the trigger refusing the write.
   */
  @Test
  void aScriptThatDoesNotParseStaysAServerFault() {
    database.command("sql", "CREATE DOCUMENT TYPE Unparsable");
    final ScriptTriggerExecutor executor = new ScriptTriggerExecutor("unparsable", "this is ( not javascript");
    try {
      final Throwable failure = catchThrowable(() -> database.transaction(
          () -> executor.execute(database, database.newDocument("Unparsable"), null)));

      assertThat(failure).isInstanceOf(TriggerExecutionException.class);
      assertThat(failure.getCause()).isInstanceOf(PolyglotException.class);
      assertThat(((PolyglotException) failure.getCause()).isSyntaxError()).isTrue();
      assertThat(ErrorCategory.of(failure)).isEqualTo(ErrorCategory.SERVER);
    } finally {
      executor.close();
    }
  }

  @Test
  void aBrokenJavaTriggerStaysAServerFault() {
    database.command("sql", "CREATE DOCUMENT TYPE BrokenJava");
    database.command("sql",
        "CREATE TRIGGER broken BEFORE CREATE ON TYPE BrokenJava EXECUTE JAVA '" + BrokenJavaTrigger.class.getName() + "'");

    final Throwable failure = catchThrowable(() -> database.transaction(() -> database.newDocument("BrokenJava").save()));

    assertThat(failure).isInstanceOf(TriggerExecutionException.class);
    assertThat(failure.getCause()).isInstanceOf(IllegalStateException.class);
    assertThat(ErrorCategory.of(failure)).isEqualTo(ErrorCategory.SERVER);
  }

  /** A trigger whose Java code is broken: the server's fault, not the caller's. */
  public static class BrokenJavaTrigger implements JavaTrigger {
    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      throw new IllegalStateException("broken trigger code");
    }
  }
}
