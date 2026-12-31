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
package com.arcadedb.function;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.Record;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.trigger.JavaTrigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The default bound of {@link GlobalConfiguration#USER_CODE_MAX_NESTING} has to fit the stack of the threads that run user code,
 * for every kind of function and trigger: past the bound the statement is refused with a client error, and a bound that is
 * deeper than the stack is the {@code StackOverflowError} it exists to prevent, one that only shows on a thread with a modest
 * stack (a worker thread of the server, not the thread of a test). {@link UserCodeNestingTest} lowers the bound to keep its
 * recursions short, so this class leaves it at the default and runs each recursion on a thread with a small stack.
 * <p>
 * The stack is 768 KiB: a thread of a 64-bit JVM has 1 MiB by default (more on some platforms), and the frames above the statement
 * (an HTTP handler, a transaction retry loop) take their share of it on a real thread. Measured on a cold JVM, the JavaScript
 * function and trigger take the most stack per level: 64 levels fit 768 KiB and 72 do not (32 fit 512 KiB, 80 fit 1 MiB). The same
 * chain of SQL functions fits 96 levels in 512 KiB, of SQL triggers 128, of Java triggers more than 200. The default has to leave
 * room for the heaviest of them. A path that does not fit means the default has to be lowered, not the stack raised. A
 * StackOverflowError inside the JavaScript engine can also leave its classes uninitialised for the rest of the JVM, which is why a
 * failure of one case can show as a failure of the next.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Timeout(300)
class UserCodeNestingDefaultLimitTest extends TestHelper {
  private static final long STACK_BYTES = 768 * 1024;

  /** Writes a record of the type it is a trigger of, which fires it again. */
  public static class SelfWritingJavaTrigger implements JavaTrigger {
    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      database.newDocument("Jv").set("x", 1).save();
      return true;
    }
  }

  @Test
  void aSqlFunctionThatCallsItselfIsRefusedOnASmallStack() throws InterruptedException {
    database.command("sql", "DEFINE FUNCTION f.rec \"SELECT `f.rec`(:n + 1) AS result\" PARAMETERS [n] LANGUAGE sql").close();

    assertRefusedOnASmallStack("SQL function 'rec'", () -> {
      try (final ResultSet rs = database.query("sql", "SELECT `f.rec`(1) AS r")) {
        rs.next();
      }
    });
  }

  @Test
  void aJavaScriptFunctionThatCallsItselfIsRefusedOnASmallStack() throws InterruptedException {
    database.command("sql",
        "DEFINE FUNCTION js.rec 'return database.query(\"sql\", \"SELECT `js.rec`(1) AS r\").next().getProperty(\"r\")' PARAMETERS [n] LANGUAGE js")
        .close();

    assertRefusedOnASmallStack("JavaScript function 'rec'", () -> {
      try (final ResultSet rs = database.query("sql", "SELECT `js.rec`(1) AS r")) {
        rs.next();
      }
    });
  }

  @Test
  void aSqlTriggerThatWritesARecordOfItsOwnTypeIsRefusedOnASmallStack() throws InterruptedException {
    database.command("sql", "CREATE DOCUMENT TYPE Rec").close();
    database.command("sql", "CREATE TRIGGER rec1 AFTER CREATE ON TYPE Rec EXECUTE SQL 'INSERT INTO Rec SET x = $record.x + 1'").close();

    assertRefusedOnASmallStack("SQL trigger 'rec1'", () -> {
      database.begin();
      try {
        database.command("sql", "INSERT INTO Rec SET x = 1").close();
      } finally {
        database.rollback();
      }
    });
  }

  @Test
  void aJavaScriptTriggerThatWritesARecordOfItsOwnTypeIsRefusedOnASmallStack() throws InterruptedException {
    database.command("sql", "CREATE DOCUMENT TYPE Jr").close();
    database.command("sql",
        "CREATE TRIGGER jr1 AFTER CREATE ON TYPE Jr EXECUTE JAVASCRIPT 'database.command(\"sql\", \"INSERT INTO Jr SET x = 1\")'").close();

    assertRefusedOnASmallStack("JavaScript trigger 'jr1'", () -> {
      database.begin();
      try {
        database.command("sql", "INSERT INTO Jr SET x = 1").close();
      } finally {
        database.rollback();
      }
    });
  }

  @Test
  void aJavaTriggerThatWritesARecordOfItsOwnTypeIsRefusedOnASmallStack() throws InterruptedException {
    database.command("sql", "CREATE DOCUMENT TYPE Jv").close();
    database.command("sql", "CREATE TRIGGER jv1 AFTER CREATE ON TYPE Jv EXECUTE JAVA '" + SelfWritingJavaTrigger.class.getName() + "'")
        .close();

    assertRefusedOnASmallStack("Java trigger 'jv1'", () -> {
      database.begin();
      try {
        database.newDocument("Jv").set("x", 1).save();
      } finally {
        database.rollback();
      }
    });
  }

  /** Runs {@code statement} on a thread with {@link #STACK_BYTES} of stack and expects the refusal of the default bound. */
  private void assertRefusedOnASmallStack(final String what, final Runnable statement) throws InterruptedException {
    final AtomicReference<Throwable> thrown = new AtomicReference<>();
    final Thread thread = new Thread(null, () -> {
      try {
        statement.run();
      } catch (final Throwable t) {
        thrown.set(t);
      }
    }, "user-code-nesting-small-stack", STACK_BYTES);
    thread.start();
    thread.join();

    final int bound = (Integer) GlobalConfiguration.USER_CODE_MAX_NESTING.getDefValue();
    assertThat(thrown.get()).as("the statement must be refused, not end in %s", thrown.get())
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining(what).hasMessageContaining("nested " + bound + " deep");
  }
}
