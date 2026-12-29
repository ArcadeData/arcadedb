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
package com.arcadedb.exception;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.timeseries.TimeSeriesWalkCoarsenedException;
import com.arcadedb.index.fulltext.FullTextQueryParseException;
import com.arcadedb.schema.trigger.JavaTrigger;
import com.arcadedb.schema.trigger.ScriptTriggerExecutor;
import com.arcadedb.schema.trigger.TriggerExecutionException;
import org.graalvm.polyglot.PolyglotException;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Classification contract shared by every wire protocol (issue #5628). The wire modules translate a category into
 * their own vocabulary - a SQLSTATE, a RESP prefix, a MongoDB error code - so the categories themselves have to be
 * stable and have to survive the wrapping a failure picks up on its way out of the engine.
 */
class ErrorCategoryTest {

  @Test
  void nullAndUnknownFailuresAreServerFaults() {
    assertThat(ErrorCategory.of(null)).isEqualTo(ErrorCategory.SERVER);
    assertThat(ErrorCategory.of(new IOException("disk gone"))).isEqualTo(ErrorCategory.SERVER);
    assertThat(ErrorCategory.of(new CommandExecutionException("something broke"))).isEqualTo(ErrorCategory.SERVER);
  }

  @Test
  void arithmeticFailuresAreClientErrors() {
    assertThat(ErrorCategory.of(new ArithmeticErrorException("/ by zero"))).isEqualTo(ErrorCategory.ARITHMETIC);
    assertThat(ErrorCategory.of(new ArithmeticErrorException("long overflow"))).isEqualTo(ErrorCategory.ARITHMETIC);
  }

  @Test
  void aWrappedArithmeticErrorIsStillArithmetic() {
    // The three shapes the engine actually produces: the direct throw, the auto-commit TransactionException
    // wrapper, and the doubly-wrapped CALL path that made #5602 report a client error as a server fault.
    final ArithmeticErrorException arithmetic = new ArithmeticErrorException("long overflow");

    assertThat(ErrorCategory.of(new TransactionException("commit failed", arithmetic))).isEqualTo(ErrorCategory.ARITHMETIC);
    assertThat(ErrorCategory.of(new CommandExecutionException("outer", new TransactionException("inner", arithmetic))))
        .isEqualTo(ErrorCategory.ARITHMETIC);
  }

  @Test
  void aRetryableConflictWinsOverAnArithmeticError() {
    // Same precedence BoltNetworkExecutor.classifyExecutionError documents: a chain carrying both must keep the
    // transient classification, because that is the one a driver acts on.
    final Throwable both = new LockTimeoutException("lock timeout", new ArithmeticErrorException("long overflow"));

    assertThat(ErrorCategory.of(both)).isEqualTo(ErrorCategory.RETRY);
  }

  @Test
  void categoryPriorityBeatsPositionInTheChain() {
    // The conflict sits BELOW the arithmetic error here, the reverse of the case above. Classification is by
    // category priority, not by which type the walk reaches first, so the answer must not change - which is also
    // why ErrorCategory.of walks the chain once per category rather than testing every type per frame.
    final Throwable retryDeeper = new ArithmeticErrorException("long overflow", new LockTimeoutException("lock timeout"));
    final Throwable retryOuter = new LockTimeoutException("lock timeout", new ArithmeticErrorException("long overflow"));

    assertThat(ErrorCategory.of(retryDeeper)).isEqualTo(ErrorCategory.RETRY);
    assertThat(ErrorCategory.of(retryOuter)).isEqualTo(ErrorCategory.RETRY);
  }

  @Test
  void retryableConflictsAreTheirOwnCategory() {
    assertThat(ErrorCategory.of(new ConcurrentModificationException("conflict"))).isEqualTo(ErrorCategory.RETRY);
    assertThat(ErrorCategory.of(new LockTimeoutException("lock"))).isEqualTo(ErrorCategory.RETRY);
    assertThat(ErrorCategory.of(new TransactionException("wrapped", new ConcurrentModificationException("conflict"))))
        .isEqualTo(ErrorCategory.RETRY);
  }

  /**
   * A TimeSeries read a downsample overtook is retryable in the sense a driver acts on - the same read re-issued
   * returns a whole answer at one resolution - even though it is not a transaction conflict and nothing may
   * auto-retry it inside a commit loop. Named here rather than made a {@code NeedRetryException} subtype for
   * exactly that reason, so every wire protocol gives it the answer the HTTP handler gives (503) instead of the
   * gRPC {@code INTERNAL} a retry-driven client reads as a server fault (issue #8166, review of PR #8197).
   */
  @Test
  void aDownsampleOvertakingAReadIsRetryableOnEveryWireProtocol() {
    assertThat(ErrorCategory.of(new TimeSeriesWalkCoarsenedException("block replaced by a downsample")))
        .isEqualTo(ErrorCategory.RETRY);
    assertThat(ErrorCategory.of(
        new CommandExecutionException("wrapped", new TimeSeriesWalkCoarsenedException("block replaced"))))
        .as("and through the wrapper the query engines put around an execution failure").isEqualTo(ErrorCategory.RETRY);
  }

  /**
   * Issue #8591: a query refused heap because the running queries hold the budget they share fits it on its own, so the
   * same request re-issued once they complete can succeed. A query that alone needs more than the budget cannot, and
   * keeps the plain {@link CommandExecutionException} verdict.
   */
  @Test
  void aQueryRefusedItsShareOfTheHeapBudgetIsRetryableOnEveryWireProtocol() {
    assertThat(ErrorCategory.of(new QueryHeapBudgetExceededException("the running queries hold the budget")))
        .isEqualTo(ErrorCategory.RETRY);
    assertThat(ErrorCategory.of(
        new CommandExecutionException("wrapped", new QueryHeapBudgetExceededException("the running queries hold the budget"))))
        .as("and through the wrapper the query engines put around an execution failure").isEqualTo(ErrorCategory.RETRY);
    assertThat(ErrorCategory.of(new CommandExecutionException("the query alone needs more than the whole budget")))
        .isEqualTo(ErrorCategory.SERVER);
  }

  /**
   * Issue #9518: a query the admission gate did not start, because it waited too long or found the queue full, never
   * ran, so the same request re-issued later can succeed.
   */
  @Test
  void aQueryNotAdmittedByTheGateIsRetryableOnEveryWireProtocol() {
    assertThat(ErrorCategory.of(new QueryAdmissionException("the queue is full"))).isEqualTo(ErrorCategory.RETRY);
    assertThat(ErrorCategory.of(new CommandExecutionException("wrapped", new QueryAdmissionException("the queue is full"))))
        .as("and through a wrapper").isEqualTo(ErrorCategory.RETRY);
  }

  /**
   * Issue #14300: a write a follower could not forward because no leader is elected, and a read that could not be confirmed
   * against the quorum, ran nothing and succeed once the cluster has a leader and a quorum again. Neither is a
   * {@link NeedRetryException}, so that no commit loop repeats the wait they already made.
   */
  @Test
  void aClusterWithNoLeaderOrNoQuorumIsRetryableOnEveryWireProtocol() {
    assertThat(new LeaderNotAvailableException("no leader")).isNotInstanceOf(NeedRetryException.class);
    assertThat(ErrorCategory.of(new LeaderNotAvailableException("no leader elected within 20000ms"))).isEqualTo(ErrorCategory.RETRY);
    assertThat(ErrorCategory.of(new CommandExecutionException("wrapped", new LeaderNotAvailableException("no leader"))))
        .as("and through a wrapper").isEqualTo(ErrorCategory.RETRY);

    assertThat(new ReadConsistencyNotConfirmedException("no quorum")).isNotInstanceOf(NeedRetryException.class);
    assertThat(ErrorCategory.of(new ReadConsistencyNotConfirmedException("no quorum"))).isEqualTo(ErrorCategory.RETRY);
    assertThat(ErrorCategory.of(new CommandExecutionException("wrapped", new ReadConsistencyNotConfirmedException("no quorum"))))
        .as("and through a wrapper").isEqualTo(ErrorCategory.RETRY);
  }

  @Test
  void theRemainingClientErrorCategoriesAreRecognised() {
    assertThat(ErrorCategory.of(new DuplicatedKeyException("idx", "k", new RID(1, 1))))
        .isEqualTo(ErrorCategory.DUPLICATED_KEY);
    assertThat(ErrorCategory.of(new RecordNotFoundException("gone", new RID(1, 1)))).isEqualTo(ErrorCategory.NOT_FOUND);
    assertThat(ErrorCategory.of(new SchemaException("Type with name 'Nope' was not found"))).isEqualTo(ErrorCategory.SCHEMA);
    assertThat(ErrorCategory.of(new SecurityException("denied"))).isEqualTo(ErrorCategory.SECURITY);
    assertThat(ErrorCategory.of(new ValidationException("mandatory property"))).isEqualTo(ErrorCategory.VALIDATION);
    assertThat(ErrorCategory.of(new IllegalArgumentException("bad parameter"))).isEqualTo(ErrorCategory.VALIDATION);
    assertThat(ErrorCategory.of(new QueryNotIdempotentException("writes on a query"))).isEqualTo(ErrorCategory.VALIDATION);
    // Issue #7729: it extends CommandExecutionException, so without its own arm it would fall through to SERVER and
    // every wire protocol would report a client type error as the server's fault. It answered VALIDATION as an
    // IllegalArgumentException before it had a type of its own; that verdict has to survive the change.
    assertThat(ErrorCategory.of(new InvalidPropertyTypeException("Property values can not be maps")))
        .isEqualTo(ErrorCategory.VALIDATION);
    assertThat(ErrorCategory.of(new CommandParsingException("bad syntax"))).isEqualTo(ErrorCategory.PARSING);
    assertThat(ErrorCategory.of(new CommandSQLParsingException("bad syntax"))).isEqualTo(ErrorCategory.PARSING);
    assertThat(ErrorCategory.of(new TimeoutException("too slow"))).isEqualTo(ErrorCategory.TIMEOUT);
    // Issue #11803: a CommandExecutionException, which no rule classifies, so a TRUNCATE of a non-empty type was a server fault
    assertThat(ErrorCategory.of(new ObjectInUseException("type is not empty"))).isEqualTo(ErrorCategory.VALIDATION);
    assertThat(ErrorCategory.of(new TransactionException("wrapped", new ObjectInUseException("type is not empty"))))
        .isEqualTo(ErrorCategory.VALIDATION);
  }

  @Test
  void aFailureOfTheCallersOwnScriptIsTheCallersMistake() {
    // Issue #14073: a CommandExecutionException, which no rule classifies, so a script that does not compile was a server fault
    assertThat(ErrorCategory.of(new CommandScriptException("Error on executing user code", new RuntimeException("SyntaxError"))))
        .isEqualTo(ErrorCategory.VALIDATION);
    assertThat(ErrorCategory.of(new TransactionException("wrapped", new CommandScriptException("Error on executing user code"))))
        .as("and through a wrapper").isEqualTo(ErrorCategory.VALIDATION);
    // What the script CALLED failing is carried by the plain type, and keeps the verdict of what failed
    assertThat(ErrorCategory.of(
        new CommandExecutionException("Error on executing user code", new DuplicatedKeyException("idx", "k", new RID(1, 1)))))
        .isEqualTo(ErrorCategory.DUPLICATED_KEY);
    assertThat(ErrorCategory.of(new CommandExecutionException("Error on executing user code", new IOException("disk"))))
        .isEqualTo(ErrorCategory.SERVER);
  }

  @Test
  void anArithmeticErrorIsNotDowngradedToItsCommandExecutionSupertype() {
    // ArithmeticErrorException extends CommandExecutionException on purpose, so the ladder has to test the
    // subtype first or every arithmetic failure silently classifies as a server fault.
    assertThat(ErrorCategory.of(new ArithmeticErrorException("% by zero"))).isNotEqualTo(ErrorCategory.SERVER);
  }

  @Test
  void aGraphqlStyleParsingWrapperDoesNotHideAnArithmeticError() {
    // graphql used to rewrap execution failures as CommandParsingException. Even with that wrapper the
    // arithmetic error underneath has to win, otherwise the caller is told their syntax was invalid.
    final Throwable wrapped = new CommandParsingException("Error on executing GraphQL query",
        new ArithmeticErrorException("/ by zero"));

    assertThat(ErrorCategory.of(wrapped)).isEqualTo(ErrorCategory.ARITHMETIC);
  }

  @Test
  void namingATypeTheSchemaDoesNotDefineIsTheCallersMistake() {
    // SELECT FROM NonExistentType raises SchemaException. Left out of the ladder it fell through to SERVER, so the
    // single most common caller mistake reported as "the server broke" - the misdirection this whole enum exists
    // to remove.
    final SchemaException missingType = new SchemaException("Type with name 'DoesNotExist' was not found");

    assertThat(ErrorCategory.of(missingType)).isEqualTo(ErrorCategory.SCHEMA);
    assertThat(ErrorCategory.of(missingType)).isNotEqualTo(ErrorCategory.SERVER);
    assertThat(ErrorCategory.of(new TransactionException("commit failed", missingType))).isEqualTo(ErrorCategory.SCHEMA);
  }

  @Test
  void aFullTextParseFailureReTypedAsIllegalArgumentIsStillParsing() {
    // Issue #8068: FullTextQuery.search() and HybridSearch re-type FullTextQueryParseException into an
    // IllegalArgumentException so the message reads as the caller's mistake, but the parse exception rides along
    // as the cause. PARSING must win over VALIDATION here, otherwise the same malformed expression classifies as
    // PARSING through SEARCH_INDEX (which lets the FullTextQueryParseException surface directly) and VALIDATION
    // through the full-text and hybrid search functions - a different SQLSTATE / Mongo error code for one input.
    final FullTextQueryParseException parseFailure = new FullTextQueryParseException("unbalanced quote", null);
    final IllegalArgumentException reTyped = new IllegalArgumentException("Invalid full-text query: unbalanced quote",
        parseFailure);

    assertThat(ErrorCategory.of(parseFailure)).isEqualTo(ErrorCategory.PARSING);
    assertThat(ErrorCategory.of(reTyped)).isEqualTo(ErrorCategory.PARSING);
  }

  @Test
  void aCyclicCauseChainTerminates() {
    final CommandExecutionException a = new CommandExecutionException("a");
    final CommandExecutionException b = new CommandExecutionException("b", a);
    a.initCause(b);

    assertThat(ErrorCategory.of(a)).isEqualTo(ErrorCategory.SERVER);
    assertThat(ErrorCategory.classifiedCause(a)).isNull();
  }

  @Test
  void theClassifiedCauseIsTheFrameThatDecidedTheCategoryNotTheWrapper() {
    // Issue #10158: a transport names the failure by this frame, so a driver rebuilds the engine's own type
    final SchemaException schema = new SchemaException("Type 'Missing' was not found");
    final Throwable wrapped = new CommandExecutionException("outer", new TransactionException("inner", schema));

    assertThat(ErrorCategory.classifiedCause(wrapped)).isSameAs(schema);
    assertThat(ErrorCategory.classifiedCause(schema)).isSameAs(schema);
    assertThat(ErrorCategory.classifiedCause(new CommandExecutionException("something broke"))).isNull();
    assertThat(ErrorCategory.classifiedCause(null)).isNull();
  }

  @Test
  void aDatabaseThatExistsButCannotServeIsUnavailableOnEveryWireProtocol() {
    // Issue #10553: a restore holds the name, 'close database' closed it, it is being dropped, an HA install left it mid-swap
    final DatabaseNotAvailableException held = new DatabaseNotAvailableException("Database 'mydb' is not available");

    assertThat(ErrorCategory.of(held)).isEqualTo(ErrorCategory.UNAVAILABLE);
    assertThat(ErrorCategory.of(new TransactionException("commit failed", held))).isEqualTo(ErrorCategory.UNAVAILABLE);
    assertThat(ErrorCategory.of(new CommandExecutionException("outer", new TransactionException("inner", held))))
        .isEqualTo(ErrorCategory.UNAVAILABLE);
    assertThat(ErrorCategory.classifiedCause(new CommandExecutionException("outer", held))).isSameAs(held);
  }

  @Test
  void aWrapperThatParsesDoesNotHideAHeldDatabase() {
    // GraphQL and the query engines wrap execution failures in a CommandParsingException (see ARITHMETIC): the wrapper must
    // not relabel a database the server holds as invalid syntax
    final Throwable wrapped = new CommandParsingException("failed", new DatabaseNotAvailableException("held"));

    assertThat(ErrorCategory.of(wrapped)).isEqualTo(ErrorCategory.UNAVAILABLE);
  }

  @Test
  void aNameThatIsNotADatabaseIsNotUnavailable() {
    // The permanent verdict is the caller's to correct: no retry and no wait makes it succeed. It is a subtype of the transient
    // one, so its own rule above the transient one is what keeps it out, wherever it sits in the chain; and it is the caller's,
    // not a server fault (issue #10795)
    final DatabaseNotFoundException missing = new DatabaseNotFoundException("Database 'nope' does not exist");

    assertThat(ErrorCategory.of(missing)).isEqualTo(ErrorCategory.DATABASE_NOT_FOUND);
    assertThat(ErrorCategory.of(new CommandExecutionException("outer", missing))).isEqualTo(ErrorCategory.DATABASE_NOT_FOUND);
    assertThat(ErrorCategory.classifiedCause(missing)).isSameAs(missing);
    assertThat(ErrorCategory.classifiedCause(new CommandExecutionException("outer", missing))).isSameAs(missing);
  }

  @Test
  void aRetryableConflictWinsOverAHeldDatabase() {
    final LockTimeoutException conflict = new LockTimeoutException("lock timeout", new DatabaseNotAvailableException("held"));

    assertThat(ErrorCategory.of(conflict)).isEqualTo(ErrorCategory.RETRY);
    assertThat(ErrorCategory.classifiedCause(conflict)).isSameAs(conflict);
  }

  @Test
  void theClassifiedCauseFollowsCategoryPriorityNotDepth() {
    final LockTimeoutException conflict = new LockTimeoutException("lock timeout");
    final Throwable retryDeeper = new ArithmeticErrorException("long overflow", conflict);

    assertThat(ErrorCategory.classifiedCause(retryDeeper)).isSameAs(conflict);
  }

  @Test
  void theClassifiedCauseAlwaysClassifiesAsTheWholeChain() {
    final QueryTerminatedException terminated = new QueryTerminatedException("terminated by admin");
    terminated.initCause(new LockTimeoutException("conflict on rollback"));
    final Throwable[] chains = {
        new TransactionException("commit", new DuplicatedKeyException("idx", "[k]", new RID(3, 0))),
        new CommandExecutionException("outer", terminated),
        new IllegalArgumentException("bad", new FullTextQueryParseException("unbalanced quote", null)),
        new CommandExecutionException("outer", new IllegalArgumentException("bad")),
        new DatabaseOperationException("outer", new TimeSeriesWalkCoarsenedException("coarsened")),
        new CommandExecutionException("outer", new SecurityException("denied")) };

    for (final Throwable chain : chains) {
      final Throwable classified = ErrorCategory.classifiedCause(chain);
      assertThat(classified).as("%s", chain).isNotNull();
      assertThat(ErrorCategory.of(classified)).as("%s", chain).isEqualTo(ErrorCategory.of(chain));
    }
  }

  /**
   * A JavaScript trigger refusing a write with {@code throw new Error(...)} was a server fault on every protocol
   * ({@link ErrorCategory#SERVER}), and a Java exception a statement of the script raised sat under the polyglot wrapper. The
   * trigger failure now carries what failed as its cause.
   */
  @Nested
  class TriggerFailureCategory extends TestHelper {
    // Regression: #14980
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

    // Regression: #14980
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

    // Regression: #14980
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

    // Regression: #14980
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
}
