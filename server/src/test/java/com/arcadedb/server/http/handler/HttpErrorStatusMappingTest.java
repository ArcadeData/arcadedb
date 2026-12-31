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
package com.arcadedb.server.http.handler;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.RID;
import com.arcadedb.engine.timeseries.TimeSeriesWalkCoarsenedException;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.DatabaseOperationInProgressException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.GraphBatchInProgressException;
import com.arcadedb.exception.InvalidPropertyTypeException;
import com.arcadedb.exception.LeaderNotAvailableException;
import com.arcadedb.exception.LinkedCommitIncompleteException;
import com.arcadedb.exception.QueryAdmissionException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.exception.ReadConsistencyNotConfirmedException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TransactionCommittedRemotelyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.TransactionOutcomeUnknownException;
import com.arcadedb.exception.VectorGraphBuildRefusedException;
import com.arcadedb.index.fulltext.FullTextQueryParseException;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.UnstartedHttpServers;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.HttpSessionException;
import com.arcadedb.server.http.RequestBodyTooLargeException;
import com.arcadedb.server.http.RequestStillInFlightException;
import com.arcadedb.server.http.ResultSetTooLargeException;
import com.arcadedb.server.http.RetryLaterException;
import com.arcadedb.server.http.UnsupportedContentEncodingException;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.io.Sender;
import io.undertow.server.HttpServerExchange;
import io.undertow.server.RequestTooBigException;
import io.undertow.util.HeaderMap;
import io.undertow.util.Methods;
import java.io.EOFException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.ArgumentCaptor;
import org.mockito.invocation.Invocation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * How {@link AbstractServerHttpHandler} maps a failure to the HTTP status, body and log line it answers with, driven
 * through real handlers without a server: the status must not depend on the wrappers around the failure, and the
 * body must not leak what production mode conceals.
 */
class HttpErrorStatusMappingTest {
  /*
   * Issue #10395: what a client is told of a request body that did not parse, and what the log keeps. It runs in the default lane, where
   * {@link MalformedRequestBodyIT} does not: the parser position is told, a body or a member name never is, whatever the body holds.
   * The exceptions are the real ones the JSON classes throw.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  private static final String FIXED_TEXT = "the body is not a JSON object";
  private static final String POSITION   = "[A-Za-z .()']+ at line \\d+ column \\d+";

  // Regression: #10395 a body that did not parse is told by its parser position, never by its content
  @Test
  void aTruncatedObjectIsToldByItsPosition() {
    assertThat(describeObject("{\"command\":")).matches(POSITION).startsWith("End of input");
    assertThat(describeObject("{\"command\":\"x\" \"password\":\"hunter2\"}")).matches(POSITION).doesNotContain("hunter2");
  }

  // Regression: #10395 a body that did not parse is told by its parser position, never by its content
  @Test
  void aTruncatedArrayIsToldByItsPosition() {
    final String described = describeArray("[1, 2,");

    assertThat(described).matches(POSITION);
  }

  // Regression: #10395 a body that did not parse is told by its parser position, never by its content
  @Test
  void aScalarBodyIsNotQuoted() {
    // "Not a JSON Object: <the body>" is what the parser raises for a scalar: it quotes the body, so the fixed text is told instead
    for (final String body : new String[] { "123", "true", "null", "\"hunter2-secret\"", "hunter2-secret", "\"hunter2 at line 5 column 3\"",
        "hunter2 at line 5 column 3" })
      assertThat(describeObject(body)).as(body).isEqualTo(FIXED_TEXT);
  }

  // Regression: #10395 a body that did not parse is told by its parser position, never by its content
  @Test
  void aMemberNameIsNotTold() {
    assertThat(describeObject("{hunter2-secret:")).doesNotContain("hunter2").doesNotContain("$.");
    assertThat(describeObject("{\"a\":{\"hunter2-secret\":")).doesNotContain("hunter2").doesNotContain("$.");
  }

  // Regression: #10395 a body that did not parse is told by its parser position, never by its content
  @Test
  void aMessageThatIsNotTheParsersPositionFallsBackToTheFixedText() {
    assertThat(AbstractServerHttpHandler.describeParseFailure(new IllegalStateException("Not a JSON Object: \"hunter2 at line 1 column 2\""))).isEqualTo(FIXED_TEXT);
    assertThat(AbstractServerHttpHandler.describeParseFailure(new IllegalStateException((String) null))).isEqualTo(FIXED_TEXT);
    assertThat(AbstractServerHttpHandler.describeParseFailure(new IllegalStateException("   "))).isEqualTo(FIXED_TEXT);
  }

  // Regression: #10395 a body that did not parse is told by its parser position, never by its content
  @Test
  void theInnermostCauseIsTheOneTold() {
    final Exception wrapped = new RuntimeException("Invalid JSON object format: {\"password\":\"hunter2\"",
        new IllegalArgumentException("End of input at line 1 column 22 path $.password"));

    assertThat(AbstractServerHttpHandler.describeParseFailure(wrapped)).isEqualTo("End of input at line 1 column 22");
  }

  // Regression: #10395 a body that did not parse is told by its parser position, never by its content
  @Test
  void aLongVerdictIsCapped() {
    final String described = AbstractServerHttpHandler.describeParseFailure(new IllegalStateException("x".repeat(500) + " at line 1 column 2"));

    assertThat(described).hasSizeLessThanOrEqualTo(203);
  }

  private static String describeObject(final String body) {
    try {
      new JSONObject(body);
    } catch (final Exception e) {
      return AbstractServerHttpHandler.describeParseFailure(e);
    }
    throw new AssertionError("the body parsed as an object: " + body);
  }

  private static String describeArray(final String body) {
    try {
      new JSONArray(body);
    } catch (final Exception e) {
      return AbstractServerHttpHandler.describeParseFailure(e);
    }
    throw new AssertionError("the body parsed as an array: " + body);
  }

  // Regression: #6201 the status of a failure must not depend on the transaction wrapper around it
  /**
   * Regression test for issue #6201: the HTTP status a failure is answered with must not depend on whether the
   * failure happened to be raised inside a transaction wrapper.
   * <p>
   * {@code DatabaseAbstractHandler} runs {@code execute()} inside the engine's retrying transaction, and the error
   * mapping in {@link AbstractServerHttpHandler} used to be three hand-written {@code instanceof} chains - one for
   * an exception that arrived as itself, one inside the {@code CommandExecutionException} arm and one inside the
   * {@code TransactionException} arm. They were mirrors maintained by hand and were never complete: every new
   * mapping (#4350, #5064, #5191, #5602, #5935, #6191) had to be added to each chain separately, and the half that
   * was missed took a second issue to notice. {@code NeedRetryException} (503) and {@code RecordNotFoundException}
   * (404) were the pair still missing when #6201 was filed, so a retryable conflict raised while a command ran was
   * answered as an opaque 500 "Error on transaction commit" - and a client whose retry policy keys on 503 gave up
   * on a write that would have succeeded on retry.
   * <p>
   * This test pins the property rather than the individual arms: for every mapped exception, the bare exception and
   * the same exception wrapped in each of the two generic wrappers must produce the SAME status. A future mapping
   * added to only one branch of the classification fails here.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ErrorStatusParity {
    @RegisterExtension
    static final UnstartedHttpServers HTTP_SERVERS = new UnstartedHttpServers();

    /** One mapped failure: how to build it, and the status the contract says it is answered with. */
    private record MappedFailure(String name, int expectedStatus, Supplier<RuntimeException> factory) {
    }

    private static final List<MappedFailure> MAPPED_FAILURES = List.of(
        // The pair #6201 was filed for: both existed only on the un-wrapped chain.
        new MappedFailure("ConcurrentModificationException", 503,
            () -> new ConcurrentModificationException("Record modified by another transaction")),
        new MappedFailure("RecordNotFoundException", 404,
            () -> new RecordNotFoundException("Record not found", new RID(1, 1))),
        // A database closed out from under an in-flight request by an HA snapshot-reinstall resync (issue #5977
        // pattern) is a transient condition, not a permanent failure - it used to fall through to a hard 500,
        // which a remote client's own retry-on-503 loop never saw (issue #6770). The reinstall closes the handle FOR
        // REOPEN, which is what raises this subtype (issue #8199).
        new MappedFailure("DatabaseIsReopeningException", 503, () -> new DatabaseIsReopeningException("mydb")),
        // A DROP/CLOSE DATABASE or a shutdown closed the handle for good: no retry against the same name can succeed,
        // so it is not a 503 any more (issue #8199).
        new MappedFailure("DatabaseIsClosedException", 404, () -> new DatabaseIsClosedException("mydb")),
        // A TimeSeries read a DOWNSAMPLE overtook: the rows it had not reached were replaced by coarser ones, so no
        // answer it can still produce is at one resolution and it refuses instead of returning a silently short one
        // (issue #8166). Transient in the same sense as the two above - downsampling is a maintenance event, not a
        // per-request one - so the same read re-issued succeeds, and answering the generic 500 would have hidden
        // that from exactly the PromQL/Grafana client the refusal was added for (review of PR #8197).
        new MappedFailure("TimeSeriesWalkCoarsenedException", 503,
            () -> new TimeSeriesWalkCoarsenedException("Sealed block [1..2] was replaced by a downsample")),
        // A query refused its share of the heap budget all the running queries share (issue #8591): it fits the budget
        // on its own, so the same request re-issued once the others complete can succeed. It extends
        // CommandExecutionException, whose generic arm answers 500.
        new MappedFailure("QueryHeapBudgetExceededException", 503,
            () -> new QueryHeapBudgetExceededException("Query heap budget exceeded: the running queries hold it")),
        // A vector search refused the graph build it needed because the build does not fit the heap (issue #11497): nothing
        // was built, so the same request re-issued once the heap has room can succeed. A QueryHeapBudgetExceededException, so it
        // takes that arm; through SQL it can arrive one CommandExecutionException down, the wrapped shape this table also runs.
        new MappedFailure("VectorGraphBuildRefusedException", 503,
            () -> new VectorGraphBuildRefusedException("The query needs the graph of vector index 'Doc[vector]' built")),
        // A query the admission gate did not start because it waited too long or found the queue full (issue #9518): nothing
        // of it ran, so the same request re-issued later can succeed. It extends CommandExecutionException too.
        new MappedFailure("QueryAdmissionException", 503,
            () -> new QueryAdmissionException("Query not started because it waited 30000ms in the queue")),
        // A query that ran out of the time its caller gave it (a TIMEOUT clause) or the operator gave the caller (the group
        // readTimeout): the server did what it was told, so not a 5xx, and the same request with a larger limit or a narrower
        // query can succeed (issue #12923). It answered the generic 500. Not 408, which a browser resends by itself.
        new MappedFailure("TimeoutException", 400, () -> new TimeoutException("Timeout expired: TIMEOUT clause of 1ms")),
        // A permanent DROP DATABASE race (not the transient resync above) that lost the retry-then-reresolve round trip:
        // allowLoad=false found no database under the name. An accurate 404, not the generic 500 the un-typed
        // DatabaseOperationException used to fall through to (issue #6778, #6770 follow-up), and since issue #10872 the
        // resolver says so with its own type.
        new MappedFailure("DatabaseNotFoundException", 404, () -> new DatabaseNotFoundException("Database 'mydb' does not exist")),
        // A database that is there and that an operator or the cluster holds (closed by command, being restored or dropped):
        // 503, not the 404 of a name that is no database (issue #10872).
        new MappedFailure("DatabaseNotAvailableException", 503,
            () -> new DatabaseNotAvailableException("Database 'mydb' is not available", DatabaseNotAvailableException.Reason.CLOSED)),
        // The mappings each earlier issue had to add to two or three chains by hand.
        new MappedFailure("DuplicatedKeyException", 409, () -> new DuplicatedKeyException("Idx", "[1]", new RID(1, 1))),
        new MappedFailure("TransactionCommittedRemotelyException", 409,
            () -> new TransactionCommittedRemotelyException("committed cluster-wide, do not retry",
                new IllegalStateException("simulated local apply failure"))),
        new MappedFailure("LinkedCommitIncompleteException", 409,
            () -> new LinkedCommitIncompleteException("committed, to be completed")),
        // Issue #11887: a write handed on - by the leader to the replication, or by a follower to a leader whose connection was
        // lost mid-request - whose outcome is unknown. It was a 500 "Error on transaction commit" naming the cause
        // (java.io.EOFException on the follower), which a client cannot tell from a server fault.
        new MappedFailure("TransactionOutcomeUnknownException", 504,
            () -> new TransactionOutcomeUnknownException("The connection to the leader was lost before it answered",
                new EOFException("EOF reached while reading"))),
        // A write a follower had to forward found no elected leader within its wait: nothing ran, an election clears it. It was a
        // 500 "Error on transaction commit" after the whole wait
        new MappedFailure("LeaderNotAvailableException", 503,
            () -> new LeaderNotAvailableException("Cannot forward command to leader: no leader elected within 20000ms")),
        // A LINEARIZABLE read that found no quorum to confirm it within the quorum timeout: nothing was served. It was a 500
        // "Internal error" (the Raft module's ReplicationException)
        new MappedFailure("ReadConsistencyNotConfirmedException", 503,
            () -> new ReadConsistencyNotConfirmedException("A LINEARIZABLE read of database 'db' could not be confirmed against the quorum")),
        new MappedFailure("ServerIsNotTheLeaderException", 400,
            () -> new ServerIsNotTheLeaderException("Not the leader", "192.168.0.1:2480")),
        new MappedFailure("SecurityException", 403, () -> new SecurityException("Not allowed")),
        // Not a SecurityException - it extends ServerException - so asking for either type alone is a half-answer.
        new MappedFailure("ServerSecurityException", 403, () -> new ServerSecurityException("Not allowed")),
        new MappedFailure("QueryNotIdempotentException", 400,
            () -> new QueryNotIdempotentException("Query is not idempotent")),
        new MappedFailure("JSONException", 400, () -> new JSONException("Missing property 'command'")),
        new MappedFailure("IllegalArgumentException", 400, () -> new IllegalArgumentException("Unparseable limit")),
        // Issue #7729. It extends CommandExecutionException, whose arm answers 500, so it needs its own arm ahead of
        // that one - exactly like ArithmeticErrorException. It answered 400 as an IllegalArgumentException before it
        // had a type of its own, and a value the caller cannot store is the caller's error either way.
        new MappedFailure("InvalidPropertyTypeException", 400,
            () -> new InvalidPropertyTypeException(
                "TypeError: InvalidPropertyType - Property values can only be of primitive types or arrays thereof.")),
        new MappedFailure("CommandParsingException", 400, () -> new CommandParsingException("Unknown variable 'x'")),
        // Issue #8343: an identical request is still executing, here or - rebuilt by a follower from the leader's answer
        // to a forwarded SQL write - on the leader. It reached this chain inside the auto-commit wrapper as a plain
        // TransactionException and left as a 500, so the wrapped shapes are the ones that matter most.
        new MappedFailure("RequestStillInFlightException", 409,
            () -> new RequestStillInFlightException("Retry it later with the same X-Request-Id", 5)),
        // Issue #8355: a node the follower forwarded a SQL write to refused it before running it, with a back-off (a
        // snapshot install). Rebuilt by the follower, it reached this chain as a plain TransactionException and left as
        // a 500 with no back-off, so the wrapped shapes are again the ones that matter.
        new MappedFailure("RetryLaterException", 503,
            () -> new RetryLaterException("Server is installing a snapshot, please retry", 5)),
        // Issue #11907: a load refused because another GraphBatch is open on the database. Nothing of it ran and it succeeds once
        // the other one is closed, but it answered the generic 500 "Internal error" with a logged stack trace.
        new MappedFailure("GraphBatchInProgressException", 409,
            () -> new GraphBatchInProgressException("A GraphBatch is already in progress on this database")));

    /**
     * The property itself: bare, wrapped in {@code TransactionException} (what the auto-commit wrapper produced),
     * and wrapped in {@code CommandExecutionException} (what a script or a command planner produces) must all
     * answer the same status.
     */
    @TestFactory
    Stream<DynamicTest> statusIsTheSameWrappedAndUnwrapped() {
      return MAPPED_FAILURES.stream().map(failure -> DynamicTest.dynamicTest(failure.name(), () -> {
        final HandledResponse bare = handle(failure.factory().get());
        assertThat(bare.statusCode)
            .as("%s raised directly must answer %d (body=%s)", failure.name(), failure.expectedStatus(), bare.body)
            .isEqualTo(failure.expectedStatus());

        final HandledResponse inTransaction = handle(
            new TransactionException("Error on executing command", failure.factory().get()));
        assertThat(inTransaction.statusCode)
            .as("%s raised INSIDE the auto-commit transaction wrapper must answer the same %d, not a generic 500"
                + " (body=%s)", failure.name(), failure.expectedStatus(), inTransaction.body)
            .isEqualTo(failure.expectedStatus());

        final HandledResponse inCommand = handle(
            new CommandExecutionException("Error on command execution", failure.factory().get()));
        assertThat(inCommand.statusCode)
            .as("%s wrapped by a command planner must answer the same %d (body=%s)", failure.name(),
                failure.expectedStatus(), inCommand.body)
            .isEqualTo(failure.expectedStatus());
      }));
    }

    // Regression: #12923 a statement that ran out of its time limit is a 400 "Timeout", not a 500
    /**
     * Issue #12923: the timeout is named in the label and in the exception field, however deep the engine wrapped it, so a client
     * tells it from the other 400s and the remote client rebuilds the type.
     */
    @Test
    void aTimeoutIsNamedHoweverDeepItIsWrapped() {
      final HandledResponse response = handle(new TransactionException("Error on executing command",
          new CommandExecutionException("Error on command execution",
              new CommandExecutionException("Error on executing script", new TimeoutException("Timeout on iteration")))));

      assertThat(response.statusCode).isEqualTo(400);
      final JSONObject json = new JSONObject(response.body);
      assertThat(json.getString("error")).isEqualTo("Timeout");
      assertThat(json.getString("exception")).isEqualTo(TimeoutException.class.getName());
      assertThat(json.getString("detail")).contains("Timeout on iteration");
    }

    /**
     * Issue #12923: a timeout is decided last, as {@code ErrorCategory} decides it for the other protocols. A failure that carries
     * a timeout somewhere in its chain keeps its own answer, and so does a timeout that carries a more specific failure.
     */
    @Test
    void aTimeoutDoesNotOverrideAMoreSpecificFailure() {
      // an unknown outcome caused by a timeout stays the 504 that tells the client not to resend
      assertThat(handle(new TransactionOutcomeUnknownException("The leader did not answer",
          new TimeoutException("Timeout on waiting for the leader"))).statusCode).isEqualTo(504);
      // a conflict stays retryable
      assertThat(handle(new TransactionException("Error on executing command",
          new ConcurrentModificationException("Record modified", new TimeoutException("Timeout on locking")))).statusCode)
          .isEqualTo(503);
      // a duplicated key stays a conflict
      assertThat(handle(new CommandExecutionException("Error on command execution",
          new TimeoutException("Timeout", new DuplicatedKeyException("Idx", "[1]", new RID(1, 1))))).statusCode).isEqualTo(409);
      // COMMIT RETRY giving up at the command deadline carries the conflict as its cause: the other protocols classify it as the
      // conflict, so it is not reported as a timeout here, and keeps the answer it had
      assertThat(handle(new TimeoutException("COMMIT RETRY gave up after 1 of 10 attempts: the command exceeded the timeout",
          new ConcurrentModificationException("Record modified"))).statusCode).isEqualTo(500);
    }

    /**
     * Issue #12923 with #13251: a COMMIT RETRY block that committed part of its work and then reached the command deadline raises
     * the timeout over the {@code TransactionException} that says so. It must not be answered as a statement to send again with a
     * larger limit: it keeps the 500.
     */
    @Test
    void aTimeoutOverAPartialCommitIsNotAnsweredAsATimeout() {
      final Supplier<RuntimeException> partial = () -> new TimeoutException(
          "COMMIT RETRY gave up after 2 of 10 attempts: the command exceeded the timeout",
          new TransactionException("COMMIT RETRY block committed part of its work before failing with "
              + "ConcurrentModificationException (Record modified). It is not retried"));

      assertThat(handle(partial.get()).statusCode).isEqualTo(500);
      assertThat(handle(new TransactionException("Error on executing command", partial.get())).statusCode).isEqualTo(500);
      assertThat(handle(new CommandExecutionException("Error on command execution", partial.get())).statusCode).isEqualTo(500);
    }

    /**
     * The concrete defect reported in #6201: a lost MVCC race inside the auto-commit wrapper answered 500
     * "Error on transaction commit", which tells a client neither that the write can be re-driven nor why it
     * failed. {@code PostBatchHandler} documents the contract as "NeedRetryException -> 503".
     */
    @Test
    void aConflictInsideTheAutoCommitWrapperIsReportedAsRetryable() {
      final HandledResponse response = handle(new TransactionException("Error on executing command",
          new ConcurrentModificationException("Record #1:1 modified by another transaction")));

      assertThat(response.statusCode).isEqualTo(503);
      final JSONObject json = new JSONObject(response.body);
      assertThat(json.getString("error")).isEqualTo("Cannot execute command");
      // The typed exception survives too: the remote Java driver and the HA leader-exception reconstruction both
      // rebuild the retryable type from this field, and a generic TransactionException is not retryable.
      assertThat(json.getString("exception")).isEqualTo(ConcurrentModificationException.class.getName());
    }

    /**
     * The concrete defect reported in #6770: a follower's database closes out from under an in-flight read or write
     * request while an HA snapshot-reinstall resync (issue #5977 pattern) is running. Before this fix that degraded
     * to a hard 500 "Internal error" - opaque to a client, and invisible to {@code RemoteHttpComponent}'s
     * NeedRetryException-driven auto-retry, which only fires on a 503. A resync closing and reinstalling the
     * database is transient by construction (the fresh handle the retry resolves sees the reinstalled database), so
     * it must be reported the same retryable way a Raft conflict already is.
     */
    @Test
    void aDatabaseClosedByAConcurrentResyncIsReportedAsRetryable() {
      final HandledResponse response = handle(new DatabaseIsReopeningException("mydb"));

      assertThat(response.statusCode).isEqualTo(503);
      final JSONObject json = new JSONObject(response.body);
      assertThat(json.getString("exception")).isEqualTo(DatabaseIsReopeningException.class.getName());
    }

    /**
     * Issue #8199: the 503 above used to be given to EVERY closed database, so a DROP/CLOSE DATABASE or a shutdown racing
     * a request - permanent, not transient - was reported as retryable too, and only HTTP did so: every other wire
     * protocol classifies through {@code ErrorCategory}, which named neither. The reinstall now closes its handle for
     * reopen, and only that close is retryable, on every protocol; the permanent one is the 404 a client gets once the
     * name no longer resolves.
     */
    @Test
    void aDatabaseClosedForGoodIsNotReportedAsRetryable() {
      final HandledResponse response = handle(new DatabaseIsClosedException("mydb"));

      assertThat(response.statusCode).isEqualTo(404);
      final JSONObject json = new JSONObject(response.body);
      assertThat(json.getString("exception")).isEqualTo(DatabaseIsClosedException.class.getName());
    }

    /**
     * The concrete defect reported in #6778 (a #6770 follow-up): a database dropped permanently by a concurrent admin action
     * races an in-flight request the same way the transient resync above does, and {@code ArcadeDBServer.getDatabase(...,
     * allowLoad=false)} - what the client's automatic 503 retry re-resolves through once it re-hits the database - finds no
     * database under the name. Before #6778 that fell through to the generic 500 "Internal error"; it answers the 404 a client
     * expects for "the thing you asked for isn't there", raised since issue #10872 as {@link DatabaseNotFoundException}.
     */
    @Test
    void aDatabaseThatIsGoneIsReported404NotAGeneric500() {
      final HandledResponse response = handle(new DatabaseNotFoundException("Database 'mydb' does not exist"));

      assertThat(response.statusCode).isEqualTo(404);
      final JSONObject json = new JSONObject(response.body);
      assertThat(json.getString("error")).isEqualTo("Database not found");
      assertThat(json.getString("exception")).isEqualTo(DatabaseNotFoundException.class.getName());
    }

    /**
     * Issue #10872: a database that exists and cannot serve the request now is not "not found". It is answered 503 under a label
     * naming its state, the state is in {@code exceptionArgs}, and no state answers the 404 of a name that is no database.
     */
    @Test
    void anUnavailableDatabaseIsReported503UnderItsState() {
      for (final DatabaseNotAvailableException.Reason reason : DatabaseNotAvailableException.Reason.values()) {
        final HandledResponse response = handle(new DatabaseNotAvailableException("Database 'mydb' is not available", reason));

        assertThat(response.statusCode).as("%s", reason).isEqualTo(503);
        final JSONObject json = new JSONObject(response.body);
        assertThat(json.getString("error")).as("%s", reason).isEqualTo(reason.label()).isNotEqualTo("Database not found");
        assertThat(json.getString("exception")).isEqualTo(DatabaseNotAvailableException.class.getName());
        assertThat(json.getString("exceptionArgs")).isEqualTo(reason.name());
      }
    }

    /**
     * A leadership refusal that cannot name a leader is transient, not a client error. A follower forwards a
     * server command to the leader; when the request lands during an election {@code getLeaderAddress()} is still
     * null and the refusal names nobody. That answered 400, which tells every client, driver and load balancer
     * "your request was malformed, do not retry" about a condition that clears itself in milliseconds - and it is
     * the opposite of what a null address already means everywhere else this exception is read ("retry,
     * destination unknown": see {@code GrpcClientErrorMapper#leaderAddress}). It now answers the 503 its
     * {@code NeedRetryException} supertype always implied, so {@code RemoteHttpComponent}'s retry-on-503 loop
     * absorbs it.
     * <p>
     * The named case is unchanged and still 400 (pinned by the mapping table above): there the address is the
     * actionable half, and the forwarding peer rebuilds the typed exception from it (issue #6191).
     */
    @Test
    void aLeadershipRefusalThatNamesNoLeaderIsRetryableNotAClientError() {
      for (final String unnamed : new String[] { null, "", "   " }) {
        final HandledResponse response = handle(new ServerIsNotTheLeaderException("Leader address is unknown", unnamed));

        assertThat(response.statusCode)
            .as("a refusal issued mid-election (leader address %s) must be retryable, not a 400 (body=%s)",
                unnamed == null ? "null" : "'" + unnamed + "'", response.body)
            .isEqualTo(503);
        // The typed exception still survives on the wire: the remote driver and the HA leader-exception
        // reconstruction both rebuild the retryable type from this field.
        assertThat(new JSONObject(response.body).getString("exception"))
            .isEqualTo(ServerIsNotTheLeaderException.class.getName());
      }
    }

    /**
     * The last-resort walk: a security refusal buried under wrappers the classification does not recognise is still
     * a 403, and it must not matter which of the two unrelated security types it is. The walk used to test only
     * {@code SecurityException}, so the same refusal answered 403 one level up and a generic 500 two levels down.
     */
    @Test
    void aSecurityFailureBuriedUnderUnrecognisedWrappersIsStill403() {
      for (final RuntimeException buried : List.of(
          new IllegalStateException("outer", new RuntimeException("middle", new SecurityException("Not allowed"))),
          new IllegalStateException("outer", new RuntimeException("middle", new ServerSecurityException("Not allowed"))))) {
        final HandledResponse response = handle(buried);
        assertThat(response.statusCode)
            .as("a security refusal at depth 2 must still be 403 (body=%s)", response.body)
            .isEqualTo(403);
        assertThat(new JSONObject(response.body).getString("error")).isEqualTo("Security error");
      }
    }

    /**
     * Collapsing three orderings into one means the surviving order has to be the right one where they disagreed.
     * A statement whose text failed to parse is reported as the parsing failure it is, even when the parser's own
     * cause is a {@code JSONException} - which is what the {@code CommandExecutionException|CommandParsingException}
     * chain did, and which is the actionable half for a client: the query text is invalid, and how the parser
     * tripped over it is an implementation detail. Both answer 400, so this pins the message and the wire
     * contract's {@code exception} field rather than the status.
     */
    @Test
    void aParseFailureIsReportedAsOneEvenWhenItsCauseIsMalformedJson() {
      final HandledResponse response = handle(
          new CommandParsingException("Unknown variable 'x'", new JSONException("Missing property 'command'")));

      assertThat(response.statusCode).isEqualTo(400);
      final JSONObject json = new JSONObject(response.body);
      assertThat(json.getString("error")).isEqualTo("Cannot execute command");
      assertThat(json.getString("exception")).isEqualTo(CommandParsingException.class.getName());
    }

    /**
     * The other side of that order: a malformed payload that is NOT a parse failure still answers as one, so
     * moving the parsing arm ahead of the JSON arm did not swallow the #5935 mapping.
     */
    @Test
    void aMalformedPayloadIsStillReportedAsInvalidJson() {
      for (final RuntimeException malformed : List.of(
          new JSONException("Missing property 'command'"),
          new CommandExecutionException("Error on command execution", new JSONException("Missing property 'command'")),
          new TransactionException("Error on executing command", new JSONException("Missing property 'command'")))) {
        final HandledResponse response = handle(malformed);
        assertThat(response.statusCode).isEqualTo(400);
        assertThat(new JSONObject(response.body).getString("error"))
            .as("shape=%s", malformed.getClass().getSimpleName())
            .isEqualTo("Invalid JSON payload");
      }
    }

    /**
     * The un-wrapped fallbacks the classification still has to distinguish once nothing more specific matched, so
     * collapsing the three chains into one did not collapse the three generic 500s into one message.
     */
    @Test
    void theGenericWrappersKeepTheirOwnUnrecognisedFailureMessage() {
      assertThat(new JSONObject(handle(new TransactionException("Error on commit")).body).getString("error"))
          .isEqualTo("Error on transaction commit");
      assertThat(new JSONObject(handle(new CommandExecutionException("boom", new IllegalStateException("x"))).body)
          .getString("error")).isEqualTo("Cannot execute command");
      assertThat(new JSONObject(handle(new IllegalStateException("unexpected internal state")).body).getString("error"))
          .isEqualTo("Internal error");
    }

    /**
     * Issue #7396: the classification is readable on its own - {@code PostBatchHandler} puts its status in the
     * in-band error line of a streamed load that failed after its 200 was sent - so it must be exactly what the
     * sender answers with, for every mapped failure in every shape. A decision the sender made on its own, or one
     * the classifier reports differently from what goes on the wire, would be the second chain the split removed.
     */
    @TestFactory
    Stream<DynamicTest> theClassificationIsExactlyWhatIsSent() {
      return MAPPED_FAILURES.stream().flatMap(failure -> Stream.<Supplier<RuntimeException>>of(
              failure.factory(),
              () -> new TransactionException("Error on executing command", failure.factory().get()),
              () -> new CommandExecutionException("Error on command execution", failure.factory().get()))
          .map(shape -> DynamicTest.dynamicTest(failure.name() + " as " + shape.get().getClass().getSimpleName(), () -> {
            final AbstractServerHttpHandler.ErrorClassification classification = handler(shape.get())
                .classifyError(shape.get());
            final HandledResponse sent = handle(shape.get());
            final JSONObject body = new JSONObject(sent.body);

            assertThat(classification.status()).as("status (body=%s)", sent.body).isEqualTo(sent.statusCode)
                .isEqualTo(failure.expectedStatus());
            assertThat(classification.message()).as("label").isEqualTo(body.getString("error"));
            assertThat(classification.reported().getClass().getName()).as("exception")
                .isEqualTo(body.getString("exception"));
            assertThat(classification.exceptionArgs()).as("exceptionArgs")
                .isEqualTo(body.has("exceptionArgs") ? body.getString("exceptionArgs") : null);
          })));
    }

    /**
     * The arms the #6201 table above does not list, among them the one arm that reads server configuration - the
     * wire-body cap puts the configured limit in exceptionArgs, so the classifier cannot be a static function of
     * the exception alone, and a streamed batch load refused mid-upload for exceeding it is exactly the failure
     * {@code PostBatchHandler} now reports in band with this status.
     */
    @TestFactory
    Stream<DynamicTest> theClassificationOfTheRemainingArmsIsExactlyWhatIsSent() {
      return Stream.of(
          new MappedFailure("RequestTooBigException", 413, () -> new UncheckedIOException(new RequestTooBigException("too big"))),
          new MappedFailure("ResultSetTooLargeException", 413, () -> new ResultSetTooLargeException("too many rows", 10)),
          new MappedFailure("RequestBodyTooLargeException", 413, () -> new RequestBodyTooLargeException("too big decoded", 20)),
          new MappedFailure("UnsupportedContentEncodingException", 415,
              () -> new UnsupportedContentEncodingException("deflate", "gzip")),
          new MappedFailure("HttpSessionException", 404, () -> new HttpSessionException("session gone")),
          new MappedFailure("DatabaseOperationInProgressException", 409,
              () -> new DatabaseOperationInProgressException("backup running")),
          new MappedFailure("ArithmeticErrorException", 400, () -> new ArithmeticErrorException("/ by zero")),
          new MappedFailure("FullTextQueryParseException", 400,
              () -> new FullTextQueryParseException("bad query", new IllegalStateException("x"))),
          // exceptionArgs DERIVED from the exception (capability|peer,peer) rather than a literal: the arm most
          // likely to drift if the sender ever built it differently from the classifier (PR #8237 review).
          new MappedFailure("ClusterCapabilityNotReadyException", 409,
              () -> new ClusterCapabilityNotReadyException("peers have not proved they can decode it", "security-v2",
                  List.of("node-b:2424", "node-c:2424"))),
          // The leaderless refusal falls through the 400 arm to the NeedRetryException one: the two arms of one type.
          new MappedFailure("ServerIsNotTheLeaderException without a leader", 503,
              () -> new ServerIsNotTheLeaderException("Leader address is unknown", null))
      ).map(failure -> DynamicTest.dynamicTest(failure.name(), () -> {
        final AbstractServerHttpHandler.ErrorClassification classification = handler(failure.factory().get())
            .classifyError(failure.factory().get());
        final HandledResponse sent = handle(failure.factory().get());
        final JSONObject body = new JSONObject(sent.body);

        assertThat(classification.status()).as("status (body=%s)", sent.body).isEqualTo(sent.statusCode)
            .isEqualTo(failure.expectedStatus());
        assertThat(classification.message()).as("label").isEqualTo(body.getString("error"));
        assertThat(classification.reported().getClass().getName()).as("exception")
            .isEqualTo(body.getString("exception"));
        assertThat(classification.exceptionArgs()).as("exceptionArgs")
            .isEqualTo(body.has("exceptionArgs") ? body.getString("exceptionArgs") : null);
        if (failure.name().equals("ClusterCapabilityNotReadyException"))
          assertThat(classification.exceptionArgs()).isEqualTo("security-v2|node-b:2424,node-c:2424");
      }));
    }

    /** The unmapped fallbacks too: each generic 500 keeps its own label and reported throwable. */
    @Test
    void theClassificationOfAnUnrecognisedFailureIsTheGeneric500ItIsSentAs() {
      for (final RuntimeException unrecognised : List.of(new IllegalStateException("unexpected internal state"),
          new TransactionException("Error on commit"),
          new CommandExecutionException("boom", new IllegalStateException("x")))) {
        final AbstractServerHttpHandler.ErrorClassification classification = handler(unrecognised)
            .classifyError(unrecognised);
        final JSONObject body = new JSONObject(handle(unrecognised).body);
        assertThat(classification.status()).isEqualTo(500);
        assertThat(classification.message()).isEqualTo(body.getString("error"));
        assertThat(classification.reported().getClass().getName()).isEqualTo(body.getString("exception"));
      }
    }

    private record HandledResponse(int statusCode, String body, HeaderMap responseHeaders) {
    }

    /**
     * Issue #8343: the in-flight refusal is answered 409 with a {@code Retry-After}, and its body names the exception and
     * carries the back-off in {@code exceptionArgs} - what a follower that forwarded the request rebuilds it from. Raised
     * inside the auto-commit wrapper, as a follower's forward to the leader raises it, it used to be a 500 with neither.
     */
    @Test
    void aRequestStillInFlightIsAConflictWithARetryAfterWrappedOrNot() {
      for (final RuntimeException shape : List.<RuntimeException>of(
          new RequestStillInFlightException("Retry it later with the same X-Request-Id", 7),
          new TransactionException("Error on executing command",
              new RequestStillInFlightException("Retry it later with the same X-Request-Id", 7)))) {
        final HandledResponse response = handle(shape);

        assertThat(response.statusCode).as("body=%s", response.body).isEqualTo(409);
        assertThat(response.responseHeaders.getFirst("Retry-After")).isEqualTo("7");
        final JSONObject json = new JSONObject(response.body);
        assertThat(json.getString("error")).contains("still executing");
        assertThat(json.getString("exception")).isEqualTo(RequestStillInFlightException.class.getName());
        assertThat(json.getString("exceptionArgs")).isEqualTo("7");
      }
    }

    /**
     * Issue #8355: a refusal-before-execution with a back-off, rebuilt by a follower from the answer of the node it
     * forwarded a SQL write to, is answered 503 with that {@code Retry-After}, and its body names the exception and
     * carries the back-off in {@code exceptionArgs} so one more hop can rebuild it. Raised inside the auto-commit
     * wrapper, as the forward raises it, it used to be a 500 with neither.
     */
    @Test
    void aRetryLaterIsServiceUnavailableWithARetryAfterWrappedOrNot() {
      for (final RuntimeException shape : List.<RuntimeException>of(
          new RetryLaterException("Server is installing a snapshot, please retry", 8),
          new TransactionException("Error on executing command",
              new RetryLaterException("Server is installing a snapshot, please retry", 8)),
          new CommandExecutionException("Error on executing command",
              new RetryLaterException("Server is installing a snapshot, please retry", 8)))) {
        final HandledResponse response = handle(shape);

        assertThat(response.statusCode).as("body=%s", response.body).isEqualTo(503);
        assertThat(response.responseHeaders.getFirst("Retry-After")).isEqualTo("8");
        final JSONObject json = new JSONObject(response.body);
        assertThat(json.getString("exception")).isEqualTo(RetryLaterException.class.getName());
        assertThat(json.getString("exceptionArgs")).isEqualTo("8");
      }
    }

    /**
     * Issue #11907: the refusal of a second GraphBatch load is a conflict with work in progress, logged as a caller's error
     * (message only, below WARNING) and not as an internal one with a stack trace, and its label names the condition, which is
     * all production mode leaves of the answer. Bare, inside the auto-commit wrapper and inside a command planner alike.
     */
    @Test
    void aGraphBatchAlreadyInProgressIsAConflictLoggedAsTheCallersError() {
      for (final RuntimeException shape : List.<RuntimeException>of(
          new GraphBatchInProgressException("A GraphBatch is already in progress on this database"),
          new TransactionException("Error on executing command",
              new GraphBatchInProgressException("A GraphBatch is already in progress on this database")),
          new CommandExecutionException("Error on command execution",
              new GraphBatchInProgressException("A GraphBatch is already in progress on this database")))) {
        final AbstractServerHttpHandler.ErrorClassification classification = handler(shape).classifyError(shape);

        assertThat(classification.status()).isEqualTo(409);
        assertThat(classification.message()).isEqualTo("A GraphBatch load is already in progress on this database");
        assertThat(classification.reported()).isInstanceOf(GraphBatchInProgressException.class);
        assertThat(classification.logKind()).isEqualTo(AbstractServerHttpHandler.ErrorLogKind.USER);
        assertThat(classification.retryAfter()).isNull();
      }
    }

    /**
     * The Retry-After of every other failure. A retryable 503 states a back-off since issues #12440 and #12441: at once for a refusal
     * that clears by itself, one second for a server too busy to start the request. A database closed under the request states none,
     * since how long it stays closed is an operator's decision, and neither does any failure that is not retryable.
     */
    @Test
    void onlyARetryableRefusalIsSentWithARetryAfter() {
      final Map<String, String> retryAfter = Map.of(//
          "ConcurrentModificationException", "0",//
          "DatabaseIsReopeningException", "0",//
          "TimeSeriesWalkCoarsenedException", "0",//
          "QueryHeapBudgetExceededException", "1",//
          "VectorGraphBuildRefusedException", "1",//
          "LeaderNotAvailableException", "1",//
          "ReadConsistencyNotConfirmedException", "1",//
          "QueryAdmissionException", "1");
      for (final MappedFailure failure : MAPPED_FAILURES)
        if (!failure.name().equals("RequestStillInFlightException") && !failure.name().equals("RetryLaterException"))
          assertThat(handle(failure.factory().get()).responseHeaders.getFirst("Retry-After"))
              .as("the Retry-After of %s", failure.name())
              .isEqualTo(retryAfter.get(failure.name()));
    }

    /**
     * Issue #11887: an outcome-unknown write is reported as itself with a label that says the write may have been applied, not
     * as the transport failure under it, and without the Retry-After that would invite a blind retry.
     */
    @Test
    void anOutcomeUnknownIsAGatewayTimeoutThatSaysTheWriteMayHaveBeenApplied() {
      final HandledResponse sent = handle(new TransactionException("Error on executing command",
          new TransactionOutcomeUnknownException("The connection to the leader was lost before it answered",
              new EOFException("EOF reached while reading"))));
      final JSONObject body = new JSONObject(sent.body);

      assertThat(sent.statusCode).isEqualTo(504);
      assertThat(body.getString("error")).contains("outcome unknown").contains("may have been applied");
      assertThat(body.getString("exception")).isEqualTo(TransactionOutcomeUnknownException.class.getName());
      assertThat(sent.responseHeaders.getFirst("Retry-After")).isNull();
    }

    /**
     * Issue #8199: a database a server shutdown closed under an in-flight request keeps the 503 it always had, because for
     * the client it is transient - it retries on another node, or once this one is back - unlike a DROP or CLOSE DATABASE.
     */
    @Test
    void aDatabaseClosedByAShutdownIsStillReportedAsRetryable() throws Exception {
      final ArcadeDBServer server = TestServerHelper.unstartedServer("test", new ContextConfiguration());
      final Field status = ArcadeDBServer.class.getDeclaredField("status");
      status.setAccessible(true);
      status.set(server, ArcadeDBServer.STATUS.SHUTTING_DOWN);

      final HandledResponse response = handle(new ThrowingHandler(HTTP_SERVERS.of(server), new DatabaseIsClosedException("mydb")));

      assertThat(response.statusCode).isEqualTo(503);
      assertThat(new JSONObject(response.body).getString("exception")).isEqualTo(DatabaseIsClosedException.class.getName());
    }

    private ThrowingHandler handler(final RuntimeException toThrow) {
      final ArcadeDBServer server = TestServerHelper.unstartedServer("test", new ContextConfiguration());

      final HttpServer httpServer = HTTP_SERVERS.of(server);
      return new ThrowingHandler(httpServer, toThrow);
    }

    /**
     * Runs the real {@link AbstractServerHttpHandler#handleRequest} against a handler whose {@code execute()}
     * throws the given exception, and captures the status code and JSON body the classification produces.
     */
    private HandledResponse handle(final RuntimeException toThrow) {
      return handle(handler(toThrow));
    }

    private HandledResponse handle(final ThrowingHandler handler) {
      final Sender sender = mock(Sender.class);
      final HttpServerExchange exchange = mock(HttpServerExchange.class);
      final int[] statusCode = { 200 };
      when(exchange.setStatusCode(anyInt())).thenAnswer(invocation -> {
        statusCode[0] = invocation.getArgument(0);
        return exchange;
      });
      when(exchange.getStatusCode()).thenAnswer(invocation -> statusCode[0]);
      when(exchange.getRequestHeaders()).thenReturn(new HeaderMap());
      final HeaderMap responseHeaders = new HeaderMap();
      when(exchange.getResponseHeaders()).thenReturn(responseHeaders);
      when(exchange.getRequestMethod()).thenReturn(Methods.POST);
      when(exchange.getRelativePath()).thenReturn("/command/graph");
      when(exchange.getResponseSender()).thenReturn(sender);

      handler.handleRequest(exchange);

      // Whichever overload carried the body: the plain String send, or - for a body refused mid-stream, which is answered
      // with its length and a completion callback (issue #8081) - the ByteBuffer one
      String body = null;
      for (final Invocation invocation : mockingDetails(sender).getInvocations())
        if ("send".equals(invocation.getMethod().getName()) && invocation.getArguments().length > 0) {
          final Object sent = invocation.getArgument(0);
          if (sent instanceof String text)
            body = text;
          else if (sent instanceof ByteBuffer bytes)
            body = StandardCharsets.UTF_8.decode(bytes.duplicate()).toString();
        }
      assertThat(body).as("the response body must have been sent").isNotNull();
      return new HandledResponse(statusCode[0], body, responseHeaders);
    }

    /** Handler whose execute() throws, standing in for a command that fails while running. */
    private static final class ThrowingHandler extends AbstractServerHttpHandler {
      private final RuntimeException toThrow;

      private ThrowingHandler(final HttpServer httpServer, final RuntimeException toThrow) {
        super(httpServer);
        this.toThrow = toThrow;
      }

      @Override
      protected ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
          final JSONObject payload) {
        throw toThrow;
      }

      @Override
      public boolean isRequireAuthentication() {
        // Skip the Authorization machinery: this test targets the error classification only.
        return false;
      }
    }
  }

  // Regression: #5064 a transaction committed remotely is a 409 with do-not-retry, never a retryable 5xx
  /**
   * Regression test for the wire-facing half of issue #5064 (PR #5075): when a transaction is durably
   * committed cluster-wide but the LOCAL apply fails, {@link TransactionCommittedRemotelyException} must
   * surface over HTTP as 409 Conflict with an explicit do-not-retry detail - never as a retryable 5xx.
   * A 503 (or a load-balancer-retried 500) would invite the client to re-drive the write, inserting
   * duplicates of records the cluster already committed: the exact hazard the distinct exception type
   * exists to prevent. Same rationale as the DuplicatedKeyException 409 mapping from issue #4350.
   * <p>
   * The exception can only be produced by the Raft HA layer (ha-raft module), which the server module
   * cannot depend on, so this test drives the REAL {@code handleRequest} catch chain directly with a
   * handler whose {@code execute()} throws - the same seam the production exception propagates through
   * (it is thrown from {@code database.commit()} inside the handler's execute path). The full
   * cluster-side path, including this 409 over a real wire, is covered end-to-end by
   * {@code CommittedRemotelyContractIT} in the ha-raft module.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CommittedRemotely {
    @RegisterExtension
    static final UnstartedHttpServers HTTP_SERVERS = new UnstartedHttpServers();

    @Test
    void committedRemotelyMapsTo409WithDoNotRetryDetail() {
      final HandledResponse response = handle(new TransactionCommittedRemotelyException(
          "Transaction TX(1) is committed cluster-wide but the local apply failed"
              + " (local pages reconciled from the replicated payload). Do NOT retry: reload the records and continue",
          new IllegalStateException("simulated local apply failure")));

      assertThat(response.statusCode)
          .as("committed-remotely must map to 409 Conflict, not a retry-worthy 5xx (body=%s)", response.body)
          .isEqualTo(409);

      final JSONObject json = new JSONObject(response.body);
      assertThat(json.getString("error")).isEqualTo("Transaction committed cluster-wide but the local apply failed - do not retry");
      assertThat(json.getString("exception")).isEqualTo(TransactionCommittedRemotelyException.class.getName());
      assertThat(json.getString("detail")).contains("committed cluster-wide").contains("Do NOT retry");
    }

    @Test
    void committedRemotelyWrappedInCommandExecutionExceptionKeeps409() {
      // #5075 round 6 (defense in depth): script execution and command planners wrap exceptions in
      // CommandExecutionException. The do-not-retry 409 must survive the wrapping - falling through to the
      // generic 500 would re-invite the duplicate-insert retry the distinct type exists to prevent.
      final HandledResponse response = handle(new CommandExecutionException("Error on command execution",
          new TransactionCommittedRemotelyException("Transaction TX(1) is committed cluster-wide but the local apply failed."
              + " Do NOT retry: reload the records and continue", new IllegalStateException("simulated"))));

      assertThat(response.statusCode)
          .as("a WRAPPED committed-remotely outcome must keep the non-retryable 409 (body=%s)", response.body)
          .isEqualTo(409);
      assertThat(new JSONObject(response.body).getString("exception"))
          .isEqualTo(TransactionCommittedRemotelyException.class.getName());
    }

    @Test
    void committedRemotelyWrappedInTransactionExceptionKeeps409() {
      // Same guard for the auto-commit wrapper in DatabaseAbstractHandler, which wraps any Exception thrown
      // by execute() in a plain TransactionException.
      final HandledResponse response = handle(new TransactionException("Error on transaction commit",
          new TransactionCommittedRemotelyException("Transaction TX(1) is committed cluster-wide but the local apply failed."
              + " Do NOT retry: reload the records and continue", new IllegalStateException("simulated"))));

      assertThat(response.statusCode)
          .as("the auto-commit wrapper must not degrade the committed-remotely 409 (body=%s)", response.body)
          .isEqualTo(409);
      assertThat(new JSONObject(response.body).getString("exception"))
          .isEqualTo(TransactionCommittedRemotelyException.class.getName());
    }

    /**
     * Issue #8481: a committed outcome raised as a SUBTYPE - the HA leader's "ALL quorum missed after the MAJORITY
     * committed" - keeps the 409 and its own type on the wire, with a label that does not claim a local apply failure it
     * never had.
     */
    @Test
    void committedRemotelySubtypeMapsTo409WithoutClaimingALocalApplyFailure() {
      final class CommittedButNotConfirmedByEveryPeer extends TransactionCommittedRemotelyException {
        CommittedButNotConfirmedByEveryPeer(final String message) {
          super(message);
        }
      }
      final HandledResponse response = handle(new TransactionException("Error on transaction commit",
          new CommittedButNotConfirmedByEveryPeer("ALL quorum not reached after MAJORITY commit at logIndex=42")));

      assertThat(response.statusCode).as("body=%s", response.body).isEqualTo(409);
      final JSONObject json = new JSONObject(response.body);
      assertThat(json.getString("error")).isEqualTo("Transaction committed cluster-wide - do not retry");
      assertThat(json.getString("exception")).isEqualTo(CommittedButNotConfirmedByEveryPeer.class.getName());
    }

    @Test
    void plainTransactionExceptionStillMapsTo500() {
      // Guards the catch ORDER: the committed-remotely arm precedes the generic TransactionException arm.
      // If a refactor reordered them, the specific type would fall into this generic 500 mapping instead.
      final HandledResponse response = handle(new TransactionException("Error on commit"));

      assertThat(response.statusCode).isEqualTo(500);
      assertThat(new JSONObject(response.body).getString("error")).isEqualTo("Error on transaction commit");
    }

    @Test
    void needRetryExceptionStillMapsTo503() {
      // The retryable/non-retryable split: a NeedRetryException subtype keeps the retry-worthy 503,
      // while TransactionCommittedRemotelyException (deliberately NOT a NeedRetryException) gets 409.
      final HandledResponse response = handle(new ConcurrentModificationException("Record modified by another transaction"));

      assertThat(response.statusCode).isEqualTo(503);
      assertThat(new JSONObject(response.body).getString("error")).isEqualTo("Cannot execute command");
    }

    private record HandledResponse(int statusCode, String body) {
    }

    /**
     * Runs the real {@link AbstractServerHttpHandler#handleRequest} against a handler whose
     * {@code execute()} throws the given exception, and captures the status code and JSON body the
     * catch chain produces.
     */
    private HandledResponse handle(final RuntimeException toThrow) {
      final ArcadeDBServer server = TestServerHelper.unstartedServer("test", new ContextConfiguration());

      final HttpServer httpServer = HTTP_SERVERS.of(server);

      final Sender sender = mock(Sender.class);
      final HttpServerExchange exchange = mock(HttpServerExchange.class);
      final int[] statusCode = { 200 };
      when(exchange.setStatusCode(anyInt())).thenAnswer(invocation -> {
        statusCode[0] = invocation.getArgument(0);
        return exchange;
      });
      when(exchange.getStatusCode()).thenAnswer(invocation -> statusCode[0]);
      when(exchange.getRequestHeaders()).thenReturn(new HeaderMap());
      when(exchange.getResponseHeaders()).thenReturn(new HeaderMap());
      when(exchange.getRequestMethod()).thenReturn(Methods.POST);
      when(exchange.getRelativePath()).thenReturn("/command/graph");
      when(exchange.getResponseSender()).thenReturn(sender);

      new ThrowingHandler(httpServer, toThrow).handleRequest(exchange);

      final ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
      verify(sender).send(body.capture());
      return new HandledResponse(statusCode[0], body.getValue());
    }

    /** Handler whose execute() throws, standing in for a command execution that fails at commit time. */
    private static final class ThrowingHandler extends AbstractServerHttpHandler {
      private final RuntimeException toThrow;

      private ThrowingHandler(final HttpServer httpServer, final RuntimeException toThrow) {
        super(httpServer);
        this.toThrow = toThrow;
      }

      @Override
      protected ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
          final JSONObject payload) {
        throw toThrow;
      }

      @Override
      public boolean isRequireAuthentication() {
        // Skip the Authorization machinery: this test targets the error-mapping catch chain only.
        return false;
      }
    }
  }

  // Regression: #5935 a malformed JSON payload is a 400, not a 500
  /**
   * Regression test for the wire-facing half of issue #5935. A handler reads its request payload through the
   * {@link JSONObject} getters, and those now report a missing property, an explicit JSON null and a type mismatch with
   * {@link JSONException} instead of leaking GSON's own exception types. All three describe a malformed request, so the
   * catch chain must answer HTTP 400: without a dedicated arm they fell through to the generic {@code catch (Throwable)}
   * and became a 500, telling the client the server was at fault for the client's own payload.
   * <p>
   * Drives the REAL {@code handleRequest} catch chain with a handler whose {@code execute()} throws, the same seam the
   * production exception propagates through, mirroring {@code HttpErrorStatusMappingTest.CommittedRemotely}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class InvalidJsonPayload {
    @RegisterExtension
    static final UnstartedHttpServers HTTP_SERVERS = new UnstartedHttpServers();

    @Test
    void missingPropertyMapsTo400() {
      final HandledResponse response = handle(new JSONException("JSONObject[database] not found"));

      assertThat(response.statusCode)
          .as("a payload missing a required property is a client error (body=%s)", response.body)
          .isEqualTo(400);

      final JSONObject json = new JSONObject(response.body);
      assertThat(json.getString("error")).isEqualTo("Invalid JSON payload");
      assertThat(json.getString("exception")).isEqualTo(JSONException.class.getName());
      assertThat(json.getString("detail")).contains("database");
    }

    @Test
    void explicitNullMapsTo400() {
      final HandledResponse response = handle(new JSONException("JSONObject[database] is null"));

      assertThat(response.statusCode).isEqualTo(400);
      assertThat(new JSONObject(response.body).getString("detail")).contains("is null");
    }

    @Test
    void typeMismatchMapsTo400() {
      final HandledResponse response = handle(new JSONException("JSONObject[overwrite] is not a boolean (\"yes\")"));

      assertThat(response.statusCode)
          .as("a loosely-typed value used to answer a silent default or a 500 (body=%s)", response.body)
          .isEqualTo(400);
      assertThat(new JSONObject(response.body).getString("detail")).contains("overwrite");
    }

    @Test
    void wrappedInCommandExecutionExceptionKeeps400() {
      // Command planners wrap exceptions in CommandExecutionException: the client-error status must survive it.
      final HandledResponse response = handle(new CommandExecutionException("Error on command execution",
          new JSONException("JSONObject[params] is not a JSON object (JSON array)")));

      assertThat(response.statusCode).isEqualTo(400);
      assertThat(new JSONObject(response.body).getString("exception")).isEqualTo(JSONException.class.getName());
    }

    @Test
    void wrappedInTransactionExceptionKeeps400() {
      // The auto-commit wrapper in DatabaseAbstractHandler wraps any Exception thrown by execute() in a plain
      // TransactionException; without the symmetric arm the 400 degraded back to "Error on transaction commit" 500.
      final HandledResponse response = handle(new TransactionException("Error on transaction commit",
          new JSONException("JSONObject[value] is null")));

      assertThat(response.statusCode).isEqualTo(400);
      assertThat(new JSONObject(response.body).getString("exception")).isEqualTo(JSONException.class.getName());
    }

    @Test
    void unrelatedFailureStillMapsTo500() {
      // Guards the catch ORDER and scope: only JSONException moved, a genuine server fault keeps its 500.
      final HandledResponse response = handle(new IllegalStateException("simulated internal failure"));

      assertThat(response.statusCode).isEqualTo(500);
    }

    private record HandledResponse(int statusCode, String body) {
    }

    /**
     * Runs the real {@link AbstractServerHttpHandler#handleRequest} against a handler whose {@code execute()} throws the
     * given exception, and captures the status code and JSON body the catch chain produces.
     */
    private HandledResponse handle(final RuntimeException toThrow) {
      final ArcadeDBServer server = TestServerHelper.unstartedServer("test", new ContextConfiguration());

      final HttpServer httpServer = HTTP_SERVERS.of(server);

      final Sender sender = mock(Sender.class);
      final HttpServerExchange exchange = mock(HttpServerExchange.class);
      final int[] statusCode = { 200 };
      when(exchange.setStatusCode(anyInt())).thenAnswer(invocation -> {
        statusCode[0] = invocation.getArgument(0);
        return exchange;
      });
      when(exchange.getStatusCode()).thenAnswer(invocation -> statusCode[0]);
      when(exchange.getRequestHeaders()).thenReturn(new HeaderMap());
      when(exchange.getResponseHeaders()).thenReturn(new HeaderMap());
      when(exchange.getRequestMethod()).thenReturn(Methods.POST);
      when(exchange.getRelativePath()).thenReturn("/command/graph");
      when(exchange.getResponseSender()).thenReturn(sender);

      new ThrowingHandler(httpServer, toThrow).handleRequest(exchange);

      final ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
      verify(sender).send(body.capture());
      return new HandledResponse(statusCode[0], body.getValue());
    }

    /** Handler whose execute() throws, standing in for a payload read that rejects the client's JSON. */
    private static final class ThrowingHandler extends AbstractServerHttpHandler {
      private final RuntimeException toThrow;

      private ThrowingHandler(final HttpServer httpServer, final RuntimeException toThrow) {
        super(httpServer);
        this.toThrow = toThrow;
      }

      @Override
      protected ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
          final JSONObject payload) {
        throw toThrow;
      }

      @Override
      public boolean isRequireAuthentication() {
        // Skip the Authorization machinery: this test targets the error-mapping catch chain only.
        return false;
      }
    }
  }

  // Regression: #7760 production mode conceals the duplicated-key values but keeps the typed shape
  /**
   * Issue #7760 on the HTTP transport: production mode conceals the duplicated-key VALUES in {@code exceptionArgs}
   * (stored data), while the class, the index name and the RID stay so the remote driver can still rebuild a typed
   * {@code DuplicatedKeyException}. The gRPC twin is {@code GrpcErrorMapperTest}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DuplicatedKeyConcealment {
    @RegisterExtension
    static final UnstartedHttpServers HTTP_SERVERS = new UnstartedHttpServers();

    private static final String SECRET = "alice@example.com";

    private static DuplicatedKeyException duplicate() {
      return new DuplicatedKeyException("User[email]", "[" + SECRET + "]", new RID(3, 7));
    }

    @Test
    void productionModeConcealsTheKeyValuesButKeepsTheTypedShape() {
      final HandledResponse response = handle(duplicate(), "production");

      assertThat(response.statusCode).isEqualTo(409);
      assertThat(response.body).doesNotContain(SECRET);

      final JSONObject json = new JSONObject(response.body);
      assertThat(json.getString("exception")).isEqualTo(DuplicatedKeyException.class.getName());
      final String[] parts = json.getString("exceptionArgs").split("\\|");
      assertThat(parts).containsExactly("User[email]", ArcadeDBServer.CONCEALED_DUPLICATED_KEYS, "#3:7");
    }

    @Test
    void developmentModeKeepsTheKeyValues() {
      final HandledResponse response = handle(duplicate(), "development");

      assertThat(new JSONObject(response.body).getString("exceptionArgs")).isEqualTo("User[email]|[" + SECRET + "]|#3:7");
    }

    private record HandledResponse(int statusCode, String body) {
    }

    private HandledResponse handle(final RuntimeException toThrow, final String serverMode) {
      final ContextConfiguration configuration = new ContextConfiguration();
      configuration.setValue(GlobalConfiguration.SERVER_MODE, serverMode);

      final ArcadeDBServer server = TestServerHelper.unstartedServer("test", configuration);

      final HttpServer httpServer = HTTP_SERVERS.of(server);

      final Sender sender = mock(Sender.class);
      final HttpServerExchange exchange = mock(HttpServerExchange.class);
      final int[] statusCode = { 200 };
      when(exchange.setStatusCode(anyInt())).thenAnswer(invocation -> {
        statusCode[0] = invocation.getArgument(0);
        return exchange;
      });
      when(exchange.getStatusCode()).thenAnswer(invocation -> statusCode[0]);
      when(exchange.getRequestHeaders()).thenReturn(new HeaderMap());
      when(exchange.getResponseHeaders()).thenReturn(new HeaderMap());
      when(exchange.getRequestMethod()).thenReturn(Methods.POST);
      when(exchange.getRelativePath()).thenReturn("/command/db");
      when(exchange.getResponseSender()).thenReturn(sender);

      new ThrowingHandler(httpServer, toThrow).handleRequest(exchange);

      final ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
      verify(sender).send(body.capture());
      return new HandledResponse(statusCode[0], body.getValue());
    }

    /** Handler whose execute() throws, standing in for a write refused with a duplicated key. */
    private static final class ThrowingHandler extends AbstractServerHttpHandler {
      private final RuntimeException toThrow;

      private ThrowingHandler(final HttpServer httpServer, final RuntimeException toThrow) {
        super(httpServer);
        this.toThrow = toThrow;
      }

      @Override
      protected ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
          final JSONObject payload) {
        throw toThrow;
      }

      @Override
      public boolean isRequireAuthentication() {
        // Skip the Authorization machinery: this test targets the error-mapping catch chain only.
        return false;
      }
    }
  }
}
