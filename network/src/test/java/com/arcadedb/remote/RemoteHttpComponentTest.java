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
package com.arcadedb.remote;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TransactionCommittedRemotelyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.network.binary.QuorumNotReachedException;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.ConnectException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RemoteHttpComponentTest {

  private TestableRemoteHttpComponent component;

  /**
   * Testable subclass that overrides requestClusterConfiguration() to avoid HTTP calls.
   */
  static class TestableRemoteHttpComponent extends RemoteHttpComponent {
    TestableRemoteHttpComponent(final String server, final int port, final String userName, final String userPassword) {
      this(server, port, userName, userPassword, new ContextConfiguration());
    }

    TestableRemoteHttpComponent(final String server, final int port, final String userName, final String userPassword,
        final ContextConfiguration configuration) {
      super(server, port, userName, userPassword, configuration);
    }

    @Override
    void requestClusterConfiguration() {
      // No-op to avoid HTTP calls during tests
    }
  }

  @BeforeEach
  void setUp() {
    component = new TestableRemoteHttpComponent("localhost", 2480, "root", "test");
  }

  @AfterEach
  void tearDown() {
    component.close();
  }

  @Test
  void getTimeout() {
    assertThat(component.getTimeout()).isGreaterThan(0);
  }

  @Test
  void setTimeout() {
    component.setTimeout(5000);
    assertThat(component.getTimeout()).isEqualTo(5000);
  }

  @Test
  void getUserName() {
    assertThat(component.getUserName()).isEqualTo("root");
  }

  @Test
  void getUserPassword() {
    assertThat(component.getUserPassword()).isEqualTo("test");
  }

  @Test
  void getConnectionStrategy() {
    assertThat(component.getConnectionStrategy()).isEqualTo(RemoteHttpComponent.CONNECTION_STRATEGY.ROUND_ROBIN);
  }

  @Test
  void setConnectionStrategy() {
    component.setConnectionStrategy(RemoteHttpComponent.CONNECTION_STRATEGY.STICKY);
    assertThat(component.getConnectionStrategy()).isEqualTo(RemoteHttpComponent.CONNECTION_STRATEGY.STICKY);
  }

  @Test
  void getApiVersion() {
    assertThat(component.getApiVersion()).isEqualTo(1);
  }

  @Test
  void setApiVersion() {
    component.setApiVersion(2);
    assertThat(component.getApiVersion()).isEqualTo(2);
  }

  @Test
  void getStats() {
    assertThat(component.getStats()).isNotNull();
  }

  @Test
  void getUrl() {
    final String url = component.getUrl("command");
    assertThat(url).isEqualTo("http://localhost:2480/api/v1/command");
  }

  @Test
  void getRequestPayload() {
    final JSONObject json = new JSONObject().put("key", "value");
    final String payload = component.getRequestPayload(json);
    assertThat(payload).contains("key");
    assertThat(payload).contains("value");
  }

  @Test
  void constructorWithHttpsPrefix() {
    final TestableRemoteHttpComponent https = new TestableRemoteHttpComponent("https://myserver", 2480, "root", "test");
    try {
      assertThat(https.getUrl("command")).startsWith("https://myserver:2480");
    } finally {
      https.close();
    }
  }

  @Test
  void constructorWithHttpPrefix() {
    final TestableRemoteHttpComponent http = new TestableRemoteHttpComponent("http://myserver", 2480, "root", "test");
    try {
      assertThat(http.getUrl("command")).startsWith("http://myserver:2480");
    } finally {
      http.close();
    }
  }

  @Test
  void constructorWithNoPrefix() {
    assertThat(component.getUrl("command")).startsWith("http://localhost:2480");
  }

  @Test
  void setSameServerErrorRetriesWithNull() {
    component.setSameServerErrorRetries(null);
    // Should not throw, sets to 0
  }

  @Test
  void setSameServerErrorRetriesWithNegative() {
    component.setSameServerErrorRetries(-5);
    // Should not throw, sets to 0
  }

  @Test
  void createRequestBuilder() {
    final var builder = component.createRequestBuilder("GET", "http://localhost:2480/api/v1/server");
    assertThat(builder).isNotNull();
  }

  @Test
  void getReplicaServerList() {
    assertThat(component.getReplicaServerList()).isNotNull();
  }

  // manageException tests

  @SuppressWarnings("unchecked")
  private HttpResponse<String> createMockResponse(final int statusCode, final String body) {
    final HttpResponse<String> response = mock(HttpResponse.class);
    when(response.statusCode()).thenReturn(statusCode);
    when(response.body()).thenReturn(body);
    return response;
  }

  @Test
  void manageExceptionServerIsNotTheLeader() {
    final JSONObject json = new JSONObject();
    json.put("exception", ServerIsNotTheLeaderException.class.getName());
    json.put("detail", "Changes to the schema must be executed on the leader server");
    json.put("exceptionArgs", "leader.address.com:2480");

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(ServerIsNotTheLeaderException.class);
    // The human-readable message must reach the client untouched.
    assertThat(result.getMessage()).isEqualTo("Changes to the schema must be executed on the leader server");
    // The leader-address hint (exceptionArgs) must be preserved so the client can fast-path to the leader.
    assertThat(((ServerIsNotTheLeaderException) result).getLeaderAddress()).isEqualTo("leader.address.com:2480");
  }

  @Test
  void manageExceptionRecordNotFound() {
    final JSONObject json = new JSONObject();
    json.put("exception", RecordNotFoundException.class.getName());
    json.put("detail", "Record #1:0 not found");

    final HttpResponse<String> response = createMockResponse(404, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RecordNotFoundException.class);
  }

  /**
   * Issue #10872: a database that is there and held (503) and a name that is no database (404) come back as their own types,
   * with the state of the first, rather than as the NeedRetryException an untyped 503 becomes and a generic RemoteException.
   */
  @Test
  void manageExceptionTellsAnUnavailableDatabaseFromAMissingOne() {
    final Exception unavailable = component.manageException(503, new JSONObject().put("error", "Database is closed")
        .put("exception", DatabaseNotAvailableException.class.getName()).put("exceptionArgs", "CLOSED").toString(), "test");
    assertThat(unavailable).isExactlyInstanceOf(DatabaseNotAvailableException.class);
    assertThat(((DatabaseNotAvailableException) unavailable).getReason()).isEqualTo(DatabaseNotAvailableException.Reason.CLOSED);

    // a reason this client does not know yet, from a newer server: still the type, with the generic state
    final Exception newer = component.manageException(503, new JSONObject().put("exception",
        DatabaseNotAvailableException.class.getName()).put("exceptionArgs", "SOMETHING_NEW").toString(), "test");
    assertThat(((DatabaseNotAvailableException) newer).getReason()).isEqualTo(DatabaseNotAvailableException.Reason.UNAVAILABLE);

    // an older server sends no reason at all, or an empty one
    for (final String args : new String[] { null, "" }) {
      final JSONObject body = new JSONObject().put("exception", DatabaseNotAvailableException.class.getName());
      if (args != null)
        body.put("exceptionArgs", args);
      final Exception older = component.manageException(503, body.toString(), "test");
      assertThat(((DatabaseNotAvailableException) older).getReason()).isEqualTo(DatabaseNotAvailableException.Reason.UNAVAILABLE);
    }

    final Exception missing = component.manageException(404, new JSONObject().put("error", "Database not found")
        .put("exception", DatabaseNotFoundException.class.getName()).toString(), "test");
    assertThat(missing).isExactlyInstanceOf(DatabaseNotFoundException.class);
  }

  // Issue #7716: the untyped-fallback envelope. The TimeSeries endpoints answer a refusal as {"error": "..."}
  // with no 'exception' member, so this arm is the one a caller actually meets - and what it puts FIRST is
  // what an application logging getMessage() logs. Tested directly rather than only through the ITs'
  // hasMessageContaining assertions, because the dedup below is dense enough that a future edit wants a unit
  // test to break rather than an integration one.

  @Test
  void anUntypedRefusalLeadsWithTheServersOwnSentence() {
    final HttpResponse<String> response = createMockResponse(400,
        new JSONObject().put("error", "Field 'nosuchtag' is not a TAG column").toString());

    final Exception result = component.manageException(response, "ts query");

    assertThat(result).isInstanceOf(RemoteException.class);
    assertThat(result.getMessage())
        .as("the reason has to come before the envelope, or a truncated log line never reaches it")
        .startsWith("Error on executing remote command 'ts query': Field 'nosuchtag' is not a TAG column");
    assertThat(result.getMessage()).contains("httpErrorCode=400");
  }

  @Test
  void thePromotedSentenceIsNotThenRepeatedInTheEnvelope() {
    final HttpResponse<String> response = createMockResponse(400,
        new JSONObject().put("error", "Aggregation SUM cannot be applied to column 'host'").toString());

    final String message = component.manageException(response, "ts query").getMessage();

    assertThat(message.split("Aggregation SUM cannot be applied", -1))
        .as("stating the same diagnosis twice in one message is what the promotion was meant to stop")
        .hasSize(2);
    assertThat(message).doesNotContain("reason=Aggregation");
  }

  /**
   * A detail that differs from the promoted reason by so much as a character is still printed: the envelope
   * drops a field only when it ADDS nothing.
   */
  @Test
  void aDetailThatDiffersFromTheReasonSurvivesTheEnvelope() {
    final JSONObject json = new JSONObject();
    json.put("error", "Bad request");
    json.put("detail", "Bad request, actually");

    final String message = component.manageException(createMockResponse(400, json.toString()), "ts query")
        .getMessage();

    assertThat(message).startsWith("Error on executing remote command 'ts query': Bad request (");
    assertThat(message).contains("detail=Bad request, actually");
    assertThat(message).doesNotContain("reason=Bad request ");
  }

  /** A field the server left out, or left empty, says nothing and is omitted rather than printed as null. */
  @Test
  void anAbsentOrEmptyEnvelopeFieldIsNotPrinted() {
    final String noReason = component.manageException(
        createMockResponse(500, new JSONObject().put("detail", "boom").toString()), "ts query").getMessage();
    assertThat(noReason).startsWith("Error on executing remote command 'ts query': boom (");
    assertThat(noReason).doesNotContain("reason=");

    final JSONObject empty = new JSONObject();
    empty.put("error", "");
    empty.put("detail", "boom");
    final String emptyReason = component.manageException(createMockResponse(500, empty.toString()), "ts query")
        .getMessage();
    assertThat(emptyReason).as("an empty value is no more informative than a missing one")
        .doesNotContain("reason=");

    final String neither = component.manageException(createMockResponse(500, "{}"), "ts query").getMessage();
    assertThat(neither).as("nothing to promote: the sentence is the operation alone")
        .startsWith("Error on executing remote command 'ts query' (");
  }

  // Regression tests for issue #4551: manageException must not throw StringIndexOutOfBoundsException
  // while parsing the RID out of a RecordNotFoundException detail message.

  @Test
  void manageExceptionRecordNotFoundNoHash() {
    // detail without '#': begin == -1, the old code did substring(-1, end) -> StringIndexOutOfBoundsException
    final JSONObject json = new JSONObject();
    json.put("exception", RecordNotFoundException.class.getName());
    json.put("detail", "Record not found");

    final HttpResponse<String> response = createMockResponse(404, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RecordNotFoundException.class);
    assertThat(((RecordNotFoundException) result).getRID()).isNull();
    assertThat(result.getMessage()).isEqualTo("Record not found");
  }

  @Test
  void manageExceptionRecordNotFoundNoTrailingSpace() {
    // detail with '#' but no trailing space after the RID: end == -1, the old code did substring(begin, -1) -> throws
    final JSONObject json = new JSONObject();
    json.put("exception", RecordNotFoundException.class.getName());
    json.put("detail", "Cannot find record #12:7");

    final HttpResponse<String> response = createMockResponse(404, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RecordNotFoundException.class);
    assertThat(((RecordNotFoundException) result).getRID()).isNotNull();
    assertThat(((RecordNotFoundException) result).getRID().toString()).isEqualTo("#12:7");
  }

  @Test
  void manageExceptionRecordNotFoundNullDetail() {
    // No detail field: detail defaults to "Unknown" (no '#') -> must not throw, RID null
    final JSONObject json = new JSONObject();
    json.put("exception", RecordNotFoundException.class.getName());

    final HttpResponse<String> response = createMockResponse(404, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RecordNotFoundException.class);
    assertThat(((RecordNotFoundException) result).getRID()).isNull();
  }

  @Test
  void manageExceptionRecordNotFoundMalformedRid() {
    // detail with a '#' but a malformed RID token: RID parsing fails -> fall back to null RID, still typed exception
    final JSONObject json = new JSONObject();
    json.put("exception", RecordNotFoundException.class.getName());
    json.put("detail", "Record #notARid not found");

    final HttpResponse<String> response = createMockResponse(404, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RecordNotFoundException.class);
    assertThat(((RecordNotFoundException) result).getRID()).isNull();
  }

  @Test
  void manageExceptionQuorumNotReached() {
    final JSONObject json = new JSONObject();
    json.put("exception", QuorumNotReachedException.class.getName());
    json.put("detail", "Quorum not reached");

    final HttpResponse<String> response = createMockResponse(500, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(QuorumNotReachedException.class);
  }

  @Test
  void manageExceptionDuplicatedKey() {
    final JSONObject json = new JSONObject();
    json.put("exception", DuplicatedKeyException.class.getName());
    json.put("detail", "Duplicated key");
    json.put("exceptionArgs", "indexName|keyValue|#1:0");

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(DuplicatedKeyException.class);
  }

  // Issue #9473: the buffered path (httpCommand and every other manageException caller) read parts [0], [1] and [2] of
  // the DuplicatedKeyException exceptionArgs without checking them, so a malformed value escaped as an
  // ArrayIndexOutOfBoundsException / IllegalArgumentException and the caller never saw the server's failure

  private static String duplicatedKeyBody(final String exceptionArgs) {
    return new JSONObject().put("exception", DuplicatedKeyException.class.getName())
        .put("detail", "Found duplicate key in index").put("exceptionArgs", exceptionArgs).toString();
  }

  @Test
  void manageExceptionDuplicatedKeyWithTooFewArgsFallsBackToTheGenericMapping() {
    final Exception result = component.manageException(409, duplicatedKeyBody("only-one-part"), "command");

    assertThat(result).isExactlyInstanceOf(RemoteException.class);
    assertThat(result.getMessage()).contains(DuplicatedKeyException.class.getName()).contains("Found duplicate key in index");
  }

  @Test
  void manageExceptionDuplicatedKeyWithTwoArgsFallsBackToTheGenericMapping() {
    final Exception result = component.manageException(409, duplicatedKeyBody("Account[id]|[42]"), "command");

    assertThat(result).isExactlyInstanceOf(RemoteException.class);
  }

  @Test
  void manageExceptionDuplicatedKeyWithANonRidLastArgFallsBackToTheGenericMapping() {
    final Exception result = component.manageException(409, duplicatedKeyBody("Account[id]|[42]|not-a-rid"), "command");

    assertThat(result).isExactlyInstanceOf(RemoteException.class);
  }

  /** The generic mapping keeps its status-code contract: a malformed duplicate answered 503 is still retry-worthy. */
  @Test
  void manageExceptionDuplicatedKeyWithMalformedArgsOn503StaysRetryable() {
    final Exception result = component.manageException(503, duplicatedKeyBody("only-one-part"), "command");

    assertThat(result).isExactlyInstanceOf(NeedRetryException.class);
  }

  @Test
  void manageExceptionDuplicatedKeyWithoutArgsFallsBackToTheGenericMapping() {
    final String body = new JSONObject().put("exception", DuplicatedKeyException.class.getName())
        .put("detail", "Found duplicate key in index").toString();

    assertThat(component.manageException(409, body, "command")).isExactlyInstanceOf(RemoteException.class);
  }

  /** A key VALUE containing the '|' separator used to shift the RID out of parts[2]. */
  @Test
  void manageExceptionDuplicatedKeyWithAPipeInTheKeysKeepsItsType() {
    final Exception result = component.manageException(409, duplicatedKeyBody("Account[name]|[a|b]|#7:1"), "command");

    assertThat(result).isInstanceOf(DuplicatedKeyException.class);
    final DuplicatedKeyException dup = (DuplicatedKeyException) result;
    assertThat(dup.getIndexName()).isEqualTo("Account[name]");
    assertThat(dup.getKeys()).isEqualTo("[a|b]");
    assertThat(dup.getCurrentIndexedRID()).isEqualTo(new RID(7, 1L));
  }

  @Test
  void manageExceptionConcurrentModification() {
    final JSONObject json = new JSONObject();
    json.put("exception", ConcurrentModificationException.class.getName());
    json.put("detail", "Concurrent modification");

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(ConcurrentModificationException.class);
  }

  @Test
  void manageExceptionTransaction() {
    final JSONObject json = new JSONObject();
    json.put("exception", TransactionException.class.getName());
    json.put("detail", "Transaction error");

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(TransactionException.class);
  }

  /**
   * Issue #8481: a transaction committed cluster-wide is answered 409 and must not be retried. The client used to turn it
   * into an untyped RemoteException, so the caller could not tell a write that landed from one that failed.
   */
  @Test
  void manageExceptionTransactionCommittedRemotely() {
    final JSONObject json = new JSONObject();
    json.put("exception", TransactionCommittedRemotelyException.class.getName());
    json.put("detail", "Transaction committed cluster-wide but the local apply failed");

    final Exception result = component.manageException(createMockResponse(409, json.toString()), "test");

    assertThat(result).isInstanceOf(TransactionCommittedRemotelyException.class);
    assertThat(result).isNotInstanceOf(NeedRetryException.class);
    assertThat(result.getMessage()).isEqualTo("Transaction committed cluster-wide but the local apply failed");
  }

  /**
   * Issue #8481: the HA leader's "ALL quorum missed after the MAJORITY committed" is a committed-remotely outcome too. Its
   * class lives in a server module, so the client matches it by name and rebuilds the typed do-not-retry exception.
   */
  @Test
  void manageExceptionMajorityCommittedAllFailedIsCommittedRemotely() {
    final JSONObject json = new JSONObject();
    json.put("exception", "com.arcadedb.server.ha.raft.MajorityCommittedAllFailedException");
    json.put("detail", "ALL quorum not reached after MAJORITY commit at logIndex=42");

    final Exception result = component.manageException(createMockResponse(409, json.toString()), "test");

    assertThat(result).isInstanceOf(TransactionCommittedRemotelyException.class);
    assertThat(result).isNotInstanceOf(NeedRetryException.class);
  }

  @Test
  void manageExceptionTimeout() {
    final JSONObject json = new JSONObject();
    json.put("exception", TimeoutException.class.getName());
    json.put("detail", "Timeout");

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(TimeoutException.class);
  }

  @Test
  void manageExceptionSchema() {
    final JSONObject json = new JSONObject();
    json.put("exception", SchemaException.class.getName());
    json.put("detail", "Schema error");

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(SchemaException.class);
  }

  @Test
  void manageExceptionNoSuchElement() {
    final JSONObject json = new JSONObject();
    json.put("exception", NoSuchElementException.class.getName());
    json.put("detail", "No such element");

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(NoSuchElementException.class);
  }

  @Test
  void manageExceptionSecurity() {
    final JSONObject json = new JSONObject();
    json.put("exception", SecurityException.class.getName());
    json.put("detail", "Access denied");

    final HttpResponse<String> response = createMockResponse(403, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(SecurityException.class);
  }

  @Test
  void manageExceptionServerSecurity() {
    final JSONObject json = new JSONObject();
    json.put("exception", "com.arcadedb.server.security.ServerSecurityException");
    json.put("detail", "Server security error");

    final HttpResponse<String> response = createMockResponse(403, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(SecurityException.class);
  }

  // Issue #10075: a taken user, database or API token name arrives as a 409 naming a server-side class this client does
  // not depend on, so it is matched by name and rebuilt as ONE typed exception a caller can catch.

  @Test
  void manageExceptionTakenUserNameIsTypedAlreadyExists() {
    final Exception result = component.manageException(createMockResponse(409,
        alreadyExistsBody("com.arcadedb.server.security.UserAlreadyExistsException", "User 'bob' already exists")), "create user");

    assertThat(result).isInstanceOf(RemoteAlreadyExistsException.class)
        .isInstanceOf(RemoteException.class)
        .isNotInstanceOf(SecurityException.class)
        .isNotInstanceOf(DuplicatedKeyException.class);
    assertThat(result.getMessage()).isEqualTo("User 'bob' already exists");
  }

  @Test
  void manageExceptionTakenDatabaseNameIsTypedAlreadyExists() {
    final Exception result = component.manageException(createMockResponse(409,
        alreadyExistsBody("com.arcadedb.server.DatabaseAlreadyExistsException", "Database 'db' already exists")), "create database");

    assertThat(result).isInstanceOf(RemoteAlreadyExistsException.class);
    assertThat(result.getMessage()).isEqualTo("Database 'db' already exists");
  }

  @Test
  void manageExceptionTakenApiTokenNameIsTypedAlreadyExists() {
    final Exception result = component.manageException(createMockResponse(409,
        alreadyExistsBody("com.arcadedb.server.ServerControlPlane$AlreadyExistsException", "A token with name 'ci' already exists")),
        "create api token");

    assertThat(result).isInstanceOf(RemoteAlreadyExistsException.class);
    assertThat(result.getMessage()).isEqualTo("A token with name 'ci' already exists");
  }

  @Test
  void manageExceptionOtherConflictsAreNotAlreadyExists() {
    // 409 is also a lost update, a duplicate key and a running backup: the type comes from the exception name, never the status
    final Exception result = component.manageException(createMockResponse(409,
        alreadyExistsBody("com.arcadedb.server.SomeOtherConflictException", "Cannot execute command")), "test");

    assertThat(result).isInstanceOf(RemoteException.class).isNotInstanceOf(RemoteAlreadyExistsException.class);
  }

  private static String alreadyExistsBody(final String exception, final String detail) {
    return new JSONObject().put("error", "Already exists").put("detail", detail).put("exception", exception).toString();
  }

  @Test
  void manageExceptionConnectException() {
    final JSONObject json = new JSONObject();
    json.put("exception", ConnectException.class.getName());
    json.put("detail", "Connection refused");

    final HttpResponse<String> response = createMockResponse(500, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(NeedRetryException.class);
  }

  @Test
  void manageExceptionReplication() {
    final JSONObject json = new JSONObject();
    json.put("exception", "com.arcadedb.server.ha.ReplicationException");
    json.put("detail", "Replication error");

    final HttpResponse<String> response = createMockResponse(500, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(NeedRetryException.class);
  }

  @Test
  void manageExceptionGenericException() {
    final JSONObject json = new JSONObject();
    json.put("exception", "com.some.UnknownException");
    json.put("detail", "Something went wrong");

    final HttpResponse<String> response = createMockResponse(500, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RemoteException.class);
    assertThat(result.getMessage()).contains("UnknownException");
  }

  @Test
  void manageExceptionNullDetail() {
    final JSONObject json = new JSONObject();
    json.put("exception", TransactionException.class.getName());

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(TransactionException.class);
    assertThat(result.getMessage()).isEqualTo("Unknown");
  }

  @Test
  void manageExceptionEmptyPayload() {
    final HttpResponse<String> response = createMockResponse(500, "");
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RemoteException.class);
  }

  @Test
  void manageExceptionNullPayload() {
    final HttpResponse<String> response = createMockResponse(500, null);
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RemoteException.class);
  }

  @Test
  void manageExceptionInvalidJson() {
    final HttpResponse<String> response = createMockResponse(500, "not valid json {{{");
    final Exception result = component.manageException(response, "test");

    // A body that is not JSON is mapped on the status code, never returned as the parser's exception (issue #11387)
    assertThat(result).isExactlyInstanceOf(RemoteException.class);
    assertThat(result.getMessage()).contains("httpErrorCode=500").contains("not valid json {{{");
  }

  @Test
  void manageExceptionHttp400BadRequest() {
    final JSONObject json = new JSONObject();
    json.put("error", "Bad Request");
    // No exception field

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RemoteException.class);
    assertThat(result.getMessage()).contains("Bad Request");
  }

  @Test
  void manageExceptionHttp404NotFound() {
    final JSONObject json = new JSONObject();
    json.put("error", "Not Found");

    final HttpResponse<String> response = createMockResponse(404, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RemoteException.class);
    assertThat(result.getMessage()).contains("Not Found");
  }

  /**
   * The server deflects requests with 503 while it installs a snapshot. That response carries no typed
   * {@code exception} field, so it must be classified as retryable from the status code alone: the request
   * is refused before execution, nothing was committed, and the server asks the client to come back.
   */
  @Test
  void manageExceptionHttp503SnapshotInstallIsRetryable() {
    final JSONObject json = new JSONObject();
    json.put("error", "Server is installing a snapshot, please retry");
    json.put("detail", "");
    // No exception field: this is the raw deflection emitted before any handler runs.

    final HttpResponse<String> response = createMockResponse(503, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(NeedRetryException.class);
    assertThat(result.getMessage()).contains("Server is installing a snapshot");
  }

  /**
   * Issue #8355: the snapshot-install refusal now names its exception (a server-side type this client does not know)
   * and carries its back-off in exceptionArgs. It must stay retryable and keep its reason.
   */
  @Test
  void manageExceptionHttp503TypedSnapshotInstallIsRetryable() {
    final JSONObject json = new JSONObject();
    json.put("error", "Server is installing a snapshot, please retry");
    json.put("detail", "Server is installing a snapshot, please retry");
    json.put("exception", "com.arcadedb.server.http.RetryLaterException");
    json.put("exceptionArgs", "5");

    final Exception result = component.manageException(createMockResponse(503, json.toString()), "test");

    assertThat(result).isInstanceOf(NeedRetryException.class);
    assertThat(result.getMessage()).contains("Server is installing a snapshot");
  }

  /**
   * An untyped 503 is retry-worthy by the server contract: non-retryable conflicts deliberately use 409.
   */
  @Test
  void manageExceptionHttp503WithoutReasonIsRetryable() {
    final HttpResponse<String> response = createMockResponse(503, "{}");
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(NeedRetryException.class);
  }

  /**
   * The status-code fallback must not shadow the typed dispatch. QuorumNotReachedException extends
   * NeedRetryException, so the server's NeedRetryException catch sends it with status 503 AND the typed
   * field: the caller must still receive the specific type, not the generic supertype.
   */
  @Test
  void manageExceptionHttp503KeepsTypedQuorumNotReached() {
    final JSONObject json = new JSONObject();
    json.put("exception", QuorumNotReachedException.class.getName());
    json.put("detail", "Quorum not reached");

    final HttpResponse<String> response = createMockResponse(503, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(QuorumNotReachedException.class);
    assertThat(result.getMessage()).isEqualTo("Quorum not reached");
  }

  /**
   * An exception type this client does not know about, delivered with 503, still has to be retryable:
   * the status code carries the contract even when the type name does not.
   */
  @Test
  void manageExceptionHttp503UnknownTypeIsRetryable() {
    final JSONObject json = new JSONObject();
    json.put("exception", "com.arcadedb.server.SomeFutureServerException");
    json.put("detail", "not yet known to this client");

    final HttpResponse<String> response = createMockResponse(503, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(NeedRetryException.class);
  }

  @Test
  void manageExceptionHttp500InternalServerError() {
    final JSONObject json = new JSONObject();
    json.put("error", "Internal error");

    final HttpResponse<String> response = createMockResponse(500, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RemoteException.class);
    assertThat(result.getMessage()).contains("Internal Server Error");
  }

  @Test
  void manageExceptionEmptyPayloadRetry() {
    final JSONObject json = new JSONObject();
    json.put("error", "Command text is null");

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RemoteException.class);
    assertThat(result.getMessage()).isEqualTo("Empty payload received");
  }

  @Test
  void manageExceptionServerIsNotTheLeaderWithDot() {
    final JSONObject json = new JSONObject();
    json.put("exception", ServerIsNotTheLeaderException.class.getName());
    // A detail message containing periods must not be truncated at the last '.'.
    json.put("detail", "Server is busy. Retry on the leader.");
    json.put("exceptionArgs", "leader.address:2480");

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(ServerIsNotTheLeaderException.class);
    assertThat(result.getMessage()).isEqualTo("Server is busy. Retry on the leader.");
    assertThat(((ServerIsNotTheLeaderException) result).getLeaderAddress()).isEqualTo("leader.address:2480");
  }

  @Test
  void constructorWithFourArgs() {
    final TestableRemoteHttpComponent fourArg = new TestableRemoteHttpComponent("localhost", 2480, "user", "pass");
    try {
      assertThat(fourArg.getUserName()).isEqualTo("user");
      assertThat(fourArg.getUserPassword()).isEqualTo("pass");
    } finally {
      fourArg.close();
    }
  }

  @Test
  void manageExceptionDuplicatedKeyWithoutArgs() {
    final JSONObject json = new JSONObject();
    json.put("exception", DuplicatedKeyException.class.getName());
    json.put("detail", "Duplicated key");
    // No exceptionArgs

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    // Without exceptionArgs, it falls through to generic handler
    assertThat(result).isInstanceOf(RemoteException.class);
  }

  @Test
  void manageExceptionHttpOtherCode() {
    final JSONObject json = new JSONObject();
    json.put("error", "Unauthorized");

    final HttpResponse<String> response = createMockResponse(401, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(RemoteException.class);
    assertThat(result.getMessage()).contains("HTTP Error");
  }

  @Test
  void manageExceptionServerIsNotTheLeaderNoDot() {
    final JSONObject json = new JSONObject();
    json.put("exception", ServerIsNotTheLeaderException.class.getName());
    json.put("detail", "leaderaddress");
    json.put("exceptionArgs", "leader:2480");

    final HttpResponse<String> response = createMockResponse(400, json.toString());
    final Exception result = component.manageException(response, "test");

    assertThat(result).isInstanceOf(ServerIsNotTheLeaderException.class);
    assertThat(result.getMessage()).isEqualTo("leaderaddress");
    assertThat(((ServerIsNotTheLeaderException) result).getLeaderAddress()).isEqualTo("leader:2480");
  }

  // Regression test for issue #4372: leaderServer null-read in httpCommand retry path

  /**
   * When reloadClusterConfiguration() returns true but leaderServer is concurrently null
   * (topology change race), httpCommand must not set connectToServer = null and exit early.
   * Instead it falls through to getNextReplicaAddress() and retries with an available replica.
   */
  @Test
  @SuppressWarnings("unchecked")
  void httpCommandRetryWithReplicaWhenLeaderNulledConcurrently() throws Exception {
    // Primary server: closed port — triggers ConnectException (IOException) on iteration 0
    final int closedPort;
    try (final ServerSocket probe = new ServerSocket(0)) {
      closedPort = probe.getLocalPort();
    }

    // Replica server: accepts one connection and returns HTTP/1.1 200 OK with JSON body
    try (final ServerSocket replicaSocket = LoopbackStubListener.bind()) {
      final int replicaPort = replicaSocket.getLocalPort();

      final Thread serverThread = new Thread(() -> {
        try {
          final Socket client = replicaSocket.accept();
          final InputStream in = client.getInputStream();
          // Read until end of HTTP headers (avoid blocking the client's write)
          final byte[] buf = new byte[8192];
          int total = 0;
          while (total < buf.length) {
            final int n = in.read(buf, total, buf.length - total);
            if (n < 0)
              break;
            total += n;
            final String so_far = new String(buf, 0, total, StandardCharsets.ISO_8859_1);
            if (so_far.contains("\r\n\r\n"))
              break;
          }
          final byte[] resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
              .getBytes(StandardCharsets.UTF_8);
          client.getOutputStream().write(resp);
          client.getOutputStream().flush();
          client.close();
        } catch (final Exception ignored) {
          // best-effort cleanup
        }
      });
      serverThread.setDaemon(true);
      serverThread.start();

      // sameServerErrorRetries=2 so maxRetry=2 when leaderIsPreferable=true,
      // giving us one retry iteration after the initial ConnectException.
      final ContextConfiguration cfg = new ContextConfiguration();
      cfg.setValue(GlobalConfiguration.NETWORK_SAME_SERVER_ERROR_RETRIES, 2);

      final TestableRemoteHttpComponent racingComponent = new TestableRemoteHttpComponent(
          "127.0.0.1", closedPort, "root", "test", cfg) {
        @Override
        boolean reloadClusterConfiguration() {
          // Simulate the race: leaderServer is null (never set by the no-op
          // requestClusterConfiguration), but we add the replica so the fixed code
          // can fall through to getNextReplicaAddress() instead of using null.
          try {
            final Field f = RemoteHttpComponent.class.getDeclaredField("replicaServerList");
            f.setAccessible(true);
            ((List<Pair<String, Integer>>) f.get(this)).add(new Pair<>("127.0.0.1", replicaPort));
          } catch (final Exception e) {
            throw new RuntimeException(e);
          }
          return true;
        }
      };

      try {
        // With the fix: httpCommand snapshots leaderServer, detects null, falls through
        // to getNextReplicaAddress(), retries with the replica, receives HTTP 200.
        final Object result = racingComponent.httpCommand(
            "GET", null, "server", null, null, null, true, true, null);
        assertThat(result).isNull();
      } finally {
        racingComponent.close();
      }
    }
  }

  // STICKY strategy URL-routing tests — regression for issue #4273

  @Test
  void stickyStrategyUrlUsesPinnedServer() {
    component.setConnectionStrategy(RemoteHttpComponent.CONNECTION_STRATEGY.STICKY);
    component.setStickyTransactionServer(new Pair<>("leader-host", 2480));

    assertThat(component.getUrl("command")).isEqualTo("http://leader-host:2480/api/v1/command");
  }

  @Test
  void stickyStrategyUrlUsesCurrentServerWhenNotPinned() {
    component.setConnectionStrategy(RemoteHttpComponent.CONNECTION_STRATEGY.STICKY);
    // No stickyTransactionServer set — falls back to currentServer (LB hostname)

    assertThat(component.getUrl("command")).isEqualTo("http://localhost:2480/api/v1/command");
  }

  @Test
  void stickyStrategyUrlRevertsAfterClearingPin() {
    component.setConnectionStrategy(RemoteHttpComponent.CONNECTION_STRATEGY.STICKY);
    component.setStickyTransactionServer(new Pair<>("leader-host", 2480));
    assertThat(component.getUrl("command")).contains("leader-host");

    component.setStickyTransactionServer(null);
    assertThat(component.getUrl("command")).isEqualTo("http://localhost:2480/api/v1/command");
  }

  // Regression for issue #13330: the node that holds a remote transaction is the route of every request of it, whatever the strategy

  @Test
  void roundRobinStrategyUrlUsesTheTransactionServer() {
    component.setConnectionStrategy(RemoteHttpComponent.CONNECTION_STRATEGY.ROUND_ROBIN);
    component.setStickyTransactionServer(new Pair<>("leader-host", 2480));

    assertThat(component.getUrl("command")).isEqualTo("http://leader-host:2480/api/v1/command");
    assertThat(component.getRoutedServer()).isEqualTo(new Pair<>("leader-host", 2480));
    assertThat(component.getWebSocketUrl()).isEqualTo("ws://leader-host:2480/ws");
  }

  @Test
  void roundRobinStrategyUrlUsesCurrentServerOutsideATransaction() {
    component.setConnectionStrategy(RemoteHttpComponent.CONNECTION_STRATEGY.ROUND_ROBIN);

    assertThat(component.getUrl("command")).isEqualTo("http://localhost:2480/api/v1/command");
    assertThat(component.getWebSocketUrl()).isEqualTo("ws://localhost:2480/ws");

    component.setStickyTransactionServer(new Pair<>("leader-host", 2480));
    component.setStickyTransactionServer(null);

    assertThat(component.getUrl("command")).isEqualTo("http://localhost:2480/api/v1/command");
  }

  // Regression tests for issue #4550: getLeaderAddress NPE when leaderServer is null

  @Test
  void getLeaderAddressReturnsNullWhenNoLeader() {
    // TestableRemoteHttpComponent keeps requestClusterConfiguration() as a no-op,
    // so leaderServer stays null after construction.
    assertThat(component.getLeaderAddress()).isNull();
  }

  @Test
  void getLeaderAddressFormatsAddressWhenLeaderIsKnown() throws Exception {
    final Field f = RemoteHttpComponent.class.getDeclaredField("leaderServer");
    f.setAccessible(true);
    f.set(component, new Pair<>("db-leader.example.com", 2480));

    assertThat(component.getLeaderAddress()).isEqualTo("db-leader.example.com:2480");
  }

  // Regression tests for issue #4579: getNextReplicaAddress AIOOBE race when the replica list shrinks
  // (cleared/repopulated by requestClusterConfiguration) between the size check and the get().

  @SuppressWarnings("unchecked")
  private Pair<String, Integer> invokeGetNextReplicaAddress(final RemoteHttpComponent c) throws Exception {
    final Method m = RemoteHttpComponent.class.getDeclaredMethod("getNextReplicaAddress");
    m.setAccessible(true);
    try {
      return (Pair<String, Integer>) m.invoke(c);
    } catch (final InvocationTargetException e) {
      throw e.getCause() instanceof Exception ex ? ex : new RuntimeException(e.getCause());
    }
  }

  private void invokePublishReplicaServerList(final RemoteHttpComponent c, final List<Pair<String, Integer>> list)
      throws Exception {
    final Method m = RemoteHttpComponent.class.getDeclaredMethod("publishReplicaServerList", List.class);
    m.setAccessible(true);
    m.invoke(c, list);
  }

  @Test
  void getNextReplicaAddressReturnsLeaderWhenNoReplicas() throws Exception {
    final Field f = RemoteHttpComponent.class.getDeclaredField("leaderServer");
    f.setAccessible(true);
    f.set(component, new Pair<>("leader-host", 2480));

    invokePublishReplicaServerList(component, new ArrayList<>());

    assertThat(invokeGetNextReplicaAddress(component)).isEqualTo(new Pair<>("leader-host", 2480));
  }

  @Test
  void getNextReplicaAddressCyclesRoundRobin() throws Exception {
    final List<Pair<String, Integer>> replicas = new ArrayList<>(List.of(
        new Pair<>("r0", 2480), new Pair<>("r1", 2480), new Pair<>("r2", 2480)));
    invokePublishReplicaServerList(component, replicas);

    assertThat(invokeGetNextReplicaAddress(component)).isEqualTo(new Pair<>("r0", 2480));
    assertThat(invokeGetNextReplicaAddress(component)).isEqualTo(new Pair<>("r1", 2480));
    assertThat(invokeGetNextReplicaAddress(component)).isEqualTo(new Pair<>("r2", 2480));
    // Wraps around back to the first replica.
    assertThat(invokeGetNextReplicaAddress(component)).isEqualTo(new Pair<>("r0", 2480));
  }

  @Test
  void publishReplicaServerListResetsRoundRobinCursor() throws Exception {
    invokePublishReplicaServerList(component, new ArrayList<>(List.of(
        new Pair<>("r0", 2480), new Pair<>("r1", 2480), new Pair<>("r2", 2480))));

    // Advance the cursor near the end of the list.
    invokeGetNextReplicaAddress(component);
    invokeGetNextReplicaAddress(component);
    invokeGetNextReplicaAddress(component);

    // A topology change shrinks the cluster to a single replica. The cursor must reset so the next
    // read does not address a stale, out-of-range index.
    invokePublishReplicaServerList(component, new ArrayList<>(List.of(new Pair<>("only", 2480))));

    assertThat(invokeGetNextReplicaAddress(component)).isEqualTo(new Pair<>("only", 2480));
    assertThat(invokeGetNextReplicaAddress(component)).isEqualTo(new Pair<>("only", 2480));
  }

  /**
   * Reproduces issue #4579: one thread continuously rebuilds the replica list with sizes that vary
   * (including empty) while another thread calls getNextReplicaAddress(). The pre-fix reader re-read
   * the replicaServerList field three times (isEmpty / size / get), so a list shrunk between those
   * reads produced an ArrayIndexOutOfBoundsException. The fixed reader snapshots the reference once and
   * never goes out of bounds.
   */
  @Test
  void getNextReplicaAddressIsRaceFreeWhenReplicaListRebuilt() throws Exception {
    final Field f = RemoteHttpComponent.class.getDeclaredField("leaderServer");
    f.setAccessible(true);
    f.set(component, new Pair<>("leader-host", 2480));

    invokePublishReplicaServerList(component, new ArrayList<>(List.of(
        new Pair<>("r0", 2480), new Pair<>("r1", 2480), new Pair<>("r2", 2480))));

    final int iterations = 200_000;
    final AtomicReference<Throwable> failure = new AtomicReference<>();

    final Thread rebuilder = new Thread(() -> {
      try {
        for (int i = 0; i < iterations && failure.get() == null; i++) {
          final int size = i % 5; // cycles 0..4, including the empty list that triggered the AIOOBE
          final List<Pair<String, Integer>> list = new ArrayList<>(size);
          for (int j = 0; j < size; j++)
            list.add(new Pair<>("r" + j, 2480));
          invokePublishReplicaServerList(component, list);
        }
      } catch (final Throwable t) {
        failure.compareAndSet(null, t);
      }
    });

    final Thread reader = new Thread(() -> {
      try {
        for (int i = 0; i < iterations && failure.get() == null; i++)
          invokeGetNextReplicaAddress(component);
      } catch (final Throwable t) {
        failure.compareAndSet(null, t);
      }
    });

    rebuilder.start();
    reader.start();
    rebuilder.join();
    reader.join();

    assertThat(failure.get()).isNull();
  }

  // Regression tests for issue #4580: httpCommand's catch-all must not bury a malformed server
  // response or a callback-side bug as a generic RemoteException.

  /**
   * A HTTP 200 with a body that is not valid JSON is a protocol/transport problem. It must surface as a
   * clearly-labelled RemoteException ("Malformed server response") carrying the JSONException as cause, so it
   * is distinguishable from a network failure or a callback bug.
   */
  @Test
  void httpCommandMalformedJsonResponseThrowsLabelledRemoteException() throws Exception {
    withOneShotHttp200Server("this is { not : valid : json", port -> {
      final TestableRemoteHttpComponent c = new TestableRemoteHttpComponent("127.0.0.1", port, "root", "test");
      try {
        assertThatThrownBy(() -> c.httpCommand("GET", null, "server", null, null, null, false, false,
            (response, json) -> json))
            .isInstanceOf(RemoteException.class)
            .hasMessageContaining("Malformed server response")
            .hasCauseInstanceOf(JSONException.class);
      } finally {
        c.close();
      }
    });
  }

  /**
   * A RuntimeException thrown from inside the callback (e.g. a NPE or any client-side bug) must propagate
   * unchanged - same type, same message, original stack trace - instead of being wrapped as a generic
   * RemoteException that hides the real cause.
   */
  @Test
  void httpCommandCallbackRuntimeExceptionPropagatesUnchanged() throws Exception {
    withOneShotHttp200Server("{}", port -> {
      final TestableRemoteHttpComponent c = new TestableRemoteHttpComponent("127.0.0.1", port, "root", "test");
      try {
        assertThatThrownBy(() -> c.httpCommand("GET", null, "server", null, null, null, false, false,
            (response, json) -> {
              throw new IllegalStateException("callback boom");
            }))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("callback boom");
      } finally {
        c.close();
      }
    });
  }

  /**
   * A checked exception thrown from the callback (declared by the {@link RemoteHttpComponent.Callback}
   * interface) is still wrapped as a RemoteException: it cannot propagate as-is and there is no more specific
   * type to surface. This documents the preserved behaviour for the non-RuntimeException case.
   */
  @Test
  void httpCommandCallbackCheckedExceptionWrappedAsRemoteException() throws Exception {
    withOneShotHttp200Server("{}", port -> {
      final TestableRemoteHttpComponent c = new TestableRemoteHttpComponent("127.0.0.1", port, "root", "test");
      try {
        assertThatThrownBy(() -> c.httpCommand("GET", null, "server", null, null, null, false, false,
            (response, json) -> {
              throw new ParseException("checked failure", 0);
            }))
            .isInstanceOf(RemoteException.class)
            .hasCauseInstanceOf(ParseException.class);
      } finally {
        c.close();
      }
    });
  }

  /**
   * With the FIXED connection strategy {@code maxRetry} comes from NETWORK_SAME_SERVER_ERROR_RETRIES, whose
   * default of 0 is clamped to 1. That must not cap the separate election/503 retry budget
   * (HA_CLIENT_ELECTION_RETRY_COUNT): a transient 503 has to be retried on the same server, otherwise every
   * write issued while a node installs a snapshot is lost even though the server asked the client to retry.
   */
  @Test
  void httpCommandRetriesTransient503ThenSucceeds() throws Exception {
    final String error503 = new JSONObject().put("error", "Server is installing a snapshot, please retry").toString();

    withHttpServer(List.of(new StubResponse(503, error503), new StubResponse(200, "{\"result\":\"ok\"}")), port -> {
      final ContextConfiguration configuration = new ContextConfiguration();
      configuration.setValue(GlobalConfiguration.HA_CLIENT_ELECTION_RETRY_DELAY_MS, 10L);
      final TestableRemoteHttpComponent c = new TestableRemoteHttpComponent("127.0.0.1", port, "root", "test", configuration);
      c.setConnectionStrategy(RemoteHttpComponent.CONNECTION_STRATEGY.FIXED);
      try {
        final Object result = c.httpCommand("GET", null, "server", null, null, null, false, false,
            (response, json) -> json.getString("result"));
        assertThat(result).isEqualTo("ok");
      } finally {
        c.close();
      }
    });
  }

  // Regression tests for issue #5847: sendWithWatchdog() multiplied the millisecond
  // NETWORK_SOCKET_TIMEOUT by 1000, turning the intended watchdog into ~1000x its configured value
  // (default 30s became 8h20m).

  @Test
  void computeWatchdogMsTreatsTimeoutAsMilliseconds() {
    // The default NETWORK_SOCKET_TIMEOUT (30000 ms) must yield a 30 second watchdog, not 30000
    // seconds (8h20m).
    assertThat(RemoteHttpComponent.computeWatchdogMs(30_000)).isEqualTo(30_000L);
  }

  @Test
  void computeWatchdogMsPreservesLargerConfiguredTimeout() {
    // A caller-raised timeout (e.g. 120000 ms / 2 minutes) must not be scaled to ~1.4 days.
    assertThat(RemoteHttpComponent.computeWatchdogMs(120_000)).isEqualTo(120_000L);
  }

  @Test
  void computeWatchdogMsAppliesThirtySecondFloor() {
    // A configured timeout below the floor (or unset) still gets a usable watchdog.
    assertThat(RemoteHttpComponent.computeWatchdogMs(100)).isEqualTo(30_000L);
    assertThat(RemoteHttpComponent.computeWatchdogMs(0)).isEqualTo(30_000L);
  }

  // Issue #8565: a streamed answer gets the same silence floor as a buffered call

  @Test
  void streamSilenceBudgetHasTheBufferedPathFloor() {
    component.setTimeout(100);
    assertThat(component.streamSilenceMs()).isEqualTo(30_000L);
    component.setTimeout(120_000);
    assertThat(component.streamSilenceMs()).isEqualTo(120_000L);
  }

  /**
   * A server that accepts the connection, reads the request, and never responds exercises the case
   * the watchdog exists for (the per-request {@code HttpRequest} timeout does not cover it once
   * headers are pending indefinitely). With the fix, {@code sendWithWatchdog} is given an explicit,
   * short watchdog budget and must give up within that window - not 1000x it.
   */
  @Test
  void sendWithWatchdogFiresWithinConfiguredWindowNotAThousandTimesLonger() throws Exception {
    try (final ServerSocket serverSocket = LoopbackStubListener.bind()) {
      final int port = serverSocket.getLocalPort();

      final Thread serverThread = new Thread(() -> {
        try (final Socket client = serverSocket.accept()) {
          final InputStream in = client.getInputStream();
          final byte[] buf = new byte[8192];
          int total = 0;
          while (total < buf.length) {
            final int n = in.read(buf, total, buf.length - total);
            if (n < 0)
              break;
            total += n;
            if (new String(buf, 0, total, StandardCharsets.ISO_8859_1).contains("\r\n\r\n"))
              break;
          }
          // Never write a response: the client must give up on its own via the watchdog.
          Thread.sleep(10_000);
        } catch (final Exception ignored) {
          // best-effort: the test assertions cover the client side
        }
      });
      serverThread.setDaemon(true);
      serverThread.start();

      final TestableRemoteHttpComponent c = new TestableRemoteHttpComponent("127.0.0.1", port, "root", "test");
      try {
        final HttpRequest request = c.createRequestBuilder("GET", c.getUrl("server")).GET().build();

        final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
        assertThatThrownBy(() -> c.sendWithWatchdog(request, 200))
            .isInstanceOf(java.io.IOException.class)
            .hasMessageContaining("watchdog timeout after 200ms");

        // Bounded by the explicit 200ms watchdog window (generous margin for scheduling jitter),
        // nowhere near the pre-fix 1000x scaling (which would have meant no timeout at all here).
        stopwatch.assertGaveUpWithin(5_000L, "the explicit 200ms watchdog from the 1000x-scaled one that never fires");
      } finally {
        c.close();
      }
    }
  }

  private record StubResponse(int statusCode, String body) {
  }

  @FunctionalInterface
  private interface ServerAction {
    void run(int port) throws Exception;
  }

  /**
   * Starts a loopback HTTP server that answers the given responses in order, one per connection, then runs
   * {@code action} against its port. Used to exercise the client's retry loop across multiple attempts.
   */
  private void withHttpServer(final List<StubResponse> responses, final ServerAction action) throws Exception {
    try (final ServerSocket serverSocket = LoopbackStubListener.bind()) {
      final int port = serverSocket.getLocalPort();

      final Thread serverThread = new Thread(() -> {
        for (final StubResponse stub : responses) {
          try (final Socket client = serverSocket.accept()) {
            final InputStream in = client.getInputStream();
            final byte[] buf = new byte[8192];
            int total = 0;
            while (total < buf.length) {
              final int n = in.read(buf, total, buf.length - total);
              if (n < 0)
                break;
              total += n;
              if (new String(buf, 0, total, StandardCharsets.ISO_8859_1).contains("\r\n\r\n"))
                break;
            }
            final byte[] body = stub.body().getBytes(StandardCharsets.UTF_8);
            final byte[] header = ("HTTP/1.1 " + stub.statusCode() + " \r\nContent-Type: application/json\r\nContent-Length: "
                + body.length + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1);
            client.getOutputStream().write(header);
            client.getOutputStream().write(body);
            client.getOutputStream().flush();
          } catch (final Exception ignored) {
            // best-effort: the test assertions cover the client side
          }
        }
      });
      serverThread.setDaemon(true);
      serverThread.start();

      action.run(port);
    }
  }

  /**
   * Starts a single-shot loopback HTTP server that replies to one request with "HTTP/1.1 200 OK" and the
   * given body, then runs {@code action} against its port. The server thread drains the request headers
   * before writing the response so the client does not block on the request body.
   */
  private void withOneShotHttp200Server(final String responseBody, final ServerAction action) throws Exception {
    try (final ServerSocket serverSocket = LoopbackStubListener.bind()) {
      final int port = serverSocket.getLocalPort();

      final Thread serverThread = new Thread(() -> {
        try (final Socket client = serverSocket.accept()) {
          final InputStream in = client.getInputStream();
          final byte[] buf = new byte[8192];
          int total = 0;
          while (total < buf.length) {
            final int n = in.read(buf, total, buf.length - total);
            if (n < 0)
              break;
            total += n;
            if (new String(buf, 0, total, StandardCharsets.ISO_8859_1).contains("\r\n\r\n"))
              break;
          }
          final byte[] body = responseBody.getBytes(StandardCharsets.UTF_8);
          final byte[] header = ("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: " + body.length
              + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1);
          client.getOutputStream().write(header);
          client.getOutputStream().write(body);
          client.getOutputStream().flush();
        } catch (final Exception ignored) {
          // best-effort: the test assertions cover the client side
        }
      });
      serverThread.setDaemon(true);
      serverThread.start();

      action.run(port);
    }
  }
}
