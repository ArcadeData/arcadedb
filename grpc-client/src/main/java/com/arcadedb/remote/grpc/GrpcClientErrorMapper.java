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
package com.arcadedb.remote.grpc;

import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.exception.VertexNotFoundException;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.remote.RemoteAlreadyExistsException;
import com.arcadedb.remote.RemoteException;
import com.arcadedb.remote.RemoteExceptionRebuilder;
import com.arcadedb.server.grpc.LeaderRedirectProtocol;
import io.grpc.Metadata;
import io.grpc.Status;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;

import java.net.ConnectException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.regex.Pattern;

/**
 * Rebuilds the original ArcadeDB engine exception from a gRPC error returned by the server.
 * <p>
 * A server that maps its exceptions through {@code GrpcErrorMapper} ships the fully-qualified exception
 * class name in a metadata trailer. When that trailer is present the exact type is reconstructed - this is
 * what lets {@code RemoteDatabase.transaction()}'s retry-on-{@link NeedRetryException} behave over gRPC as
 * it does over HTTP, and what keeps a permanent {@link DuplicatedKeyException} from being mis-typed as a
 * retryable conflict. When the trailer is absent (an older server) the legacy status-code mapping is used,
 * so this is backward compatible.
 * <p>
 * The trailer key strings must stay in sync with the server-side {@code GrpcErrorMapper}.
 */
final class GrpcClientErrorMapper {
  static final Metadata.Key<String> EXCEPTION_CLASS_KEY = Metadata.Key.of("arcadedb-exception-class",
      Metadata.ASCII_STRING_MARSHALLER);
  static final Metadata.Key<String> DUP_INDEX_KEY        = Metadata.Key.of("arcadedb-dup-index",
      Metadata.ASCII_STRING_MARSHALLER);
  static final Metadata.Key<String> DUP_KEYS_KEY         = Metadata.Key.of("arcadedb-dup-keys",
      Metadata.ASCII_STRING_MARSHALLER);
  static final Metadata.Key<String> ALREADY_EXISTS_KIND_KEY = Metadata.Key.of("arcadedb-already-exists-kind",
      Metadata.ASCII_STRING_MARSHALLER);
  static final Metadata.Key<String> NAME_TAKEN_KEY       = Metadata.Key.of("arcadedb-name-taken",
      Metadata.ASCII_STRING_MARSHALLER);
  static final Metadata.Key<String> UNAVAILABLE_REASON_KEY = Metadata.Key.of("arcadedb-unavailable-reason",
      Metadata.ASCII_STRING_MARSHALLER);
  static final Metadata.Key<String> VALIDATION_KIND_KEY  = Metadata.Key.of("arcadedb-validation-kind",
      Metadata.ASCII_STRING_MARSHALLER);

  private static final int MAX_CAUSE_DEPTH = 32;

  /**
   * A fatal TLS alert the peer sent about this client's certificate, as the TLS provider words it: the JDK's
   * {@code Received fatal alert: certificate_required}, or the OpenSSL/BoringSSL provider gRPC prefers,
   * {@code ...:SSLV3_ALERT_BAD_CERTIFICATE}. Anchored on {@code alert} so that only a RECEIVED alert matches, and limited to the
   * alerts of RFC 8446 section 6.2 that refuse a certificate (or the lack of one): no other TLS failure is covered.
   */
  private static final Pattern CERTIFICATE_REFUSAL_ALERT = Pattern.compile(
      "alert[_:]\\s*(certificate_required|bad_certificate|unsupported_certificate|certificate_revoked|certificate_expired"
          + "|certificate_unknown|unknown_ca|access_denied)(?![a-z_])", Pattern.CASE_INSENSITIVE);

  private GrpcClientErrorMapper() {
  }

  /**
   * Converts a gRPC failure into the matching ArcadeDB runtime exception. Never returns {@code null}.
   */
  static RuntimeException toException(final Throwable e) {
    final Status status = Status.fromThrowable(e);
    final Metadata trailers = Status.trailersFromThrowable(e);
    final String msg = status.getDescription() != null ? status.getDescription() : status.getCode().name();

    final String exceptionClass = trailers != null ? trailers.get(EXCEPTION_CLASS_KEY) : null;
    if (exceptionClass != null) {
      final RuntimeException reconstructed = reconstructFromClassName(exceptionClass, status.getCode(), msg, trailers);
      if (reconstructed != null)
        return reconstructed;
    }

    // A database the server has and does not serve now, named by a class this client does not know (issue #11049): the reason
    // trailer is the server's verdict, and it is the opposite of the retry the status row below reads an UNAVAILABLE as
    final String unavailableReason = trailers != null ? trailers.get(UNAVAILABLE_REASON_KEY) : null;
    if (unavailableReason != null && status.getCode() == Status.Code.UNAVAILABLE)
      return new DatabaseNotAvailableException(msg, DatabaseNotAvailableException.Reason.fromName(unavailableReason));

    // A TLS handshake the client refused (an untrusted certificate, a host the certificate does not name) or the server
    // refused: no retry changes the outcome, and the reason is the only clue the caller has, so it is not folded into the
    // generic "io exception" of a retryable UNAVAILABLE (issue #14401)
    if (status.getCode() == Status.Code.UNAVAILABLE) {
      // The server refusing THIS client's certificate (mutual TLS) is just as permanent. Under TLS 1.3 the client completes its
      // side of the handshake first, so the refusal arrives as an alert on a plain SSLException, which is not a handshake
      // exception and used to fall through to the retryable row below (issue #15161)
      final SSLException refusal = clientCertificateRefusal(e);
      if (refusal != null)
        return new SecurityException(
            "The gRPC server requires a client certificate it trusts (mutual TLS) and refused this client's during the TLS "
                + "handshake: " + refusal.getMessage(), e);
      final SSLHandshakeException handshake = handshakeFailure(e);
      if (handshake != null)
        return new SecurityException("TLS handshake with the gRPC server failed: " + handshake.getMessage(), e);
    }

    // Legacy / trailer-less fallback: map by status code only. A trailer-less UNAVAILABLE is the transport's (no server
    // authors one, see responseMayHaveBeenLost), and a read that met it can be run again.
    return switch (status.getCode()) {
      case NOT_FOUND -> new RecordNotFoundException(msg, null);
      case ALREADY_EXISTS -> new DuplicatedKeyException(dupIndex(trailers, msg), dupKeys(trailers, msg), null);
      case ABORTED -> new ConcurrentModificationException(msg);
      case DEADLINE_EXCEEDED -> new TimeoutException(msg);
      case PERMISSION_DENIED -> new SecurityException(msg);
      // A refused or missing credential: the type the HTTP driver raises for its 401/403, and the one the admin service's
      // UNAUTHENTICATED arm stands for (ArcadeDbGrpcAdminService), rather than a generic RemoteException (issue #11393)
      case UNAUTHENTICATED -> new SecurityException(msg);
      case UNAVAILABLE -> new NeedRetryException(msg);
      default -> new RemoteException("gRPC error: " + msg, e);
    };
  }

  /**
   * {@link #toException} for a failed {@code CommitTransaction}. A status-only {@code UNAVAILABLE} does not prove the
   * commit never landed, because the channel can drop after the request went out, so it is an unknown outcome and a
   * non-retryable {@link TransactionException}: {@code transaction()} must not re-run a scope whose first run may
   * already be durable (issues #8711, #8525). The HTTP client draws the same line. An error the server itself
   * classified (a class-name trailer, e.g. a conflict or a refusal by a follower) was produced before anything was
   * applied and keeps its type, and so does a failure to connect, which proves the request never left this client. A
   * client deadline that expired unanswered stays a {@link TimeoutException} but says the commit may have landed
   * (issue #8822).
   */
  static RuntimeException toCommitException(final Throwable e) {
    if (deadlineExpiredUnanswered(e))
      return new TimeoutException("Error on transaction commit: the deadline expired before the server answered and the "
          + "outcome is unknown, the transaction may have been committed (" + describe(e) + ")", e);
    if (!responseMayHaveBeenLost(e))
      return toException(e);
    return new TransactionException("Error on transaction commit: the connection was lost and the outcome is unknown, "
        + "the transaction may have been committed (" + describe(e) + ")", e);
  }

  /**
   * {@link #toException} for a failed RPC that applies and commits a write on its own, outside any client
   * transaction: a command, a record create/update/delete, a bulk insert or a time-series write sent without a
   * transaction id (issue #8525). Same line as {@link #toCommitException}: a status-only {@code UNAVAILABLE} that is
   * not a failure to connect may have been raised after the server applied the write and only its response was lost,
   * so it must not surface as a {@link NeedRetryException} - a caller honouring that type would apply the write a
   * second time and report success. It becomes a {@link RemoteException} saying the outcome is unknown, the message
   * the HTTP client raises for the same failure (issue #8136).
   * <p>
   * A client deadline that expired before any answer (a status-only {@code DEADLINE_EXCEEDED}) keeps its
   * {@link TimeoutException} type, which nothing replays, but says the same thing: the server may have applied the
   * write after the client stopped waiting (issue #8822). The admin writes of {@code RemoteGrpcServer} use this mapping
   * too, since none of them is sent again either.
   *
   * @param operation the RPC name, for the message only
   */
  static RuntimeException toAutoCommitWriteException(final Throwable e, final String operation) {
    if (deadlineExpiredUnanswered(e))
      return new TimeoutException("Error on executing remote operation '" + operation
          + "': the deadline expired before the server answered (" + describe(e)
          + "), so the server may already have applied it", e);
    if (!responseMayHaveBeenLost(e))
      return toException(e);
    return new RemoteException("Error on executing remote operation '" + operation
        + "': the connection failed and the request may already have reached the server (" + describe(e)
        + "), so the server may already have applied it. It is not reported as retryable, because a replay could apply"
        + " it twice", e);
  }

  /**
   * {@link #toAutoCommitWriteException} for a streaming write ({@code InsertStream}, {@code InsertBidirectional},
   * {@code TimeSeriesWriteStream}, {@code GraphBatchLoad}) that is not a dry run (issue #8822). These commit as they go
   * - per row, per batch or per chunk - so an answer lost mid-stream means that any part of the stream, from none of it
   * to all of it, may already be durable, and the message says so. Same carve-outs: a class-name trailer and a failure
   * to connect keep the plain mapping.
   *
   * @param operation the RPC name, for the message only
   */
  static RuntimeException toStreamingWriteException(final Throwable e, final String operation) {
    if (deadlineExpiredUnanswered(e))
      return new TimeoutException("Error on executing remote streaming operation '" + operation
          + "': the deadline expired before the server answered (" + describe(e)
          + "), so the server may already have applied some or all of it: the stream may be partially applied", e);
    if (!responseMayHaveBeenLost(e))
      return toException(e);
    return new RemoteException("Error on executing remote streaming operation '" + operation
        + "': the connection failed while the stream was open (" + describe(e)
        + "), so the server may already have applied some or all of it: the stream commits as it goes and may be "
        + "partially applied. It is not reported as retryable, because a replay could apply the applied part twice", e);
  }

  /**
   * Whether an admin RPC failed because the name it creates is taken: a user, an API token or a database (issue #10075).
   * The server names all three in the {@link #NAME_TAKEN_KEY} trailer (issue #10143) and with no exception-class trailer,
   * which {@link #toException} would read as the data plane's duplicate-key answer, so the admin calls ask this first.
   * <p>
   * The name-taken trailer is the signal. A trailer-less {@code ALREADY_EXISTS} is still read as a taken name too, but only
   * because a server that predates that trailer answers one exactly so; it is not a rule the server keeps, since the admin
   * service does send class-name trailers on other arms. An {@code ALREADY_EXISTS} that names its exception (a duplicate
   * key, or any typed conflict a later server sends) keeps the type that trailer names.
   */
  static boolean isNameTaken(final Throwable e) {
    if (Status.fromThrowable(e).getCode() != Status.Code.ALREADY_EXISTS)
      return false;
    final Metadata trailers = Status.trailersFromThrowable(e);
    if (trailers == null)
      return true;
    if (trailers.get(NAME_TAKEN_KEY) != null)
      return true;
    final String exceptionClass = trailers.get(EXCEPTION_CLASS_KEY);
    return exceptionClass == null || exceptionClass.isEmpty();
  }

  /**
   * The mapping of a failed ADMIN RPC (issue #10154): {@link #isNameTaken} first, then {@link #toAutoCommitWriteException} for an
   * RPC that changes server state or {@link #toException} for a read. The one place {@code RemoteGrpcServer} turns an admin
   * failure into an exception, unary and streaming alike: the taken-name check used to be repeated at two of its three catches,
   * and the streaming one - {@code importDatabase}, which creates a database - read a taken name as a duplicate key naming an
   * index that does not exist. Not folded into {@link #toException}: on the data plane a trailer-less {@code ALREADY_EXISTS} is
   * a duplicate key from a server that predates the class-name trailer, and stays one.
   *
   * @param operation the RPC name, for the message only
   * @param write     whether the RPC changes server state, so a lost answer is an unknown outcome rather than a retryable one
   */
  static RuntimeException toAdminException(final Throwable e, final String operation, final boolean write) {
    if (isNameTaken(e))
      return toNameTakenException(e);
    return write ? toAutoCommitWriteException(e, operation) : toException(e);
  }

  /**
   * The typed exception for a failure {@link #isNameTaken} recognised, carrying the server's own sentence
   * ({@code User 'x' already exists}) as its message. {@code RemoteGrpcServer.createDatabase} words its own instead,
   * keeping the {@code Failed to create database: ALREADY_EXISTS: ...} text its callers already match on.
   */
  static RemoteAlreadyExistsException toNameTakenException(final Throwable e) {
    final Status status = Status.fromThrowable(e);
    return new RemoteAlreadyExistsException(status.getDescription() != null ? status.getDescription() : status.getCode().name(), e);
  }

  /**
   * Whether {@code e} is a {@code DEADLINE_EXCEEDED} the server did not classify (no class-name trailer): the client's
   * own deadline expired, and the server may still have applied the request. A trailer means the server raised the
   * timeout itself, before it applied anything, and its own message is kept.
   */
  static boolean deadlineExpiredUnanswered(final Throwable e) {
    if (Status.fromThrowable(e).getCode() != Status.Code.DEADLINE_EXCEEDED)
      return false;
    final Metadata trailers = Status.trailersFromThrowable(e);
    return trailers == null || trailers.get(EXCEPTION_CLASS_KEY) == null;
  }

  /**
   * Whether the outcome of a write that failed with {@code e} is unknown: a lost response or an expired client
   * deadline, as {@link #toAutoCommitWriteException} draws the line.
   */
  static boolean outcomeUnknown(final Throwable e) {
    return deadlineExpiredUnanswered(e) || responseMayHaveBeenLost(e);
  }

  /**
   * Whether {@code e} is a status-only {@code UNAVAILABLE} that may have been raised after the server received the
   * request. A class-name trailer means the server answered, so it did not apply anything it was not reporting - which
   * holds only because every {@code UNAVAILABLE} the server authors carries one: the data plane through
   * {@code GrpcErrorMapper}, the admin service on its {@code NeedRetryException} arm and its connect-cluster answer
   * (issue #10143, pinned by {@code Issue10143AdminStatusRoundTripTest}); a
   * failure to connect means the request never left this client. Everything else - a reset, a GOAWAY, a channel
   * shut down mid-call - can follow a request the server already applied.
   * <p>
   * Over-reporting is deliberate: a client-side {@code Channel shutdown invoked} also lands here although nothing went
   * out, and so does a TLS failure that is neither a failed handshake nor a refused client certificate, because the
   * status alone cannot prove it. Reporting an unapplied write as "maybe applied" costs the caller a check; narrowing
   * this to save that check would let a replay apply a write twice.
   */
  static boolean responseMayHaveBeenLost(final Throwable e) {
    if (Status.fromThrowable(e).getCode() != Status.Code.UNAVAILABLE)
      return false;
    final Metadata trailers = Status.trailersFromThrowable(e);
    if (trailers != null && trailers.get(EXCEPTION_CLASS_KEY) != null)
      return false;
    return !provablyNeverSent(e);
  }

  /**
   * Whether the failure proves the request never reached the server: only a failure to establish the connection
   * does - a refused connection ({@link ConnectException}, which Netty's annotated variant extends) or a host that
   * does not resolve ({@link UnknownHostException}). gRPC carries that cause on the {@code UNAVAILABLE} status of a
   * call that could not get a transport.
   * <p>
   * A TLS handshake that failed proves it as well, on either side. The client's own failure is an
   * {@link SSLHandshakeException}, and gRPC sends nothing on a connection before its handshake completes (issue #14401).
   * The server's refusal of the client certificate is the {@link #clientCertificateRefusal certificate alert} it answers
   * with (issue #15161): under TLS 1.3 the client may already have written its request behind its own {@code Finished},
   * but a server that refuses the certificate never completes its handshake, so it never decrypts a byte of it. The alert
   * cannot follow a call the server ran either: HTTP/2, which gRPC runs on, forbids asking for a client certificate after
   * the handshake (RFC 8740). Any other {@link SSLException}, e.g. a connection closed mid-call, proves nothing and stays
   * an unknown outcome.
   * <p>
   * Deliberately narrow: a {@code NoRouteToHostException} or a connect-phase {@code SocketTimeoutException} is not a
   * {@link ConnectException} and stays an unknown outcome. Erring that way costs a caller a retry decision; erring the
   * other way applies a write twice. The walk is depth-bounded so a cyclic cause chain cannot hang it.
   */
  static boolean provablyNeverSent(final Throwable e) {
    // The depth cap also ends a self-referencing or cyclic chain, so no identity check is needed
    Throwable t = e;
    for (int depth = 0; t != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (t instanceof ConnectException || t instanceof UnknownHostException || t instanceof SSLHandshakeException
          || isCertificateRefusalAlert(t))
        return true;
      t = t.getCause();
    }
    return false;
  }

  /**
   * Whether {@code e} is an {@code UNAVAILABLE} raised by a failed TLS handshake, which {@link #toException} reports as a
   * {@link SecurityException}: one this client failed, or one the server failed by refusing the client certificate.
   */
  static boolean isTlsHandshakeFailure(final Throwable e) {
    return Status.fromThrowable(e).getCode() == Status.Code.UNAVAILABLE
        && (handshakeFailure(e) != null || clientCertificateRefusal(e) != null);
  }

  /**
   * @return the {@link SSLException} in the cause chain of {@code e} that carries the server's refusal of this client's
   * certificate, or null. Depth-bounded like {@link #provablyNeverSent}.
   */
  private static SSLException clientCertificateRefusal(final Throwable e) {
    Throwable t = e;
    for (int depth = 0; t != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (isCertificateRefusalAlert(t))
        return (SSLException) t;
      t = t.getCause();
    }
    return null;
  }

  /**
   * Whether {@code t} is an {@link SSLException} whose message names a {@link #CERTIFICATE_REFUSAL_ALERT}. The type alone
   * says nothing: a plain {@link SSLException} is also what a TLS connection broken mid-call raises.
   */
  private static boolean isCertificateRefusalAlert(final Throwable t) {
    return t instanceof SSLException && t.getMessage() != null && CERTIFICATE_REFUSAL_ALERT.matcher(t.getMessage()).find();
  }

  /**
   * @return the {@link SSLHandshakeException} in the cause chain of {@code e}, or null. Depth-bounded like
   * {@link #provablyNeverSent}.
   */
  private static SSLHandshakeException handshakeFailure(final Throwable e) {
    Throwable t = e;
    for (int depth = 0; t != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (t instanceof SSLHandshakeException handshake)
        return handshake;
      t = t.getCause();
    }
    return null;
  }

  private static String describe(final Throwable e) {
    final Status status = Status.fromThrowable(e);
    return status.getDescription() != null ? status.getDescription() : status.getCode().name();
  }

  private static RuntimeException reconstructFromClassName(final String exceptionClass, final Status.Code code, final String msg,
      final Metadata trailers) {
    return switch (exceptionClass) {
      // A taken schema object name (issue #10153). The server names it as a SchemaException so a client that predates the type
      // still rebuilds a SchemaException rather than reading ALREADY_EXISTS as a duplicate key; the status tells the two apart
      case "com.arcadedb.exception.AlreadyExistsException", "com.arcadedb.exception.TypeAlreadyExistsException" ->
          new AlreadyExistsException(alreadyExistsKind(trailers), msg);
      case "com.arcadedb.exception.DuplicatedKeyException" ->
          new DuplicatedKeyException(dupIndex(trailers, msg), dupKeys(trailers, msg), null);
      case "com.arcadedb.exception.ConcurrentModificationException" -> new ConcurrentModificationException(msg);
      case "com.arcadedb.exception.NeedRetryException" -> new NeedRetryException(msg);
      case "com.arcadedb.exception.RecordNotFoundException" -> new RecordNotFoundException(msg, null);
      // A missing edge endpoint keeps its own type (issue #11045), which is still a RecordNotFoundException
      case "com.arcadedb.exception.VertexNotFoundException" -> new VertexNotFoundException(msg, null, null);
      // A name that is no database (issue #10795): answered NOT_FOUND, which the status fallback reads as a missing record
      case "com.arcadedb.exception.DatabaseNotFoundException" -> new DatabaseNotFoundException(msg);
      // A database the server HAS and does not serve now (issue #11049): answered UNAVAILABLE, which the status fallback reads as
      // a retryable NeedRetryException, so transaction() spun its whole retry budget on a database that stays closed until an
      // operator opens it. Rebuilt with the state it is in, as the HTTP driver does from exceptionArgs (issue #10872)
      case "com.arcadedb.exception.DatabaseNotAvailableException" ->
          new DatabaseNotAvailableException(msg, DatabaseNotAvailableException.Reason.fromName(
              trailers != null ? trailers.get(UNAVAILABLE_REASON_KEY) : null));
      case "com.arcadedb.exception.TimeoutException" -> new TimeoutException(msg);
      // Stopped on request (issue #9689): its own type, so no retry loop mistakes it for a failure worth repeating
      case "com.arcadedb.exception.QueryTerminatedException" -> new QueryTerminatedException(msg);
      case "java.lang.SecurityException" -> new SecurityException(msg);
      case "com.arcadedb.network.binary.ServerIsNotTheLeaderException" ->
          new ServerIsNotTheLeaderException(msg, leaderAddress(trailers));
      // SchemaException (a missing type/bucket/property) and RecordNotFoundException (a missing record)
      // both classify to the same NOT_FOUND status server-side (issue #7123's ErrorCategory), so without
      // this exact-type reconstruction a schema error was indistinguishable from - and, worse, silently
      // reconstructed AS - a RecordNotFoundException by the legacy status-code fallback below.
      case "com.arcadedb.exception.SchemaException" -> code == Status.Code.ALREADY_EXISTS ?
          new AlreadyExistsException(alreadyExistsKind(trailers), msg) :
          new SchemaException(msg);
      // A listener refused the write (issues #10085, #10161): a refusal of the request, typed so it is not read as a fault
      case "com.arcadedb.exception.RecordVetoedException" -> new RecordVetoedException(msg);
      // with the constraint it violates (issue #11314), null from a server that does not send it
      case "com.arcadedb.exception.ValidationException" -> new ValidationException(
          ValidationException.Kind.fromName(trailers != null ? trailers.get(VALIDATION_KIND_KEY) : null), msg);
      default -> rebuildByName(exceptionClass, code, msg);
    };
  }

  /**
   * Any other ArcadeDB exception this client has a class for, rebuilt by its name as the HTTP driver does (issue #11045): the
   * command family used to fall back to the status code, which reads none of it. Null (an unknown class) lets the caller fall
   * back to the status.
   * <p>
   * An {@code UNAVAILABLE} carries one of two opposite verdicts, and a type rebuilt from it has to carry one of them too: a
   * retryable refusal (the admin service's {@link NeedRetryException} arm, issue #10143), or a database the server has and does
   * not serve now, which no retry of the transaction clears (issue #11049). The second is decided by the same
   * {@link ErrorCategory} table the server answered from, so a type it classifies {@link ErrorCategory#UNAVAILABLE} (a
   * {@code DatabaseIsClosedException}, a handle closed under the request) comes back as itself rather than as the retryable
   * status row, and any such type added to the engine later does too.
   */
  private static RuntimeException rebuildByName(final String exceptionClass, final Status.Code code, final String msg) {
    final RuntimeException rebuilt = RemoteExceptionRebuilder.rebuild(exceptionClass, msg);
    return rebuilt != null && (code != Status.Code.UNAVAILABLE || rebuilt instanceof NeedRetryException
        || ErrorCategory.of(rebuilt) == ErrorCategory.UNAVAILABLE) ? rebuilt : null;
  }

  /**
   * Returns the address to redirect to when a follower refused an RPC that only the leader may run: the
   * leader's gRPC address when the cluster could resolve one, otherwise its HTTP address. Both may be absent -
   * a refusal issued during an election names no leader at all - and the exception then carries a null address,
   * which is what {@code ServerIsNotTheLeaderException} means by "retry, destination unknown".
   * <p>
   * The gRPC address is preferred because it is the only one of the two this client can actually dial. The HTTP
   * address is kept as a fallback because it is always known when a leader is, and a caller that can map an
   * HTTP endpoint to its gRPC port is better off than one told nothing.
   */
  private static String leaderAddress(final Metadata trailers) {
    if (trailers == null)
      return null;
    final String grpcAddress = trailers.get(LeaderRedirectProtocol.LEADER_GRPC_ADDRESS);
    return grpcAddress != null ? grpcAddress : trailers.get(LeaderRedirectProtocol.LEADER_HTTP_ADDRESS);
  }

  /** The kind of schema object holding a taken name, or {@code null} when the server did not say (or named one this client lacks). */
  private static AlreadyExistsException.Kind alreadyExistsKind(final Metadata trailers) {
    return trailers != null ? AlreadyExistsException.Kind.fromName(trailers.get(ALREADY_EXISTS_KIND_KEY)) : null;
  }

  /**
   * Returns the Base64-decoded index-name trailer, or {@code fallback} (the server-supplied message) when
   * the trailer is absent - e.g. talking to an older server that never emits it - so diagnostics survive.
   */
  private static String dupIndex(final Metadata trailers, final String fallback) {
    final String v = trailers != null ? trailers.get(DUP_INDEX_KEY) : null;
    return v != null ? decodeTrailer(v) : fallback;
  }

  /**
   * Returns the Base64-decoded keys trailer, or {@code fallback} (the server-supplied message) when the
   * trailer is absent, so the reconstructed exception keeps a useful message against pre-upgrade servers.
   */
  private static String dupKeys(final Metadata trailers, final String fallback) {
    final String v = trailers != null ? trailers.get(DUP_KEYS_KEY) : null;
    return v != null ? decodeTrailer(v) : fallback;
  }

  /**
   * Mirror of the server-side Base64 encoding used to carry arbitrary (possibly non-ASCII) trailer values.
   * Falls back to the raw value if it is not valid Base64, so a malformed trailer never masks the error.
   */
  private static String decodeTrailer(final String value) {
    try {
      return new String(Base64.getDecoder().decode(value), StandardCharsets.UTF_8);
    } catch (final IllegalArgumentException e) {
      return value;
    }
  }
}
