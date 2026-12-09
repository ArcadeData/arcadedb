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

import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.remote.RemoteException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14401: validation of {@link GrpcClientTls} and its interplay with the cleartext-credentials guard. No server is
 * started: the files are only checked for presence here, never parsed.
 */
class GrpcClientTlsTest {

  @Test
  void aMissingTrustCertificateIsRefusedAtBuildTime(@TempDir final Path dir) {
    final Path missing = dir.resolve("absent.pem");
    assertThatThrownBy(() -> GrpcClientTls.builder().trustCertificate(missing).build()).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("absent.pem");
  }

  @Test
  void aClientCertificateNeedsItsPrivateKey(@TempDir final Path dir) throws Exception {
    final Path cert = Files.writeString(dir.resolve("c.pem"), "x");
    assertThatThrownBy(() -> GrpcClientTls.builder().clientCertificate(cert, dir.resolve("absent-private.pem")).build())
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("absent-private.pem");
  }

  @Test
  void aRefusedClientCertificateLeavesNoHalfPairBehind(@TempDir final Path dir) throws Exception {
    final Path cert = Files.writeString(dir.resolve("c.pem"), "x");
    final GrpcClientTls.Builder builder = GrpcClientTls.builder();
    assertThatThrownBy(() -> builder.clientCertificate(cert, dir.resolve("absent-private.pem"))).isInstanceOf(
        IllegalArgumentException.class);

    final GrpcClientTls tls = builder.build();
    assertThat(tls.getClientCertificate()).isNull();
    assertThat(tls.getClientPrivateKey()).isNull();
  }

  @Test
  void aRefusedReplacementKeepsTheValidPair(@TempDir final Path dir) throws Exception {
    final Path cert = Files.writeString(dir.resolve("c.pem"), "x");
    final Path privateKey = Files.writeString(dir.resolve("p.pem"), "x");
    final Path otherCert = Files.writeString(dir.resolve("c2.pem"), "x");
    final GrpcClientTls.Builder builder = GrpcClientTls.builder().clientCertificate(cert, privateKey);
    assertThatThrownBy(() -> builder.clientCertificate(otherCert, dir.resolve("absent.pem"))).isInstanceOf(
        IllegalArgumentException.class);

    final GrpcClientTls tls = builder.build();
    assertThat(tls.getClientCertificate()).isEqualTo(cert);
    assertThat(tls.getClientPrivateKey()).isEqualTo(privateKey);
  }

  @Test
  void anUnreadableTrustCertificateFailsTheStartAndCanBeRetried(@TempDir final Path dir) throws Exception {
    final Path garbage = Files.writeString(dir.resolve("garbage.pem"), "not a certificate");
    final RemoteGrpcServer server = new RemoteGrpcServer("192.0.2.1", 50051, "root", "secret",
        GrpcClientTls.builder().trustCertificate(garbage).build(), List.of(), 30_000);
    try {
      assertThatThrownBy(server::start).isInstanceOf(IllegalStateException.class).hasMessageContaining("TLS context")
          .hasMessageContaining("192.0.2.1");
      // No half-built channel is left behind: a second start fails the same way instead of returning early
      assertThatThrownBy(server::start).isInstanceOf(IllegalStateException.class).hasMessageContaining("TLS context");
    } finally {
      server.close();
    }
  }

  @Test
  void aBlankAuthorityIsRefused() {
    assertThatThrownBy(() -> GrpcClientTls.builder().authority(" ").build()).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void anEmptyConfigurationIsTheJvmDefaultTrust() {
    final GrpcClientTls tls = GrpcClientTls.builder().build();
    assertThat(tls.getTrustCertificate()).isNull();
    assertThat(tls.getClientCertificate()).isNull();
    assertThat(tls.getAuthority()).isNull();
  }

  @Test
  void theBuilderKeepsWhatItWasGiven(@TempDir final Path dir) throws Exception {
    final Path trust = Files.writeString(dir.resolve("ca.pem"), "x");
    final GrpcClientTls tls = GrpcClientTls.builder().trustCertificate(trust).authority("db.example.test").build();
    assertThat(tls.getTrustCertificate()).isEqualTo(trust);
    assertThat(tls.getAuthority()).isEqualTo("db.example.test");
  }

  @Test
  void aFailedHandshakeIsANonRetryableSecurityErrorThatSaysWhy() {
    final StatusRuntimeException failure = Status.UNAVAILABLE.withDescription("io exception")
        .withCause(new SSLHandshakeException("PKIX path building failed")).asRuntimeException();

    final RuntimeException mapped = GrpcClientErrorMapper.toException(failure);
    assertThat(mapped).isInstanceOf(SecurityException.class).isNotInstanceOf(NeedRetryException.class)
        .hasMessageContaining("TLS handshake").hasMessageContaining("PKIX path building failed").hasCause(failure);
  }

  @Test
  void aFailedHandshakeProvesAWriteWasNeverSent() {
    final StatusRuntimeException failure = Status.UNAVAILABLE.withCause(new SSLHandshakeException("bad certificate"))
        .asRuntimeException();

    assertThat(GrpcClientErrorMapper.provablyNeverSent(failure)).isTrue();
    assertThat(GrpcClientErrorMapper.toCommitException(failure)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("bad certificate");
  }

  /**
   * Issue #15161: under TLS 1.3 the server's refusal of the client certificate reaches the client after its own side of the
   * handshake completed, as an alert on a plain {@link SSLException}. Both spellings are covered: the JDK provider's and the
   * OpenSSL one gRPC prefers.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "Received fatal alert: certificate_required",
      "Received fatal alert: bad_certificate",
      "Received fatal alert: unknown_ca",
      "Received fatal alert: certificate_unknown",
      "Received fatal alert: unsupported_certificate",
      "Received fatal alert: certificate_revoked",
      "Received fatal alert: certificate_expired",
      "Received fatal alert: access_denied",
      "error:10000412:SSL routines:OPENSSL_internal:SSLV3_ALERT_BAD_CERTIFICATE",
      "error:1000045c:SSL routines:OPENSSL_internal:TLSV1_ALERT_CERTIFICATE_REQUIRED",
      "error:10000418:SSL routines:OPENSSL_internal:TLSV1_ALERT_UNKNOWN_CA" })
  void aClientCertificateTheServerRefusedIsANonRetryableSecurityErrorThatSaysWhy(final String alert) {
    final StatusRuntimeException failure = Status.UNAVAILABLE.withDescription("ssl exception")
        .withCause(new SSLException(alert)).asRuntimeException();

    final RuntimeException mapped = GrpcClientErrorMapper.toException(failure);
    assertThat(mapped).isInstanceOf(SecurityException.class).isNotInstanceOf(NeedRetryException.class)
        .hasMessageContaining("client certificate").hasMessageContaining("mutual TLS").hasMessageContaining(alert)
        .hasCause(failure);
    assertThat(GrpcClientErrorMapper.isTlsHandshakeFailure(failure)).isTrue();
  }

  /** The same alert under TLS 1.2 arrives inside the handshake: it names the client certificate too. */
  @Test
  void aClientCertificateRefusedInsideTheHandshakeSaysTheServerRefusedIt() {
    final StatusRuntimeException failure = Status.UNAVAILABLE.withDescription("io exception")
        .withCause(new SSLHandshakeException("Received fatal alert: bad_certificate")).asRuntimeException();

    assertThat(GrpcClientErrorMapper.toException(failure)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("client certificate").hasMessageContaining("bad_certificate");
  }

  /** The refusal can sit below the status cause: the transport wraps it. */
  @Test
  void aRefusedClientCertificateIsFoundDownTheCauseChain() {
    final StatusRuntimeException failure = Status.UNAVAILABLE.withDescription("ssl exception")
        .withCause(new IOException("decode", new SSLException("Received fatal alert: certificate_required")))
        .asRuntimeException();

    assertThat(GrpcClientErrorMapper.toException(failure)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("certificate_required");
  }

  /**
   * A server that refuses the client certificate never completes its handshake, so it cannot have run the call: a commit, a
   * write and a stream that meet the alert are reported as refused, not as possibly applied.
   */
  @Test
  void aRefusedClientCertificateProvesAWriteWasNeverApplied() {
    final StatusRuntimeException failure = Status.UNAVAILABLE.withDescription("ssl exception")
        .withCause(new SSLException("Received fatal alert: certificate_required")).asRuntimeException();

    assertThat(GrpcClientErrorMapper.provablyNeverSent(failure)).isTrue();
    assertThat(GrpcClientErrorMapper.responseMayHaveBeenLost(failure)).isFalse();
    assertThat(GrpcClientErrorMapper.outcomeUnknown(failure)).isFalse();
    assertThat(GrpcClientErrorMapper.toCommitException(failure)).isInstanceOf(SecurityException.class)
        .isNotInstanceOf(TransactionException.class).hasMessageContaining("client certificate");
    assertThat(GrpcClientErrorMapper.toAutoCommitWriteException(failure, "ExecuteCommand")).isInstanceOf(SecurityException.class)
        .hasMessageNotContaining("may already have applied");
    assertThat(GrpcClientErrorMapper.toStreamingWriteException(failure, "InsertStream")).isInstanceOf(SecurityException.class)
        .hasMessageNotContaining("partially applied");
    assertThat(GrpcClientErrorMapper.toAdminException(failure, "create user", true)).isInstanceOf(SecurityException.class);
  }

  /**
   * The detector is the alert, not the type: any other {@link SSLException} is what a TLS connection broken mid-call raises,
   * after a request the server may have applied. It stays retryable for a read and an unknown outcome for a write, including
   * one whose text merely mentions a certificate.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "Connection reset by peer",
      "SSLEngine closed already",
      "closing inbound before receiving peer's close_notify",
      "Received fatal alert: internal_error",
      "Received fatal alert: decrypt_error",
      "error:10000438:SSL routines:OPENSSL_internal:TLSV1_ALERT_INTERNAL_ERROR",
      "the bad_certificate of the day",
      "Received fatal alert: unknown_ca_bundle" })
  void anyOtherSslExceptionIsNotACertificateRefusal(final String message) {
    final StatusRuntimeException failure = Status.UNAVAILABLE.withDescription("ssl exception")
        .withCause(new SSLException(message)).asRuntimeException();

    assertThat(GrpcClientErrorMapper.toException(failure)).isInstanceOf(NeedRetryException.class);
    assertThat(GrpcClientErrorMapper.isTlsHandshakeFailure(failure)).isFalse();
    assertThat(GrpcClientErrorMapper.provablyNeverSent(failure)).isFalse();
    assertThat(GrpcClientErrorMapper.responseMayHaveBeenLost(failure)).isTrue();
    assertThat(GrpcClientErrorMapper.toCommitException(failure)).isInstanceOf(TransactionException.class)
        .hasMessageContaining("may have been committed");
    assertThat(GrpcClientErrorMapper.toAutoCommitWriteException(failure, "ExecuteCommand")).isInstanceOf(RemoteException.class)
        .hasMessageContaining("may already have applied");
  }

  /** The alert text on something that is no TLS failure, or on another status, changes nothing. */
  @Test
  void theAlertTextAloneIsNotACertificateRefusal() {
    final StatusRuntimeException notTls = Status.UNAVAILABLE.withDescription("io exception")
        .withCause(new IOException("Received fatal alert: certificate_required")).asRuntimeException();
    assertThat(GrpcClientErrorMapper.toException(notTls)).isInstanceOf(NeedRetryException.class);
    assertThat(GrpcClientErrorMapper.provablyNeverSent(notTls)).isFalse();

    final StatusRuntimeException noMessage = Status.UNAVAILABLE.withCause(new SSLException((String) null)).asRuntimeException();
    assertThat(GrpcClientErrorMapper.toException(noMessage)).isInstanceOf(NeedRetryException.class);

    final StatusRuntimeException otherStatus = Status.INTERNAL.withDescription("boom")
        .withCause(new SSLException("Received fatal alert: certificate_required")).asRuntimeException();
    assertThat(GrpcClientErrorMapper.toException(otherStatus)).isInstanceOf(RemoteException.class)
        .isNotInstanceOf(SecurityException.class);
    assertThat(GrpcClientErrorMapper.isTlsHandshakeFailure(otherStatus)).isFalse();
  }

  @Test
  void aPlainTransportFailureStaysRetryable() {
    final StatusRuntimeException failure = Status.UNAVAILABLE.withDescription("io exception")
        .withCause(new IOException("Connection reset")).asRuntimeException();

    assertThat(GrpcClientErrorMapper.toException(failure)).isInstanceOf(NeedRetryException.class);
  }

  @Test
  void aTlsChannelToARemoteHostMayCarryCredentials() {
    final RemoteGrpcServer server = new RemoteGrpcServer("192.0.2.1", 50051, "root", "secret", GrpcClientTls.builder().build(),
        List.of(), 30_000);
    assertThat(server.createCredentials()).isNotNull();
    assertThat(server.createCallCredentials("root", "secret")).isNotNull();
  }
}
