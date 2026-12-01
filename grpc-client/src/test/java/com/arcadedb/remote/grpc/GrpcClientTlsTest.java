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
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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
