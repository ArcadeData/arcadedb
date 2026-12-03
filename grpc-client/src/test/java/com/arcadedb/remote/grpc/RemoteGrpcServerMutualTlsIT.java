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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14480: with {@code arcadedb.grpc.tls.clientAuth=REQUIRE} only a client presenting a certificate that chains to
 * {@code arcadedb.grpc.tls.trustCertificate} completes the handshake.
 */
class RemoteGrpcServerMutualTlsIT extends MutualTlsServerFixture {

  @Override
  protected String clientAuth() {
    return "REQUIRE";
  }

  @Test
  void aClientWithoutACertificateIsRefused() {
    final RemoteGrpcServer server = connect(null);
    assertRefusedByTheTlsLayer(server);
  }

  @Test
  void aClientWithACertificateFromTheTrustedAuthorityConnects() {
    final RemoteGrpcServer server = connect(trustedClient);
    assertThat(server.listDatabases()).contains(getDatabaseName());
  }

  /**
   * The certificate request names the trusted authority, so the client has no matching certificate and sends none: refused
   * exactly like the client without one.
   */
  @Test
  void aClientWithACertificateFromAnotherAuthorityIsRefused() {
    final RemoteGrpcServer server = connect(untrustedClient);
    assertRefusedByTheTlsLayer(server);
  }

  /**
   * An authority named like the trusted one passes the client's issuer filter, so this certificate IS presented: only the
   * server's trust manager, checking the signature against the configured bundle, refuses it.
   */
  @Test
  void aPresentedCertificateFromAnAuthorityImpersonatingTheTrustedOneIsRefused() {
    final RemoteGrpcServer server = connect(forgedClient);
    assertRefusedByTheTlsLayer(server);
  }

  @Test
  void aSelfSignedClientCertificateIsRefused() {
    final RemoteGrpcServer server = connect(serverMaterial);
    assertRefusedByTheTlsLayer(server);
  }

  /** The certificate secures the transport only: the TLS session is established and the call is refused for its credentials. */
  @Test
  void theTrustedCertificateDoesNotReplaceThePassword() {
    final RemoteGrpcServer server = connectWithWrongPassword(trustedClient);
    assertThatThrownBy(server::listDatabases).isInstanceOf(SecurityException.class).hasMessageContaining("Authentication");
  }

  /** Refused by the TLS layer, not by authentication: the failure names SSL/TLS, and the server ran no call to refuse. */
  private static void assertRefusedByTheTlsLayer(final RemoteGrpcServer server) {
    assertThatThrownBy(server::listDatabases).isInstanceOf(RuntimeException.class)
        .hasMessageMatching("(?is).*\\b(ssl|tls)\\b.*")
        .hasMessageNotContaining("Authentication");
  }
}
