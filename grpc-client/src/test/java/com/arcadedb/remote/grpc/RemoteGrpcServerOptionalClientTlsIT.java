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
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14480: with {@code arcadedb.grpc.tls.clientAuth=OPTIONAL} a client may connect with or without a certificate, but a
 * certificate it does present must chain to the trusted authority.
 */
class RemoteGrpcServerOptionalClientTlsIT extends MutualTlsServerFixture {

  @Override
  protected String clientAuth() {
    return "OPTIONAL";
  }

  @Test
  void aClientWithoutACertificateConnects() {
    final RemoteGrpcServer server = connect(null);
    assertThat(server.listDatabases()).contains(getDatabaseName());
  }

  @Test
  void aClientWithACertificateFromTheTrustedAuthorityConnects() {
    final RemoteGrpcServer server = connect(trustedClient);
    assertThat(server.listDatabases()).contains(getDatabaseName());
  }

  /**
   * The server's certificate request names the trusted authority, so the client's key manager has no matching certificate to
   * offer and sends none: with OPTIONAL that is the anonymous client above, which connects (and still needs its password).
   */
  @Test
  void aClientWhoseCertificateComesFromAnotherAuthorityConnectsAsAnonymous() {
    final RemoteGrpcServer server = connect(untrustedClient);
    assertThat(server.listDatabases()).contains(getDatabaseName());
  }

  /**
   * OPTIONAL makes the certificate optional, not its verification: a certificate the client does present (an authority named
   * like the trusted one gets past the client's issuer filter) is checked, and refused when it does not chain to the bundle.
   * Refused with a certificate alert, {@code bad_certificate}, so the client reports a permanent {@link SecurityException}
   * rather than a failure worth repeating (issue #15221): the server used to answer with the generic {@code internal_error}
   * alert.
   */
  @Test
  void aPresentedCertificateFromAnAuthorityImpersonatingTheTrustedOneIsRefused() {
    final RemoteGrpcServer server = connect(forgedClient);
    assertThatThrownBy(server::listDatabases).isInstanceOf(SecurityException.class)
        .isNotInstanceOf(NeedRetryException.class)
        .hasMessageContaining("client certificate").hasMessageContaining("mutual TLS")
        .hasMessageMatching("(?is).*alert[_:]\\s*bad_certificate.*")
        .hasMessageNotContaining("Authentication");
  }
}
