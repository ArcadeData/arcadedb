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

import com.arcadedb.GlobalConfiguration;
import io.grpc.netty.shaded.io.netty.handler.ssl.OpenSsl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14480: a gRPC server running TLS with {@code arcadedb.grpc.tls.clientAuth} set and
 * {@code arcadedb.grpc.tls.trustCertificate} naming a certificate authority generated at test time. Two client certificates
 * are available: one the trusted authority issued, and one issued by another authority the server does not trust. A third,
 * {@link #forgedClient}, is issued by an authority with the trusted authority's very name but another key: the server's
 * certificate request does not filter it out, so the client presents it and only the server's signature check refuses it.
 */
abstract class MutualTlsServerFixture extends BaseGrpcClientServerTest {

  private   Path            tlsDir;
  protected TlsTestMaterial serverMaterial;
  protected TlsTestMaterial trustedClient;
  protected TlsTestMaterial untrustedClient;
  protected TlsTestMaterial forgedClient;

  private RemoteGrpcServer client;

  /** The value of {@code arcadedb.grpc.tls.clientAuth} the server starts with. */
  protected abstract String clientAuth();

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    try {
      tlsDir = Files.createTempDirectory("arcadedb-grpc-mtls");
      serverMaterial = TlsTestMaterial.generate(tlsDir, "server", "dns:localhost");
      final TlsTestMaterial trustedAuthority = TlsTestMaterial.generateAuthority(tlsDir, "trusted-ca");
      final TlsTestMaterial otherAuthority = TlsTestMaterial.generateAuthority(tlsDir, "other-ca");
      trustedClient = TlsTestMaterial.issue(tlsDir, "trusted-client", "dns:client.example.test", trustedAuthority);
      untrustedClient = TlsTestMaterial.issue(tlsDir, "untrusted-client", "dns:client.example.test", otherAuthority);
      final TlsTestMaterial forgedAuthority = TlsTestMaterial.generateAuthority(tlsDir, "forged-ca", "trusted-ca");
      forgedClient = TlsTestMaterial.issue(tlsDir, "forged-client", "dns:client.example.test", forgedAuthority);
      GlobalConfiguration.GRPC_TLS_TRUST_CERTIFICATE.setValue(trustedAuthority.cert.toString());
    } catch (final Exception e) {
      throw new IllegalStateException("Cannot generate the test certificates", e);
    }
    GlobalConfiguration.SERVER_PLUGINS.setValue("GRPC:com.arcadedb.server.grpc.GrpcServerPlugin");
    GlobalConfiguration.GRPC_TLS_ENABLED.setValue(true);
    GlobalConfiguration.GRPC_TLS_CERT.setValue(serverMaterial.cert.toString());
    GlobalConfiguration.GRPC_TLS_KEY.setValue(serverMaterial.key.toString());
    GlobalConfiguration.GRPC_TLS_CLIENT_AUTH.setValue(clientAuth());
  }

  @BeforeEach
  @Override
  public void beginTest() {
    super.beginTest();
  }

  @AfterEach
  @Override
  public void endTest() {
    if (client != null)
      client.close();
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    GlobalConfiguration.GRPC_TLS_ENABLED.reset();
    GlobalConfiguration.GRPC_TLS_CERT.reset();
    GlobalConfiguration.GRPC_TLS_KEY.reset();
    GlobalConfiguration.GRPC_TLS_CLIENT_AUTH.reset();
    GlobalConfiguration.GRPC_TLS_TRUST_CERTIFICATE.reset();
    super.endTest();
    if (tlsDir != null)
      try (final Stream<Path> files = Files.list(tlsDir)) {
        for (final Path file : files.toList())
          Files.deleteIfExists(file);
        Files.deleteIfExists(tlsDir);
      } catch (final IOException e) {
        // throwaway certificates in the temp directory: a leftover is harmless
      }
  }

  /** A client that trusts the server and presents {@code clientCertificate}, or no certificate when it is null. */
  protected RemoteGrpcServer connect(final TlsTestMaterial clientCertificate) {
    if (client != null)
      client.close();
    final GrpcClientTls.Builder tls = GrpcClientTls.builder().trustCertificate(serverMaterial.cert);
    if (clientCertificate != null)
      tls.clientCertificate(clientCertificate.cert, clientCertificate.key);
    client = new RemoteGrpcServer("localhost", getServerGrpcPort(), "root", DEFAULT_PASSWORD_FOR_TESTS, tls.build(), List.of(), 10_000);
    return client;
  }

  /**
   * The refusal of a presented certificate names the alert {@code bad_certificate} (issue #15221), on the OpenSSL provider
   * gRPC prefers: that is the provider the server chooses the alert for. On a platform without it the JDK provider answers
   * with a certificate alert of its own choice, and only the permanent refusal the caller already asserted is required.
   */
  protected static void assertRefusedAsABadCertificate(final RemoteGrpcServer server) {
    if (OpenSsl.isAvailable())
      assertThatThrownBy(server::listDatabases).hasMessageMatching("(?is).*alert[_:]\\s*bad_certificate.*");
  }

  /** The same, with a wrong password: the client certificate secures the transport only, it is not a credential. */
  protected RemoteGrpcServer connectWithWrongPassword(final TlsTestMaterial clientCertificate) {
    if (client != null)
      client.close();
    final GrpcClientTls tls = GrpcClientTls.builder().trustCertificate(serverMaterial.cert)
        .clientCertificate(clientCertificate.cert, clientCertificate.key).build();
    client = new RemoteGrpcServer("localhost", getServerGrpcPort(), "root", "not-the-password", tls, List.of(), 10_000);
    return client;
  }
}
