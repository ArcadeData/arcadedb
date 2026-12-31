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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14401: against a server running {@code arcadedb.grpc.tls.enabled=true} with a self-signed certificate, the Java gRPC
 * client can trust that certificate without touching the JVM trust store, override the TLS authority and present a client
 * certificate.
 */
class RemoteGrpcServerTlsIT extends BaseGrpcClientServerTest {

  private Path            tlsDir;
  private TlsTestMaterial serverMaterial;
  private TlsTestMaterial strangerMaterial;

  private RemoteGrpcServer client;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    try {
      tlsDir = Files.createTempDirectory("arcadedb-grpc-tls");
      // Names localhost and one extra DNS name, NOT the IP 127.0.0.1
      serverMaterial = TlsTestMaterial.generate(tlsDir, "server", "dns:localhost,dns:db.example.test");
      strangerMaterial = TlsTestMaterial.generate(tlsDir, "stranger", "dns:localhost");
    } catch (final Exception e) {
      throw new IllegalStateException("Cannot generate the test certificates", e);
    }
    GlobalConfiguration.SERVER_PLUGINS.setValue("GRPC:com.arcadedb.server.grpc.GrpcServerPlugin");
    GlobalConfiguration.GRPC_TLS_ENABLED.setValue(true);
    GlobalConfiguration.GRPC_TLS_CERT.setValue(serverMaterial.cert.toString());
    GlobalConfiguration.GRPC_TLS_KEY.setValue(serverMaterial.key.toString());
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

  private RemoteGrpcServer connect(final String host, final GrpcClientTls tls) {
    if (client != null)
      client.close();
    client = new RemoteGrpcServer(host, getServerGrpcPort(), "root", DEFAULT_PASSWORD_FOR_TESTS, tls, List.of(), 10_000);
    return client;
  }

  private GrpcClientTls.Builder trustingTheServer() {
    return GrpcClientTls.builder().trustCertificate(serverMaterial.cert);
  }

  @Test
  void theJvmDefaultTrustRejectsTheSelfSignedCertificate() {
    client = new RemoteGrpcServer("localhost", getServerGrpcPort(), "root", DEFAULT_PASSWORD_FOR_TESTS, false, List.of(), 10_000);
    assertThatThrownBy(client::listDatabases).isInstanceOf(SecurityException.class)
        .hasMessageContaining("TLS handshake");
  }

  @Test
  void anEmptyTlsConfigurationIsTheJvmDefaultTrust() {
    final RemoteGrpcServer server = connect("localhost", GrpcClientTls.builder().build());
    assertThatThrownBy(server::listDatabases).isInstanceOf(SecurityException.class)
        .hasMessageContaining("TLS handshake");
  }

  @Test
  void theTrustedCertificateConnects() {
    final RemoteGrpcServer server = connect("localhost", trustingTheServer().build());
    assertThat(server.listDatabases()).contains(getDatabaseName());
  }

  @Test
  void createAndDropReportAFailedHandshakeAsATlsError() {
    final RemoteGrpcServer server = connect("localhost", GrpcClientTls.builder().trustCertificate(strangerMaterial.cert).build());
    assertThatThrownBy(() -> server.createDatabase("tlsNeverCreated")).isInstanceOf(SecurityException.class)
        .hasMessageContaining("TLS handshake");
    assertThatThrownBy(() -> server.dropDatabase(getDatabaseName())).isInstanceOf(SecurityException.class)
        .hasMessageContaining("TLS handshake");
    assertThat(getServer(0).getDatabaseNames()).contains(getDatabaseName()).doesNotContain("tlsNeverCreated");
  }

  @Test
  void theCertificateOfAnotherServerIsRejected() {
    final RemoteGrpcServer server = connect("localhost", GrpcClientTls.builder().trustCertificate(strangerMaterial.cert).build());
    assertThatThrownBy(server::listDatabases).isInstanceOf(SecurityException.class)
        .hasMessageContaining("TLS handshake");
  }

  @Test
  void aHostTheCertificateDoesNotNameIsRejectedUntilTheAuthorityIsOverridden() {
    final RemoteGrpcServer byIp = connect("127.0.0.1", trustingTheServer().build());
    assertThatThrownBy(byIp::listDatabases).isInstanceOf(SecurityException.class)
        .hasMessageContaining("TLS handshake");

    final RemoteGrpcServer overridden = connect("127.0.0.1", trustingTheServer().authority("db.example.test").build());
    assertThat(overridden.listDatabases()).contains(getDatabaseName());
  }

  @Test
  void aClientCertificateCanBePresented() {
    final RemoteGrpcServer server = connect("localhost",
        trustingTheServer().clientCertificate(strangerMaterial.cert, strangerMaterial.key).build());
    assertThat(server.listDatabases()).contains(getDatabaseName());
  }

  @Test
  void aDatabaseRunsQueriesOverTheTrustedChannel() {
    final RemoteGrpcServer server = connect("localhost", trustingTheServer().build());
    final RemoteGrpcDatabase database = new RemoteGrpcDatabase(server, "localhost", getServerGrpcPort(), getServerHttpPort(),
        getDatabaseName(), "root", DEFAULT_PASSWORD_FOR_TESTS);
    try (final ResultSet result = database.query("sql", "SELECT 1 AS one")) {
      assertThat(result.next().<Integer>getProperty("one")).isEqualTo(1);
    } finally {
      database.close();
    }
  }
}
