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
package com.arcadedb.server.grpc;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.ConfigurationException;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import io.grpc.ServerCredentials;
import io.grpc.TlsServerCredentials;
import io.grpc.netty.shaded.io.netty.handler.ssl.OpenSsl;
import io.grpc.netty.shaded.io.netty.handler.ssl.OpenSslCertificateException;
import io.grpc.netty.shaded.io.netty.internal.tcnative.CertificateVerifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLEngine;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * Transport-security hardening for {@link GrpcServerPlugin}: TLS must fail closed instead of silently downgrading to
 * plaintext (SEC-3 standard mode, SEC-4 xds mode), and the inbound metadata cap must be resolved from configuration
 * with a sane default (SEC-8).
 */
class GrpcServerPluginTlsHardeningTest {

  @TempDir
  Path tempDir;

  private GrpcServerPlugin pluginWithConfig(final ContextConfiguration config) {
    final GrpcServerPlugin plugin = new GrpcServerPlugin();
    final ArcadeDBServer server = TestServerHelper.unstartedServer(tempDir, config);
    plugin.configure(server, config);
    return plugin;
  }

  @Test
  void standardModeFailsClosedWhenCertPathMissing() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue("arcadedb.grpc.tls.enabled", "true");
    // No cert/key path configured at all.
    final GrpcServerPlugin plugin = pluginWithConfig(config);

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("Refusing to start with cleartext");

    assertThat(plugin.getStatus().standardServerRunning).isFalse();
  }

  @Test
  void standardModeFailsClosedWhenCertFileAbsent() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue("arcadedb.grpc.tls.enabled", "true");
    config.setValue("arcadedb.grpc.tls.cert", tempDir.resolve("missing-cert.pem").toString());
    config.setValue("arcadedb.grpc.tls.key", tempDir.resolve("missing-key.pem").toString());
    final GrpcServerPlugin plugin = pluginWithConfig(config);

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("Refusing to start with cleartext");

    assertThat(plugin.getStatus().standardServerRunning).isFalse();
  }

  @Test
  void xdsModeFailsClosedWhenCertMissing() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue("arcadedb.grpc.mode", "xds");
    config.setValue("arcadedb.grpc.tls.enabled", "true");
    final GrpcServerPlugin plugin = pluginWithConfig(config);

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("Refusing to start with cleartext");

    assertThat(plugin.getStatus().xdsServerRunning).isFalse();
  }

  @Test
  void bothModeFailsClosedWhenCertMissing() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue("arcadedb.grpc.mode", "both");
    config.setValue("arcadedb.grpc.tls.enabled", "true");
    final GrpcServerPlugin plugin = pluginWithConfig(config);

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("Refusing to start with cleartext");

    assertThat(plugin.getStatus().standardServerRunning).isFalse();
    assertThat(plugin.getStatus().xdsServerRunning).isFalse();
  }

  @Test
  void metadataCapDefaultsToSixteenKilobytes() {
    final GrpcServerPlugin plugin = new GrpcServerPlugin();
    assertThat(plugin.getMaxMetadataSizeBytes(new ContextConfiguration())).isEqualTo(16 * 1024);
  }

  @Test
  void metadataCapIsConfigurableInKilobytes() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue("arcadedb.grpc.maxMetadataSize", "8");
    final GrpcServerPlugin plugin = new GrpcServerPlugin();
    assertThat(plugin.getMaxMetadataSizeBytes(config)).isEqualTo(8 * 1024);
  }

  @Test
  void metadataCapIsClampedToAtLeastOneKilobyte() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue("arcadedb.grpc.maxMetadataSize", "0");
    final GrpcServerPlugin plugin = new GrpcServerPlugin();
    assertThat(plugin.getMaxMetadataSizeBytes(config)).isEqualTo(1024);
  }

  @Test
  void metadataCapDoesNotOverflowForHugeValue() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue("arcadedb.grpc.maxMetadataSize", String.valueOf(Integer.MAX_VALUE));
    final GrpcServerPlugin plugin = new GrpcServerPlugin();
    assertThat(plugin.getMaxMetadataSizeBytes(config)).isEqualTo(Integer.MAX_VALUE);
  }

  /**
   * Issue #9316: {@code tls.enabled} written in the server configuration FILE used to be dropped as an unknown setting, so
   * the plugin saw its default (false) and served cleartext while the operator had TLS written down. Loaded the way the
   * server loads the file, it must now reach the plugin and fail closed on the missing certificate.
   */
  @Test
  void tlsEnabledInTheServerConfigurationFileIsHonoured() {
    final ContextConfiguration config = new ContextConfiguration();
    config.fromJSON("{\"configuration\":{\"grpc.port\":0,\"grpc.tls.enabled\":true,\"grpc.reflection.enabled\":false}}");
    final GrpcServerPlugin plugin = pluginWithConfig(config);

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("Refusing to start with cleartext");

    assertThat(plugin.getStatus().standardServerRunning).isFalse();
  }

  /** The raw text of a -D that is not boolean refuses to start, as it did when the key was a bare string (issue #8935). */
  @Test
  void nonBooleanSystemPropertyRefusesToStart() {
    final String key = GlobalConfiguration.GRPC_TLS_ENABLED.getKey();
    System.setProperty(key, "yes");
    try {
      final GrpcServerPlugin plugin = pluginWithConfig(new ContextConfiguration());

      assertThatThrownBy(plugin::startService)
          .isInstanceOf(ConfigurationException.class)
          .hasMessageContaining("yes");
      assertThat(plugin.getStatus().standardServerRunning).isFalse();
    } finally {
      System.clearProperty(key);
    }
  }

  /** An unknown mode is refused instead of starting no listener and reporting success. */
  @Test
  void invalidModeRefusesToStart() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue("arcadedb.grpc.mode", "stadnard");
    final GrpcServerPlugin plugin = pluginWithConfig(config);

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("stadnard");
    assertThat(plugin.getStatus().standardServerRunning).isFalse();
  }

  // Issue #14480: mutual TLS. Every refusal below is checked on the standard path and, where the code path differs, on the xDS one.

  /** Existing cert/key files: their content is only parsed when the server is built, after the checks under test. */
  private ContextConfiguration mutualTlsConfig(final String mode, final String clientAuth) throws Exception {
    final Path cert = Files.writeString(tempDir.resolve("cert.pem"), "not parsed before the checks");
    final Path key = Files.writeString(tempDir.resolve("key.pem"), "not parsed before the checks");
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue("arcadedb.grpc.port", "0");
    config.setValue("arcadedb.grpc.mode", mode);
    config.setValue("arcadedb.grpc.tls.enabled", "true");
    config.setValue("arcadedb.grpc.tls.cert", cert.toString());
    config.setValue("arcadedb.grpc.tls.key", key.toString());
    config.setValue("arcadedb.grpc.tls.clientAuth", clientAuth);
    return config;
  }

  @Test
  void clientAuthDefaultsToNone() {
    assertThat(GlobalConfiguration.GRPC_TLS_CLIENT_AUTH.getDefValue()).isEqualTo("NONE");
    assertThat(GlobalConfiguration.GRPC_TLS_TRUST_CERTIFICATE.getDefValue()).isNull();
    final GrpcServerPlugin plugin = pluginWithConfig(new ContextConfiguration());
    assertThat(plugin.resolveClientAuth(new ContextConfiguration())).isEqualTo(TlsServerCredentials.ClientAuth.NONE);
  }

  @Test
  void clientAuthIsCaseInsensitive() throws Exception {
    final ContextConfiguration config = mutualTlsConfig("standard", "require");
    assertThat(pluginWithConfig(config).resolveClientAuth(config)).isEqualTo(TlsServerCredentials.ClientAuth.REQUIRE);
  }

  @Test
  void invalidClientAuthRefusesToStart() throws Exception {
    final ContextConfiguration config = mutualTlsConfig("standard", "MANDATORY");
    config.setValue("arcadedb.grpc.tls.trustCertificate", Files.writeString(tempDir.resolve("ca.pem"), "ca").toString());
    final GrpcServerPlugin plugin = pluginWithConfig(config);

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("MANDATORY")
        .hasMessageContaining("arcadedb.grpc.tls.clientAuth");
    assertThat(plugin.getStatus().standardServerRunning).isFalse();
  }

  @Test
  void standardModeRequireWithoutTrustCertificateRefusesToStart() throws Exception {
    final GrpcServerPlugin plugin = pluginWithConfig(mutualTlsConfig("standard", "REQUIRE"));

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("arcadedb.grpc.tls.trustCertificate")
        .hasMessageContaining("Refusing to start without client certificate verification");
    assertThat(plugin.getStatus().standardServerRunning).isFalse();
  }

  @Test
  void standardModeOptionalWithoutTrustCertificateRefusesToStart() throws Exception {
    final GrpcServerPlugin plugin = pluginWithConfig(mutualTlsConfig("standard", "OPTIONAL"));

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("arcadedb.grpc.tls.trustCertificate");
    assertThat(plugin.getStatus().standardServerRunning).isFalse();
  }

  @Test
  void xdsModeRequireWithoutTrustCertificateRefusesToStart() throws Exception {
    final GrpcServerPlugin plugin = pluginWithConfig(mutualTlsConfig("xds", "REQUIRE"));

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("arcadedb.grpc.tls.trustCertificate")
        .hasMessageContaining("Refusing to start without client certificate verification");
    assertThat(plugin.getStatus().xdsServerRunning).isFalse();
  }

  @Test
  void bothModeRequireWithoutTrustCertificateRefusesToStart() throws Exception {
    final GrpcServerPlugin plugin = pluginWithConfig(mutualTlsConfig("both", "REQUIRE"));

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("arcadedb.grpc.tls.trustCertificate");
    assertThat(plugin.getStatus().standardServerRunning).isFalse();
    assertThat(plugin.getStatus().xdsServerRunning).isFalse();
  }

  @Test
  void standardModeRequireWithAbsentTrustCertificateFileRefusesToStart() throws Exception {
    final ContextConfiguration config = mutualTlsConfig("standard", "REQUIRE");
    config.setValue("arcadedb.grpc.tls.trustCertificate", tempDir.resolve("missing-ca.pem").toString());
    final GrpcServerPlugin plugin = pluginWithConfig(config);

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("missing-ca.pem");
    assertThat(plugin.getStatus().standardServerRunning).isFalse();
  }

  @Test
  void xdsModeRequireWithAbsentTrustCertificateFileRefusesToStart() throws Exception {
    final ContextConfiguration config = mutualTlsConfig("xds", "REQUIRE");
    config.setValue("arcadedb.grpc.tls.trustCertificate", tempDir.resolve("missing-ca.pem").toString());
    final GrpcServerPlugin plugin = pluginWithConfig(config);

    assertThatThrownBy(plugin::startService)
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("missing-ca.pem");
    assertThat(plugin.getStatus().xdsServerRunning).isFalse();
  }

  /** A client-certificate request on a cleartext endpoint cannot be honoured: refused on every mode, not ignored. */
  @Test
  void clientAuthWithoutTlsRefusesToStart() throws Exception {
    for (final String mode : new String[] { "standard", "xds", "both" }) {
      final ContextConfiguration config = mutualTlsConfig(mode, "REQUIRE");
      config.setValue("arcadedb.grpc.tls.enabled", "false");
      config.setValue("arcadedb.grpc.tls.trustCertificate", Files.writeString(tempDir.resolve("ca.pem"), "ca").toString());
      final GrpcServerPlugin plugin = pluginWithConfig(config);

      assertThatThrownBy(plugin::startService)
          .as(mode)
          .isInstanceOf(SecurityException.class)
          .hasMessageContaining("arcadedb.grpc.tls.enabled=true");
      assertThat(plugin.getStatus().standardServerRunning).as(mode).isFalse();
      assertThat(plugin.getStatus().xdsServerRunning).as(mode).isFalse();
    }
  }

  @Test
  void xdsCredentialsCarryTheClientAuthAndTheTrustedAuthority() throws Exception {
    final ContextConfiguration config = mutualTlsConfig("xds", "REQUIRE");
    final Path ca = authorityPem("ca");
    config.setValue("arcadedb.grpc.tls.trustCertificate", ca.toString());

    final ServerCredentials credentials = pluginWithConfig(config).resolveXdsCredentials(config);

    assertThat(credentials).isInstanceOf(TlsServerCredentials.class);
    final TlsServerCredentials tls = (TlsServerCredentials) credentials;
    assertThat(tls.getClientAuth()).isEqualTo(TlsServerCredentials.ClientAuth.REQUIRE);
    // Verified by the trust manager that names the certificate in its refusals (issue #15221), holding the configured authority
    assertThat(tls.getRootCertificates()).isNull();
    assertThat(tls.getTrustManagers()).singleElement().isInstanceOf(GrpcClientCertificateTrustManager.class);
    assertThat(((GrpcClientCertificateTrustManager) tls.getTrustManagers().get(0)).getAcceptedIssuers())
        .containsExactly(certificates(ca).toArray(new X509Certificate[0]));
  }

  /**
   * Issue #15221: the trust manager built from the bundle verifies as the platform does, and refuses a certificate that
   * chains to no authority of the bundle as an unknown issuer, which the OpenSSL provider answers with a certificate alert
   * where the platform's own exception made it answer {@code internal_error}.
   */
  @Test
  void theTrustManagerOfTheBundleRefusesAnUnknownIssuerAsACertificateError() throws Exception {
    final Path ca = authorityPem("trusted");
    final X509Certificate[] trusted = certificates(ca).toArray(new X509Certificate[0]);
    final X509Certificate[] stranger = certificates(authorityPem("stranger")).toArray(new X509Certificate[0]);

    final GrpcClientCertificateTrustManager trustManager = GrpcClientCertificateTrustManager.forBundle(ca.toFile());

    assertThat(trustManager.getAcceptedIssuers()).containsExactly(trusted);
    trustManager.checkClientTrusted(trusted, "RSA");

    assumeThat(OpenSsl.isAvailable()).as("the OpenSSL provider gRPC prefers is available on this platform").isTrue();
    assertThatThrownBy(() -> trustManager.checkClientTrusted(stranger, "RSA"))
        .isInstanceOf(OpenSslCertificateException.class)
        .hasCauseInstanceOf(CertificateException.class)
        .extracting(e -> ((OpenSslCertificateException) e).errorCode())
        .isEqualTo(CertificateVerifier.X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY);
  }

  /** On the JDK provider too, the refusal is a refusal: translated or not, the certificate is never accepted. */
  @Test
  void theTrustManagerOfTheBundleRefusesAnUnknownIssuerOnEveryProvider() throws Exception {
    final X509Certificate[] stranger = certificates(authorityPem("stranger")).toArray(new X509Certificate[0]);
    final GrpcClientCertificateTrustManager trustManager = GrpcClientCertificateTrustManager.forBundle(authorityPem("trusted").toFile());

    assertThatThrownBy(() -> trustManager.checkClientTrusted(stranger, "RSA")).isInstanceOf(CertificateException.class);
    assertThatThrownBy(() -> trustManager.checkClientTrusted(stranger, "RSA", (SSLEngine) null)).isInstanceOf(CertificateException.class);
  }

  @SuppressWarnings("unchecked")
  private static List<X509Certificate> certificates(final Path pem) throws Exception {
    try (final InputStream in = Files.newInputStream(pem)) {
      return new ArrayList<>((Collection<X509Certificate>) CertificateFactory.getInstance("X.509").generateCertificates(in));
    }
  }

  /**
   * A trust bundle that holds no certificate refuses to start on every mode. The xDS credentials only read its bytes, so without
   * the check at startup that listener would start and then fail every handshake.
   */
  @Test
  void trustCertificateThatIsNotAPemBundleRefusesToStart() throws Exception {
    for (final String mode : new String[] { "standard", "xds", "both" })
      for (final String content : new String[] { "the trusted authority", "" }) {
        final ContextConfiguration config = mutualTlsConfig(mode, "REQUIRE");
        config.setValue("arcadedb.grpc.tls.trustCertificate", Files.writeString(tempDir.resolve("garbage-ca.pem"), content).toString());
        final GrpcServerPlugin plugin = pluginWithConfig(config);

        assertThatThrownBy(plugin::startService)
            .as(mode + " '" + content + "'")
            .isInstanceOf(SecurityException.class)
            .hasMessageContaining("garbage-ca.pem")
            .hasMessageContaining("Refusing to start without client certificate verification");
        assertThat(plugin.getStatus().standardServerRunning).as(mode).isFalse();
        assertThat(plugin.getStatus().xdsServerRunning).as(mode).isFalse();
      }
  }

  /** A certificate authority generated with the JDK's keytool, written as a PEM bundle of one certificate. */
  private Path authorityPem(final String name) throws Exception {
    final Path store = tempDir.resolve(name + ".p12");
    final Path pem = tempDir.resolve(name + ".pem");
    keytool("-genkeypair", "-alias", "s", "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=" + name, "-validity", "2", "-ext",
        "bc:c", "-storetype", "PKCS12", "-keystore", store.toString(), "-storepass", "changeit");
    keytool("-exportcert", "-rfc", "-alias", "s", "-keystore", store.toString(), "-storepass", "changeit", "-file", pem.toString());
    return pem;
  }

  private void keytool(final String... args) throws Exception {
    final List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
    command.addAll(List.of(args));
    final Path log = tempDir.resolve("keytool.log");
    final Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    if (!process.waitFor(60, TimeUnit.SECONDS)) {
      process.destroyForcibly();
      throw new IOException("keytool did not finish within 60 seconds: " + Files.readString(log));
    }
    if (process.exitValue() != 0)
      throw new IOException("keytool failed: " + Files.readString(log));
  }

  @Test
  void xdsCredentialsWithoutClientAuthRequestNoCertificate() throws Exception {
    final ContextConfiguration config = mutualTlsConfig("xds", "NONE");
    // a trust certificate set while clientAuth is NONE is not used: the endpoint does not ask for a client certificate
    config.setValue("arcadedb.grpc.tls.trustCertificate", tempDir.resolve("never-read.pem").toString());

    final TlsServerCredentials tls = (TlsServerCredentials) pluginWithConfig(config).resolveXdsCredentials(config);

    assertThat(tls.getClientAuth()).isEqualTo(TlsServerCredentials.ClientAuth.NONE);
    assertThat(tls.getRootCertificates()).isNull();
  }
}
