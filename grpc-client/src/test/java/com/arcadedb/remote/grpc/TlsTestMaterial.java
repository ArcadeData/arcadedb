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

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.util.Base64;
import java.util.concurrent.TimeUnit;

/**
 * Generates a self-signed certificate at test time with the JDK's own {@code keytool}, so no key material is committed and no
 * dependency is added, and writes it as the PEM pair (certificate, PKCS#8 private key) the gRPC plugin and the client read.
 */
final class TlsTestMaterial {
  private static final char[] STORE_PASSWORD = "changeit".toCharArray();

  final Path cert;
  final Path key;

  private TlsTestMaterial(final Path cert, final Path key) {
    this.cert = cert;
    this.key = key;
  }

  /**
   * @param san the {@code keytool -ext san=} value, e.g. {@code dns:localhost,ip:127.0.0.1}
   */
  static TlsTestMaterial generate(final Path dir, final String name, final String san) throws Exception {
    final Path store = dir.resolve(name + ".p12");
    final String keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
    // Output goes to a file and the timed wait comes first: reading the pipe to its end would block past the timeout on a stalled
    // keytool
    final Path log = dir.resolve(name + "-keytool.log");
    final Process process = new ProcessBuilder(keytool, "-genkeypair", "-alias", "s", "-keyalg", "RSA", "-keysize", "2048", "-dname",
        "CN=" + name, "-ext", "san=" + san, "-validity", "2", "-storetype", "PKCS12", "-keystore", store.toString(), "-storepass",
        new String(STORE_PASSWORD)).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    try {
      if (!process.waitFor(60, TimeUnit.SECONDS)) {
        process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
        throw new IOException("keytool did not finish within 60 seconds: " + Files.readString(log));
      }
    } catch (final InterruptedException e) {
      process.destroyForcibly();
      Thread.currentThread().interrupt();
      throw e;
    }
    if (process.exitValue() != 0)
      throw new IOException("keytool failed: " + Files.readString(log));

    final KeyStore keyStore = KeyStore.getInstance("PKCS12");
    try (final InputStream in = Files.newInputStream(store)) {
      keyStore.load(in, STORE_PASSWORD);
    }
    final Certificate certificate = keyStore.getCertificate("s");
    final PrivateKey privateKey = (PrivateKey) keyStore.getKey("s", STORE_PASSWORD);

    final Path certFile = dir.resolve(name + "-cert.pem");
    final Path keyFile = dir.resolve(name + "-key.pem");
    Files.writeString(certFile, pem("CERTIFICATE", certificate.getEncoded()));
    Files.writeString(keyFile, pem("PRIVATE KEY", privateKey.getEncoded()));
    return new TlsTestMaterial(certFile, keyFile);
  }

  private static String pem(final String type, final byte[] der) {
    return "-----BEGIN " + type + "-----\n" + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der)
        + "\n-----END " + type + "-----\n";
  }
}
