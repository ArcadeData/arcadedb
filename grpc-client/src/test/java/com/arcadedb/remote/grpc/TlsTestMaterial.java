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
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Generates certificates at test time with the JDK's own {@code keytool}, so no key material is committed and no dependency is
 * added, and writes them as the PEM pair (certificate chain, PKCS#8 private key) the gRPC plugin and the client read: a
 * self-signed certificate, a certificate authority, or a certificate that authority issued.
 */
final class TlsTestMaterial {
  private static final char[] STORE_PASSWORD = "changeit".toCharArray();

  final Path cert;
  final Path key;
  // the PKCS12 store of an authority, which signs the certificates issue() makes; null for any other material
  private final Path store;

  private TlsTestMaterial(final Path cert, final Path key, final Path store) {
    this.cert = cert;
    this.key = key;
    this.store = store;
  }

  /**
   * @param san the {@code keytool -ext san=} value, e.g. {@code dns:localhost,ip:127.0.0.1}
   */
  static TlsTestMaterial generate(final Path dir, final String name, final String san) throws Exception {
    final Path store = genKeyPair(dir, name, name, san, false);
    final KeyStore keyStore = load(store);
    return write(dir, name, pem("CERTIFICATE", keyStore.getCertificate("s").getEncoded()), keyStore);
  }

  /**
   * A self-signed certificate authority: its {@link #cert} is the bundle a peer trusts, and {@link #issue} signs certificates
   * that chain to it.
   */
  static TlsTestMaterial generateAuthority(final Path dir, final String name) throws Exception {
    return generateAuthority(dir, name, name);
  }

  /**
   * The same, with the subject {@code CN=commonName} while the files are named after {@code name}: two authorities with the same
   * common name are indistinguishable by name, and only the signature tells their certificates apart.
   */
  static TlsTestMaterial generateAuthority(final Path dir, final String name, final String commonName) throws Exception {
    final Path store = genKeyPair(dir, name, commonName, null, true);
    final KeyStore keyStore = load(store);
    final TlsTestMaterial material = write(dir, name, pem("CERTIFICATE", keyStore.getCertificate("s").getEncoded()), keyStore);
    return new TlsTestMaterial(material.cert, material.key, store);
  }

  /**
   * A certificate signed by {@code authority}, written as the chain (issued certificate, then the authority) and its key.
   */
  static TlsTestMaterial issue(final Path dir, final String name, final String san, final TlsTestMaterial authority) throws Exception {
    if (authority.store == null)
      throw new IllegalArgumentException(name + ": the issuer is not an authority made by generateAuthority");
    final Path store = genKeyPair(dir, name, name, san, false);
    final Path request = dir.resolve(name + ".csr");
    final Path issued = dir.resolve(name + "-issued.pem");
    keytool(dir, name + "-certreq", "-certreq", "-alias", "s", "-keystore", store.toString(), "-storepass", new String(STORE_PASSWORD),
        "-file", request.toString());
    keytool(dir, name + "-gencert", "-gencert", "-alias", "s", "-keystore", authority.store.toString(), "-storepass",
        new String(STORE_PASSWORD), "-infile", request.toString(), "-outfile", issued.toString(), "-rfc", "-validity", "2", "-ext",
        "san=" + san);
    final String chain = Files.readString(issued).strip() + "\n" + Files.readString(authority.cert);
    return write(dir, name, chain, load(store));
  }

  private static Path genKeyPair(final Path dir, final String name, final String commonName, final String san, final boolean authority)
      throws Exception {
    final Path store = dir.resolve(name + ".p12");
    final List<String> args = new ArrayList<>(
        List.of("-genkeypair", "-alias", "s", "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=" + commonName, "-validity", "2",
            "-storetype", "PKCS12", "-keystore", store.toString(), "-storepass", new String(STORE_PASSWORD)));
    if (san != null)
      args.addAll(List.of("-ext", "san=" + san));
    if (authority)
      args.addAll(List.of("-ext", "bc:c"));
    keytool(dir, name + "-genkeypair", args.toArray(new String[0]));
    return store;
  }

  private static void keytool(final Path dir, final String logName, final String... args) throws Exception {
    final List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
    command.addAll(List.of(args));
    // Output goes to a file and the timed wait comes first: reading the pipe to its end would block past the timeout on a stalled
    // keytool
    final Path log = dir.resolve(logName + "-keytool.log");
    final Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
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
  }

  private static KeyStore load(final Path store) throws Exception {
    final KeyStore keyStore = KeyStore.getInstance("PKCS12");
    try (final InputStream in = Files.newInputStream(store)) {
      keyStore.load(in, STORE_PASSWORD);
    }
    return keyStore;
  }

  private static TlsTestMaterial write(final Path dir, final String name, final String certificateChainPem, final KeyStore keyStore)
      throws Exception {
    final PrivateKey privateKey = (PrivateKey) keyStore.getKey("s", STORE_PASSWORD);
    final Path certFile = dir.resolve(name + "-cert.pem");
    final Path keyFile = dir.resolve(name + "-key.pem");
    Files.writeString(certFile, certificateChainPem);
    Files.writeString(keyFile, pem("PRIVATE KEY", privateKey.getEncoded()));
    return new TlsTestMaterial(certFile, keyFile, null);
  }

  private static String pem(final String type, final byte[] der) {
    return "-----BEGIN " + type + "-----\n" + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der)
        + "\n-----END " + type + "-----\n";
  }
}
