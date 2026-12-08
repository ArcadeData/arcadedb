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

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * TLS settings of a {@link RemoteGrpcServer} channel (issue #14401). Without it a TLS channel trusts only the JVM default trust
 * store and presents no client certificate.
 * <p>
 * All files are PEM. The private key of a client certificate is PKCS#8, not the PKCS#1 "RSA" PEM form. The files are read when the
 * channel is built, so a change to them is picked up by the next {@link RemoteGrpcServer#start()}.
 */
public final class GrpcClientTls {
  private final Path   trustCertificate;
  private final Path   clientCertificate;
  private final Path   clientPrivateKey;
  private final String authority;

  private GrpcClientTls(final Builder builder) {
    this.trustCertificate = builder.trustCertificate;
    this.clientCertificate = builder.clientCertificate;
    this.clientPrivateKey = builder.clientPrivateKey;
    this.authority = builder.authority;
  }

  public static Builder builder() {
    return new Builder();
  }

  /**
   * @return the PEM file of the certificates the server's certificate must chain to, or null for the JVM default trust store
   */
  public Path getTrustCertificate() {
    return trustCertificate;
  }

  /**
   * @return the PEM file of the certificate chain presented to the server, or null when no client certificate is presented
   */
  public Path getClientCertificate() {
    return clientCertificate;
  }

  /**
   * @return the PEM file (PKCS#8) of the private key of {@link #getClientCertificate()}, or null
   */
  public Path getClientPrivateKey() {
    return clientPrivateKey;
  }

  /**
   * @return the name the server's certificate is checked against instead of the host dialed, or null to check the host
   */
  public String getAuthority() {
    return authority;
  }

  public static final class Builder {
    private Path   trustCertificate;
    private Path   clientCertificate;
    private Path   clientPrivateKey;
    private String authority;

    private Builder() {
    }

    /**
     * Trusts the certificates in this PEM file instead of the JVM default trust store: the CA of a private PKI, or the self-signed
     * certificate of the server.
     */
    public Builder trustCertificate(final Path pemFile) {
      this.trustCertificate = requireReadable(pemFile, "trust certificate");
      return this;
    }

    /**
     * Presents this certificate chain to the server (mutual TLS).
     *
     * @param certificateChain PEM file of the certificate chain
     * @param privateKey       PEM file of its PKCS#8 private key
     */
    public Builder clientCertificate(final Path certificateChain, final Path privateKey) {
      // Both checked before either is kept: a refused pair leaves the builder as it was, never half-assigned
      final Path chain = requireReadable(certificateChain, "client certificate");
      final Path key = requireReadable(privateKey, "client private key");
      this.clientCertificate = chain;
      this.clientPrivateKey = key;
      return this;
    }

    /**
     * Checks the server's certificate against this name, not the host dialed. For a server reached through an address its
     * certificate does not name, such as an IP or a load balancer.
     */
    public Builder authority(final String authority) {
      if (authority == null || authority.isBlank())
        throw new IllegalArgumentException("The TLS authority cannot be blank");
      this.authority = authority.trim();
      return this;
    }

    public GrpcClientTls build() {
      return new GrpcClientTls(this);
    }

    private static Path requireReadable(final Path file, final String what) {
      if (file == null || !Files.isReadable(file) || !Files.isRegularFile(file))
        throw new IllegalArgumentException("The " + what + " file is missing or not readable: " + file);
      return file;
    }
  }
}
