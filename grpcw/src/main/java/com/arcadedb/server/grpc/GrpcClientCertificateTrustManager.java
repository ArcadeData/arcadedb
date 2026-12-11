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

import io.grpc.netty.shaded.io.netty.handler.ssl.OpenSsl;
import io.grpc.netty.shaded.io.netty.handler.ssl.OpenSslCertificateException;
import io.grpc.netty.shaded.io.netty.internal.tcnative.CertificateVerifier;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertPathBuilderException;
import java.security.cert.CertPathValidatorException;
import java.security.cert.CertPathValidatorException.BasicReason;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateExpiredException;
import java.security.cert.CertificateFactory;
import java.security.cert.CertificateNotYetValidException;
import java.security.cert.CertificateRevokedException;
import java.security.cert.PKIXReason;
import java.security.cert.X509Certificate;

/**
 * The trust manager the gRPC endpoint verifies client certificates with (mutual TLS): the platform's own path validation
 * against the {@code grpc.tls.trustCertificate} bundle, with every refusal reported to the TLS provider as a refusal of the
 * CERTIFICATE (issue #15221).
 * <p>
 * gRPC prefers the OpenSSL (BoringSSL) provider, whose verifier turns the exception of the trust manager into an X509 error
 * code and that code into the TLS alert the client receives. It recognizes only an expired, a not yet valid and a revoked
 * certificate: everything else, the unknown issuer and the failed signature check included, became
 * {@code X509_V_ERR_UNSPECIFIED}, which is answered with the alert {@code internal_error}. That alert says "the server
 * broke", so a client could not tell the permanent refusal of its certificate from a server fault, and repeated the call.
 * <p>
 * Nothing about the verification changes: the same certificates are accepted and refused, by the same validator. Only the
 * exception of a refusal is replaced by an {@link OpenSslCertificateException} that carries the error code, with the
 * original as its cause. On the JDK provider, which names the certificate in its alerts by itself, the exception is left
 * as it is.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class GrpcClientCertificateTrustManager extends X509ExtendedTrustManager {
  /** How deep a chain of causes is searched for the reason of a refusal: the JDK nests three, and a cycle must end. */
  private static final int MAX_CAUSE_DEPTH = 16;

  private final X509TrustManager         delegate;
  /** {@link #delegate} when it also verifies with the connection at hand, as every JDK trust manager does, or null. */
  private final X509ExtendedTrustManager extendedDelegate;

  GrpcClientCertificateTrustManager(final X509TrustManager delegate) {
    this.delegate = delegate;
    this.extendedDelegate = delegate instanceof X509ExtendedTrustManager extended ? extended : null;
  }

  /**
   * The trust manager for the PEM bundle of authorities in {@code trustCertificate}, built the way the TLS provider builds
   * one from the same file: a key store holding every certificate of the bundle, and the platform's default validator on it.
   */
  static GrpcClientCertificateTrustManager forBundle(final File trustCertificate) throws IOException, GeneralSecurityException {
    final KeyStore authorities = KeyStore.getInstance(KeyStore.getDefaultType());
    authorities.load(null, null);
    try (final InputStream in = new FileInputStream(trustCertificate)) {
      int i = 0;
      for (final Certificate certificate : CertificateFactory.getInstance("X.509").generateCertificates(in))
        authorities.setCertificateEntry(Integer.toString(++i), certificate);
    }

    final TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    factory.init(authorities);
    for (final TrustManager manager : factory.getTrustManagers())
      if (manager instanceof X509TrustManager x509)
        return new GrpcClientCertificateTrustManager(x509);
    throw new GeneralSecurityException(
        "The platform's trust manager factory (" + factory.getAlgorithm() + ") provides no X.509 trust manager");
  }

  @Override
  public void checkClientTrusted(final X509Certificate[] chain, final String authType) throws CertificateException {
    try {
      delegate.checkClientTrusted(chain, authType);
    } catch (final CertificateException e) {
      throw asCertificateRefusal(e);
    }
  }

  @Override
  public void checkClientTrusted(final X509Certificate[] chain, final String authType, final Socket socket)
      throws CertificateException {
    try {
      if (extendedDelegate != null)
        extendedDelegate.checkClientTrusted(chain, authType, socket);
      else
        delegate.checkClientTrusted(chain, authType);
    } catch (final CertificateException e) {
      throw asCertificateRefusal(e);
    }
  }

  @Override
  public void checkClientTrusted(final X509Certificate[] chain, final String authType, final SSLEngine engine)
      throws CertificateException {
    try {
      if (extendedDelegate != null)
        extendedDelegate.checkClientTrusted(chain, authType, engine);
      else
        delegate.checkClientTrusted(chain, authType);
    } catch (final CertificateException e) {
      throw asCertificateRefusal(e);
    }
  }

  // The endpoint is a server: it verifies no server certificate. Delegated as they are, so the manager stays a complete one.

  @Override
  public void checkServerTrusted(final X509Certificate[] chain, final String authType) throws CertificateException {
    delegate.checkServerTrusted(chain, authType);
  }

  @Override
  public void checkServerTrusted(final X509Certificate[] chain, final String authType, final Socket socket)
      throws CertificateException {
    if (extendedDelegate != null)
      extendedDelegate.checkServerTrusted(chain, authType, socket);
    else
      delegate.checkServerTrusted(chain, authType);
  }

  @Override
  public void checkServerTrusted(final X509Certificate[] chain, final String authType, final SSLEngine engine)
      throws CertificateException {
    if (extendedDelegate != null)
      extendedDelegate.checkServerTrusted(chain, authType, engine);
    else
      delegate.checkServerTrusted(chain, authType);
  }

  /** The authorities of the bundle: what the certificate request of the handshake names to the client. */
  @Override
  public X509Certificate[] getAcceptedIssuers() {
    return delegate.getAcceptedIssuers();
  }

  /**
   * The refusal {@code e} as the OpenSSL provider must receive it to answer with a certificate alert: an
   * {@link OpenSslCertificateException} carrying {@link #errorCode the X509 error code} of the reason, with {@code e} as its
   * cause. Returns {@code e} itself when it already carries a code, and when the provider is not available: the error codes
   * live in its native library, and the JDK provider that runs in its place needs none.
   */
  static CertificateException asCertificateRefusal(final CertificateException e) {
    if (e instanceof OpenSslCertificateException || !OpenSsl.isAvailable())
      return e;
    return new OpenSslCertificateException(e.getMessage(), e, errorCode(e));
  }

  /**
   * The X509 error code that says why {@code e} refused a certificate, read from the outermost cause that names a reason.
   * An expired, a not yet valid and a revoked certificate keep the codes the provider already gave them, and a path that
   * reaches no authority of the bundle is an unknown issuer. Any other refusal is an untrusted certificate, which the
   * provider answers with {@code bad_certificate}: still a refusal of the certificate, never an unspecified error, because
   * the validator ran and said no.
   * <p>
   * A signature that does not verify, the refusal of a certificate from an authority that only bears the name of a trusted
   * one, is deliberately among those: its own code, {@code X509_V_ERR_CERT_SIGNATURE_FAILURE}, is answered with
   * {@code decrypt_error}, the alert of any failed cryptographic operation of the handshake, and RFC 8446 gives a
   * certificate whose signature does not verify the alert {@code bad_certificate}.
   */
  static int errorCode(final CertificateException e) {
    Throwable t = e;
    for (int depth = 0; t != null && depth < MAX_CAUSE_DEPTH; depth++, t = t.getCause()) {
      if (t instanceof CertificateExpiredException)
        return CertificateVerifier.X509_V_ERR_CERT_HAS_EXPIRED;
      if (t instanceof CertificateNotYetValidException)
        return CertificateVerifier.X509_V_ERR_CERT_NOT_YET_VALID;
      if (t instanceof CertificateRevokedException)
        return CertificateVerifier.X509_V_ERR_CERT_REVOKED;
      if (t instanceof CertPathBuilderException)
        return CertificateVerifier.X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY;
      if (t instanceof CertPathValidatorException validation) {
        final CertPathValidatorException.Reason reason = validation.getReason();
        if (reason == BasicReason.EXPIRED)
          return CertificateVerifier.X509_V_ERR_CERT_HAS_EXPIRED;
        if (reason == BasicReason.NOT_YET_VALID)
          return CertificateVerifier.X509_V_ERR_CERT_NOT_YET_VALID;
        if (reason == BasicReason.REVOKED)
          return CertificateVerifier.X509_V_ERR_CERT_REVOKED;
        if (reason == PKIXReason.NO_TRUST_ANCHOR)
          return CertificateVerifier.X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY;
      }
    }
    return CertificateVerifier.X509_V_ERR_CERT_UNTRUSTED;
  }
}
