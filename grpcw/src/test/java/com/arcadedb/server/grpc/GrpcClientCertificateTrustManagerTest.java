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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.X509TrustManager;
import java.net.Socket;
import java.security.cert.CertPathBuilderException;
import java.security.cert.CertPathValidatorException;
import java.security.cert.CertPathValidatorException.BasicReason;
import java.security.cert.CertificateException;
import java.security.cert.CertificateExpiredException;
import java.security.cert.CertificateNotYetValidException;
import java.security.cert.PKIXReason;
import java.security.cert.X509Certificate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * Issue #15221: a client certificate the trust manager refuses reaches the OpenSSL provider as a refusal of the certificate,
 * with an X509 error code the provider answers with a certificate alert, never as the unspecified error it answers with
 * {@code internal_error}.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class GrpcClientCertificateTrustManagerTest {

  /** The error codes are read from the provider's native library: without it the JDK provider runs, and needs no translation. */
  @BeforeEach
  void theOpenSslProviderIsAvailable() {
    assumeThat(OpenSsl.isAvailable()).as("the OpenSSL provider gRPC prefers is available on this platform").isTrue();
  }

  /** No path from the presented certificate to an authority of the bundle. */
  @Test
  void aPathThatReachesNoTrustedAuthorityIsAnUnknownIssuer() {
    final CertificateException refusal = new CertificateException("PKIX path building failed",
        new CertPathBuilderException("unable to find valid certification path to requested target"));

    assertThat(GrpcClientCertificateTrustManager.errorCode(refusal))
        .isEqualTo(CertificateVerifier.X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY);
    assertThat(GrpcClientCertificateTrustManager.errorCode(validationFailure(PKIXReason.NO_TRUST_ANCHOR)))
        .isEqualTo(CertificateVerifier.X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY);
  }

  /**
   * The refusal of the issue: an authority that bears the name of a trusted one and signs with another key. Reported as an
   * untrusted certificate, answered with {@code bad_certificate}, and not with the code of a signature failure, which the
   * provider answers with {@code decrypt_error}: not a certificate alert either.
   */
  @Test
  void aSignatureThatDoesNotVerifyIsAnUntrustedCertificate() {
    assertThat(GrpcClientCertificateTrustManager.errorCode(validationFailure(BasicReason.INVALID_SIGNATURE)))
        .isEqualTo(CertificateVerifier.X509_V_ERR_CERT_UNTRUSTED)
        .isNotEqualTo(CertificateVerifier.X509_V_ERR_CERT_SIGNATURE_FAILURE);
  }

  /** The three reasons the provider already recognized keep their codes, as an exception and as the reason of a validation. */
  @Test
  void anExpiredANotYetValidAndARevokedCertificateKeepTheirCodes() {
    assertThat(GrpcClientCertificateTrustManager.errorCode(new CertificateExpiredException("expired")))
        .isEqualTo(CertificateVerifier.X509_V_ERR_CERT_HAS_EXPIRED);
    assertThat(GrpcClientCertificateTrustManager.errorCode(validationFailure(BasicReason.EXPIRED)))
        .isEqualTo(CertificateVerifier.X509_V_ERR_CERT_HAS_EXPIRED);
    assertThat(GrpcClientCertificateTrustManager.errorCode(new CertificateNotYetValidException("not yet valid")))
        .isEqualTo(CertificateVerifier.X509_V_ERR_CERT_NOT_YET_VALID);
    assertThat(GrpcClientCertificateTrustManager.errorCode(validationFailure(BasicReason.NOT_YET_VALID)))
        .isEqualTo(CertificateVerifier.X509_V_ERR_CERT_NOT_YET_VALID);
    assertThat(GrpcClientCertificateTrustManager.errorCode(validationFailure(BasicReason.REVOKED)))
        .isEqualTo(CertificateVerifier.X509_V_ERR_CERT_REVOKED);
  }

  /** A refusal that names no reason is still a refusal of the certificate: never the code answered with internal_error. */
  @Test
  void aRefusalWithoutAKnownReasonIsStillACertificateError() {
    for (final CertificateException refusal : new CertificateException[] { new CertificateException("refused"),
        new CertificateException(), validationFailure(BasicReason.UNSPECIFIED), validationFailure(PKIXReason.NOT_CA_CERT) }) {
      final int code = GrpcClientCertificateTrustManager.errorCode(refusal);
      assertThat(code).as(refusal.toString()).isEqualTo(CertificateVerifier.X509_V_ERR_CERT_UNTRUSTED);
      assertThat(code).as(refusal.toString()).isNotEqualTo(CertificateVerifier.X509_V_ERR_UNSPECIFIED);
    }
  }

  /** A chain of causes that loops ends: the search is bounded. */
  @Test
  void aCycleOfCausesEnds() {
    final CertificateException outer = new CertificateException("outer");
    final RuntimeException inner = new RuntimeException("inner", outer);
    outer.initCause(inner);

    assertThat(GrpcClientCertificateTrustManager.errorCode(outer)).isEqualTo(CertificateVerifier.X509_V_ERR_CERT_UNTRUSTED);
  }

  @Test
  void theRefusalCarriesTheCodeAndKeepsTheOriginalAsItsCause() {
    final CertificateException refusal = validationFailure(BasicReason.REVOKED);

    final CertificateException translated = GrpcClientCertificateTrustManager.asCertificateRefusal(refusal);

    assertThat(translated).isInstanceOf(OpenSslCertificateException.class).hasCause(refusal).hasMessage(refusal.getMessage());
    assertThat(((OpenSslCertificateException) translated).errorCode()).isEqualTo(CertificateVerifier.X509_V_ERR_CERT_REVOKED);
  }

  @Test
  void aRefusalThatAlreadyCarriesACodeIsLeftAsItIs() {
    final OpenSslCertificateException refusal = new OpenSslCertificateException("revoked", CertificateVerifier.X509_V_ERR_CERT_REVOKED);

    assertThat(GrpcClientCertificateTrustManager.asCertificateRefusal(refusal)).isSameAs(refusal);
  }

  /** The wrapper translates what its delegate throws on every client check, and only that: an accepted chain passes. */
  @Test
  void everyClientCheckTranslatesTheRefusalOfTheDelegate() throws Exception {
    final CertificateException refusal = new CertificateException("PKIX path building failed", new CertPathBuilderException("no path"));
    final GrpcClientCertificateTrustManager refusing = new GrpcClientCertificateTrustManager(new FixedAnswer(refusal));
    final X509Certificate[] chain = new X509Certificate[0];

    assertUnknownIssuer(() -> refusing.checkClientTrusted(chain, "RSA"), refusal);
    assertUnknownIssuer(() -> refusing.checkClientTrusted(chain, "RSA", (Socket) null), refusal);
    assertUnknownIssuer(() -> refusing.checkClientTrusted(chain, "RSA", (SSLEngine) null), refusal);

    final GrpcClientCertificateTrustManager accepting = new GrpcClientCertificateTrustManager(new FixedAnswer(null));
    assertThatCode(() -> {
      accepting.checkClientTrusted(chain, "RSA");
      accepting.checkClientTrusted(chain, "RSA", (Socket) null);
      accepting.checkClientTrusted(chain, "RSA", (SSLEngine) null);
    }).doesNotThrowAnyException();
  }

  private static void assertUnknownIssuer(final ThrowingCheck check, final CertificateException refusal) {
    assertThatThrownBy(check::run).isInstanceOf(OpenSslCertificateException.class).hasCause(refusal)
        .extracting(e -> ((OpenSslCertificateException) e).errorCode())
        .isEqualTo(CertificateVerifier.X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY);
  }

  /** What the JDK's trust manager throws for a failed validation: its own exception around the validator's, which has the reason. */
  private static CertificateException validationFailure(final CertPathValidatorException.Reason reason) {
    return new CertificateException("PKIX path validation failed",
        new CertPathValidatorException("validation failed", null, null, -1, reason));
  }

  @FunctionalInterface
  private interface ThrowingCheck {
    void run() throws Exception;
  }

  /** A plain (not extended) trust manager that refuses every chain with {@code refusal}, or accepts every chain when it is null. */
  private record FixedAnswer(CertificateException refusal) implements X509TrustManager {
    @Override
    public void checkClientTrusted(final X509Certificate[] chain, final String authType) throws CertificateException {
      if (refusal != null)
        throw refusal;
    }

    @Override
    public void checkServerTrusted(final X509Certificate[] chain, final String authType) throws CertificateException {
      if (refusal != null)
        throw refusal;
    }

    @Override
    public X509Certificate[] getAcceptedIssuers() {
      return new X509Certificate[0];
    }
  }
}
