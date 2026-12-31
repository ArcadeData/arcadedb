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

import com.arcadedb.log.LogManager;
import io.grpc.ForwardingServerCall;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;

import java.util.Set;
import java.util.logging.Level;

/**
 * Logging interceptor for gRPC requests with compression detection. Every text that comes with a call is written as
 * {@link GrpcLogText} shows it, and the failures of the health and reflection services are written at FINE.
 */
class GrpcLoggingInterceptor implements ServerInterceptor {

  private static final Metadata.Key<String> GRPC_ENCODING_KEY        =
      Metadata.Key.of("grpc-encoding", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> GRPC_ACCEPT_ENCODING_KEY =
      Metadata.Key.of("grpc-accept-encoding", Metadata.ASCII_STRING_MARSHALLER);

  /**
   * The calls on the security document, whose failures are recorded by method and code alone: their descriptions repeat the
   * request's mode, the user, group, token and database names of a refused document, and the reason of an incomplete import,
   * which the control plane has logged already (issue #15716).
   */
  private static final Set<String> UNDESCRIBED_METHODS = Set.of(
      ArcadeDbAdminServiceGrpc.getExportSecurityMethod().getFullMethodName(),
      ArcadeDbAdminServiceGrpc.getImportSecurityMethod().getFullMethodName());

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      ServerCall<ReqT, RespT> call,
      Metadata headers,
      ServerCallHandler<ReqT, RespT> next) {

    String methodName = call.getMethodDescriptor().getFullMethodName();
    long startTime = System.currentTimeMillis();

    // Check if client sent compressed request
    String requestEncoding = headers.get(GRPC_ENCODING_KEY);
    String acceptEncoding = headers.get(GRPC_ACCEPT_ENCODING_KEY);
    boolean requestCompressed = requestEncoding != null && !"identity".equals(requestEncoding);
    boolean clientAcceptsCompression = acceptEncoding != null && acceptEncoding.contains("gzip");

    // The header as the log records show it
    final String shownRequestEncoding = requestCompressed ? GrpcLogText.clean(requestEncoding) : "none";

    LogManager.instance().log(this, Level.FINE, "gRPC call started: %s (request compression: %s, client accepts: %s)",
        methodName,
        shownRequestEncoding,
        clientAcceptsCompression ? GrpcLogText.clean(acceptEncoding) : "none");

    ServerCall<ReqT, RespT> wrappedCall = new ForwardingServerCall.SimpleForwardingServerCall<ReqT, RespT>(call) {
      private String responseCompression = "none";

      @Override
      public void sendHeaders(Metadata headers) {
        // Check if we're sending compressed response
        String encoding = headers.get(GRPC_ENCODING_KEY);
        if (encoding != null && !"identity".equals(encoding)) {
          responseCompression = encoding;
        }
        super.sendHeaders(headers);
      }

      @Override
      public void close(Status status, Metadata trailers) {
        long duration = System.currentTimeMillis() - startTime;

        // Add compression info to trailers for client visibility
        trailers.put(Metadata.Key.of("x-grpc-compression-used", Metadata.ASCII_STRING_MARSHALLER),
            responseCompression);
        trailers.put(Metadata.Key.of("x-grpc-request-compressed", Metadata.ASCII_STRING_MARSHALLER),
            String.valueOf(requestCompressed));

        if (status.isOk()) {
          LogManager.instance().log(GrpcLoggingInterceptor.this, Level.FINE,
              "gRPC call completed: %s (%sms, req-compression: %s, resp-compression: %s)",
              methodName, duration,
              shownRequestEncoding,
              responseCompression);
        } else
          logFailure(methodName, status, duration);
        super.close(status, trailers);
      }
    };

    return next.startCall(wrappedCall, headers);
  }

  private void logFailure(final String methodName, final Status status, final long duration) {
    // A health probe or a reflection lookup that ends in an error is not an event of the server
    final Level level = GrpcAuthInterceptor.isHealthOrReflection(methodName) ? Level.FINE : Level.WARNING;
    if (!LogManager.instance().isLoggable(this, level))
      return;

    if (UNDESCRIBED_METHODS.contains(methodName))
      LogManager.instance().log(this, level, "gRPC call failed: %s - code=%s (%sms)", null, methodName, status.getCode(),
          duration);
    else
      // The parts of the status one by one, rather than its toString(), so each text goes through GrpcLogText
      LogManager.instance().log(this, level, "gRPC call failed: %s - code=%s, description=%s (%sms)",
          GrpcLogText.forLog(status.getCause()), methodName, status.getCode(), GrpcLogText.clean(status.getDescription()),
          duration);
  }
}
