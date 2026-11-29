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

import io.grpc.ForwardingServerCall;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;

/**
 * Bounds the description of every status a call is closed with to what a client's metadata limit lets through (issue
 * #13440).
 * <p>
 * The description travels as the {@code grpc-message} trailer, and a client refuses trailers over its limit (8 KB by default
 * in grpc-java) with a transport failure, so the caller of a refusal that names a 100,000 character type sees
 * {@code RESOURCE_EXHAUSTED} or {@code INTERNAL} instead of the {@code NOT_FOUND} it was answered with.
 * {@link GrpcErrorMapper} bounds what it maps (issue #12567), but a status is built in many other places: a handler that
 * names the database or the measurement it refuses, an interceptor that closes the call itself, a progress stream that
 * reports what the operation failed with. Bounding each of them where it is written only holds until the next one is
 * written, so the bound is applied here, where every one of them reaches the wire.
 * <p>
 * It must stay the LAST interceptor {@link GrpcServerPlugin} registers: gRPC runs interceptors in the reverse order of
 * their registration, so the last one wraps every other and sees the status whichever of them, or the handler, closed the
 * call with.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class GrpcDescriptionBoundInterceptor implements ServerInterceptor {

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(final ServerCall<ReqT, RespT> call, final Metadata headers,
      final ServerCallHandler<ReqT, RespT> next) {
    return next.startCall(new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
      @Override
      public void close(final Status status, final Metadata trailers) {
        super.close(bound(status), trailers);
      }
    }, headers);
  }

  /** The status with its description cut to the metadata budget, or the same instance when it already fits. */
  static Status bound(final Status status) {
    final String description = status.getDescription();
    if (description == null)
      // Every successful call
      return status;

    final String bounded = GrpcErrorMapper.boundDescription(description);
    // boundDescription hands back the same instance when nothing was cut, which equals() answers without reading the text
    return description.equals(bounded) ? status : status.withDescription(bounded);
  }
}
