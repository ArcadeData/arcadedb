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

import io.grpc.ForwardingServerCallListener;
import io.grpc.KnownLength;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import io.grpc.ServiceDescriptor;
import io.grpc.Status;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;

/**
 * Limits the size a request is decoded to, for the health service, the reflection service and the administrative service. A
 * request of those services is a few names and credentials, so the server-wide {@code arcadedb.grpc.maxMessageSize} (100 MB by
 * default, there for the bulk calls of the data-plane service, which keeps it) is far more than they need. The limit is on the
 * decoded size, whatever the encoding on the wire.
 * <p>
 * It has two parts, which go together. {@link #limit(ServerServiceDefinition, int)} gives every method of a service a request
 * marshaller, the one place that sees a request before it is parsed, which stops reading as soon as the limit is crossed. A
 * marshaller cannot answer the call, and an exception thrown from it is turned by gRPC into {@code UNKNOWN} with a stack trace in
 * the log, so it returns a request of its own that no client can send instead, and {@link #interceptor()} answers the call
 * {@code RESOURCE_EXHAUSTED} when it is handed that request, before any other interceptor or the method sees it. The interceptor
 * is added after the authentication one, so that it runs before it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class GrpcRequestSizeLimit {
  /** The largest decoded request of the services limited by {@link #limit(ServerServiceDefinition, int)}, in bytes. */
  static final int MAX_REQUEST_BYTES = 1024 * 1024;

  /**
   * A field no message declares, the largest number a field can have. Parsed by the request marshaller, it makes a request that is
   * an object of its own, which a parser never hands out twice and never shares with the default instance of its type.
   */
  private static final byte[] REFUSAL = { (byte) 0xF8, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x0F, 0x01 };

  private GrpcRequestSizeLimit() {
  }

  /**
   * Returns the same service, with every method refusing a request that decodes to more than {@code maxBytes}. The service
   * name, the descriptor reflection reads, the methods and their handlers are the original ones, so the interceptors and the
   * clients see no difference. The refusal is answered by {@link #interceptor()}.
   */
  static ServerServiceDefinition limit(final ServerServiceDefinition service, final int maxBytes) {
    final ServiceDescriptor original = service.getServiceDescriptor();
    final ServiceDescriptor.Builder descriptor = ServiceDescriptor.newBuilder(original.getName())
        .setSchemaDescriptor(original.getSchemaDescriptor());

    // The definition is validated against the descriptor by instance, so the limited method descriptors are built first
    final ServerMethodDefinition<?, ?>[] limited = new ServerMethodDefinition<?, ?>[service.getMethods().size()];
    int i = 0;
    for (final ServerMethodDefinition<?, ?> method : service.getMethods()) {
      limited[i] = limit(method, maxBytes);
      descriptor.addMethod(limited[i].getMethodDescriptor());
      i++;
    }

    final ServerServiceDefinition.Builder builder = ServerServiceDefinition.builder(descriptor.build());
    for (final ServerMethodDefinition<?, ?> method : limited)
      builder.addMethod(method);
    return builder.build();
  }

  /**
   * The interceptor that answers a request refused by {@link #limit(ServerServiceDefinition, int)}. It must run before the
   * authentication interceptor and the method, so it is added after them. A call of a method that is not limited passes through.
   */
  static ServerInterceptor interceptor() {
    return new RefusalInterceptor();
  }

  /** Whether {@code request}, parsed for {@code method}, is the request its marshaller returns for one over the limit. */
  static boolean isRefusal(final MethodDescriptor<?, ?> method, final Object request) {
    return method.getRequestMarshaller() instanceof final LimitedMarshaller<?> limited && limited.refusal == request;
  }

  private static <ReqT, RespT> ServerMethodDefinition<ReqT, RespT> limit(final ServerMethodDefinition<ReqT, RespT> method,
      final int maxBytes) {
    final MethodDescriptor<ReqT, RespT> descriptor = method.getMethodDescriptor();
    final MethodDescriptor<ReqT, RespT> limited = descriptor.toBuilder(
        new LimitedMarshaller<>(descriptor.getRequestMarshaller(), maxBytes), descriptor.getResponseMarshaller()).build();
    return ServerMethodDefinition.create(limited, method.getServerCallHandler());
  }

  /** The marshaller of a request, which returns {@link #refusal} for a request that decodes to more than the limit. */
  private static final class LimitedMarshaller<T> implements MethodDescriptor.Marshaller<T> {
    private final MethodDescriptor.Marshaller<T> delegate;
    private final int                            maxBytes;
    private final T                              refusal;

    private LimitedMarshaller(final MethodDescriptor.Marshaller<T> delegate, final int maxBytes) {
      this.delegate = delegate;
      this.maxBytes = maxBytes;
      this.refusal = delegate.parse(new ByteArrayInputStream(REFUSAL));
    }

    @Override
    public InputStream stream(final T value) {
      return delegate.stream(value);
    }

    @Override
    public T parse(final InputStream stream) {
      // An uncompressed request knows its length, which also keeps the parser on its direct path: nothing is read to refuse it
      if (stream instanceof KnownLength known) {
        try {
          if (known.available() > maxBytes)
            return refusal;
        } catch (final IOException e) {
          throw Status.INTERNAL.withDescription("The request could not be read").withCause(e).asRuntimeException();
        }
        return delegate.parse(stream);
      }

      // A compressed one does not: its length is known once it is decoded, and decoding stops where the limit is crossed
      try {
        return delegate.parse(new LimitedInputStream(stream, maxBytes));
      } catch (final RequestTooLarge e) {
        return refusal;
      }
    }
  }

  /** Counts what is read and refuses to go past the limit. */
  private static final class LimitedInputStream extends FilterInputStream {
    private final int maxBytes;
    private       int count;

    private LimitedInputStream(final InputStream in, final int maxBytes) {
      super(in);
      this.maxBytes = maxBytes;
    }

    @Override
    public int read() throws IOException {
      final int b = in.read();
      if (b >= 0)
        charge(1);
      return b;
    }

    @Override
    public int read(final byte[] b, final int off, final int len) throws IOException {
      final int read = in.read(b, off, len);
      if (read > 0)
        charge(read);
      return read;
    }

    @Override
    public long skip(final long n) throws IOException {
      final long skipped = in.skip(n);
      if (skipped > 0)
        charge(skipped);
      return skipped;
    }

    /** Never more than what the limit still allows, so a parser does not size a buffer from what the stream could still give. */
    @Override
    public int available() throws IOException {
      return Math.min(in.available(), maxBytes - count);
    }

    @Override
    public boolean markSupported() {
      return false;
    }

    private void charge(final long bytes) {
      // long: a stream that returns Integer.MAX_VALUE bytes twice does not wrap into the limit
      final long total = (long) count + bytes;
      if (total > maxBytes)
        throw new RequestTooLarge();
      count = (int) total;
    }
  }

  /** Thrown inside the parser to stop reading, and never past the marshaller. */
  private static final class RequestTooLarge extends RuntimeException {
    private RequestTooLarge() {
      super(null, null, false, false);
    }
  }

  private static final class RefusalInterceptor implements ServerInterceptor {
    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(final ServerCall<ReqT, RespT> call, final Metadata headers,
        final ServerCallHandler<ReqT, RespT> next) {
      final MethodDescriptor<ReqT, RespT> method = call.getMethodDescriptor();
      if (!(method.getRequestMarshaller() instanceof final LimitedMarshaller<ReqT> limited))
        return next.startCall(call, headers);

      return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(next.startCall(call, headers)) {
        private boolean refused = false;

        @Override
        public void onMessage(final ReqT message) {
          if (refused)
            return;
          if (message == limited.refusal) {
            refused = true;
            call.close(Status.RESOURCE_EXHAUSTED.withDescription("The request exceeds the maximum size of " + limited.maxBytes
                + " bytes for this method"), new Metadata());
            return;
          }
          super.onMessage(message);
        }

        @Override
        public void onHalfClose() {
          if (refused)
            return;
          super.onHalfClose();
        }
      };
    }
  }
}
