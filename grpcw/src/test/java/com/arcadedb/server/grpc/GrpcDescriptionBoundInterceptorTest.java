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
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import io.grpc.ForwardingServerBuilder;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

// Regression: #13440
/**
 * Issue #13440: a status built outside {@link GrpcErrorMapper} carried a description as long as the name the client sent,
 * and the client refused the trailers instead of reading the error. The bound is applied where every status reaches the
 * wire, so what is checked here is the bound itself and that nothing the plugin registers runs outside it.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class GrpcDescriptionBoundInterceptorTest {
  @TempDir
  Path tempDir;

  @Test
  void aLongDescriptionIsCutAndTheRestOfTheStatusIsKept() {
    final IllegalStateException cause = new IllegalStateException("the cause");
    final Status status = Status.NOT_FOUND.withDescription("Database not found: " + "x".repeat(100_000)).withCause(cause);

    final Status bounded = GrpcDescriptionBoundInterceptor.bound(status);

    assertThat(bounded.getCode()).isEqualTo(Status.Code.NOT_FOUND);
    assertThat(bounded.getCause()).isSameAs(cause);
    assertThat(bounded.getDescription()).startsWith("Database not found: xxx").endsWith("... (truncated)");
    assertThat(bounded.getDescription().length()).isLessThanOrEqualTo(GrpcErrorMapper.MAX_ENCODED_DESCRIPTION);
  }

  @Test
  void aStatusThatFitsIsPassedOnAsItIs() {
    final Status described = Status.INVALID_ARGUMENT.withDescription("Missing transaction id");

    assertThat(GrpcDescriptionBoundInterceptor.bound(described)).isSameAs(described);
    // No description at all: every successful call
    assertThat(GrpcDescriptionBoundInterceptor.bound(Status.OK)).isSameAs(Status.OK);
  }

  /**
   * gRPC runs interceptors in the reverse order of their registration, so only the one registered LAST sees what every
   * other closes a call with. An interceptor registered after it would answer with a description nothing bounds.
   */
  @Test
  void theBoundIsTheLastInterceptorThePluginRegisters() {
    final ContextConfiguration config = new ContextConfiguration();
    final ArcadeDBServer server = TestServerHelper.unstartedServer(tempDir, config);
    final GrpcServerPlugin plugin = new GrpcServerPlugin();
    plugin.configure(server, config);

    final RecordingServerBuilder builder = new RecordingServerBuilder(NettyServerBuilder.forPort(0));
    try {
      plugin.configureServer(builder, config);

      assertThat(builder.registered).as("the scan still reaches GrpcServerPlugin.configureServer's interceptors")
          .hasSizeGreaterThan(1)
          .hasAtLeastOneElementOfType(GrpcLoggingInterceptor.class);
      assertThat(builder.registered.get(builder.registered.size() - 1))
          .as("GrpcDescriptionBoundInterceptor must be registered last, outside every other interceptor")
          .isInstanceOf(GrpcDescriptionBoundInterceptor.class);
    } finally {
      plugin.stopService();
    }
  }

  /** A real builder that remembers the interceptors it was given, in the order it was given them. */
  private static final class RecordingServerBuilder extends ForwardingServerBuilder<RecordingServerBuilder> {
    private final ServerBuilder<?>        delegate;
    private final List<ServerInterceptor> registered = new ArrayList<>();

    private RecordingServerBuilder(final ServerBuilder<?> delegate) {
      this.delegate = delegate;
    }

    @Override
    protected ServerBuilder<?> delegate() {
      return delegate;
    }

    @Override
    public RecordingServerBuilder intercept(final ServerInterceptor interceptor) {
      registered.add(interceptor);
      return super.intercept(interceptor);
    }
  }
}
