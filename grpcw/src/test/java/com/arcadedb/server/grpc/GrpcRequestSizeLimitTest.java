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
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import io.grpc.KnownLength;
import io.grpc.Server;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.reflection.v1alpha.ServerReflectionGrpc;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link GrpcRequestSizeLimit}: the limit on the size a request is decoded to, and the census of the methods that must have it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GrpcRequestSizeLimitTest {
  private static final int LIMIT = 4096;

  private static ServerServiceDefinition adminDefinition() {
    return new ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceImplBase() {
    }.bindService();
  }

  private static ServerMethodDefinition<?, ?> methodOf(final ServerServiceDefinition service, final String fullMethodName) {
    for (final ServerMethodDefinition<?, ?> method : service.getMethods())
      if (method.getMethodDescriptor().getFullMethodName().equals(fullMethodName))
        return method;
    throw new AssertionError("The service has no method " + fullMethodName);
  }

  private static ServerMethodDefinition<?, ?> getDatabaseInfo(final int limit) {
    return methodOf(GrpcRequestSizeLimit.limit(adminDefinition(), limit), ArcadeDbAdminServiceGrpc.getGetDatabaseInfoMethod().getFullMethodName());
  }

  /** A request of exactly {@code size} bytes that every message accepts: a field the message does not know, which the parser keeps. */
  private static byte[] requestOfSize(final int size) throws IOException {
    // the tag of field 1000 takes two bytes, then the length of the value, then the value
    final int tagSize = CodedOutputStream.computeTagSize(1000);
    int valueSize = size - tagSize;
    while (tagSize + CodedOutputStream.computeUInt32SizeNoTag(valueSize) + valueSize > size)
      valueSize--;

    final ByteArrayOutputStream bytes = new ByteArrayOutputStream(size);
    final CodedOutputStream out = CodedOutputStream.newInstance(bytes);
    out.writeByteArray(1000, new byte[valueSize]);
    out.flush();
    assertThat(bytes.size()).as("the size of the request the test built").isEqualTo(size);
    return bytes.toByteArray();
  }

  /** Whether the marshaller of the method answers {@code request} with the request that stands for a refusal. */
  private static boolean isRefused(final ServerMethodDefinition<?, ?> method, final InputStream request) {
    return GrpcRequestSizeLimit.isRefusal(method.getMethodDescriptor(), method.getMethodDescriptor().parseRequest(request));
  }

  @Test
  void theLimitedServiceIsTheSameServiceWithTheSameMethods() {
    final ServerServiceDefinition original = adminDefinition();
    final ServerServiceDefinition limited = GrpcRequestSizeLimit.limit(original, LIMIT);

    assertThat(original.getMethods()).as("the service has methods to compare").isNotEmpty();
    assertThat(limited.getServiceDescriptor().getName()).isEqualTo(original.getServiceDescriptor().getName());
    // what reflection reads the service's files from
    assertThat(limited.getServiceDescriptor().getSchemaDescriptor()).isNotNull()
        .isSameAs(original.getServiceDescriptor().getSchemaDescriptor());
    assertThat(limited.getMethods()).hasSameSizeAs(original.getMethods());

    for (final ServerMethodDefinition<?, ?> method : original.getMethods()) {
      final ServerMethodDefinition<?, ?> copy = methodOf(limited, method.getMethodDescriptor().getFullMethodName());
      assertThat(copy.getServerCallHandler()).isSameAs(method.getServerCallHandler());
      assertThat(copy.getMethodDescriptor().getType()).isEqualTo(method.getMethodDescriptor().getType());
      assertThat(copy.getMethodDescriptor().getSchemaDescriptor()).isSameAs(method.getMethodDescriptor().getSchemaDescriptor());
      assertThat(copy.getMethodDescriptor().getResponseMarshaller()).isSameAs(method.getMethodDescriptor().getResponseMarshaller());
    }
  }

  @Test
  void aRequestWithinTheLimitIsParsedWhateverTheStream() {
    final ServerMethodDefinition<?, ?> method = getDatabaseInfo(LIMIT);
    final GetDatabaseInfoRequest expected = GetDatabaseInfoRequest.newBuilder().setName("a-database").build();
    final byte[] request = expected.toByteArray();

    // a plain stream, which is counted, and one that knows its length, which is not
    assertThat(method.getMethodDescriptor().parseRequest(new ByteArrayInputStream(request))).isEqualTo(expected);
    assertThat(method.getMethodDescriptor().parseRequest(new KnownLengthStream(request))).isEqualTo(expected);
  }

  @Test
  void anEmptyRequestIsNotTheRefusal() {
    final ServerMethodDefinition<?, ?> method = getDatabaseInfo(LIMIT);

    assertThat(isRefused(method, new ByteArrayInputStream(new byte[0]))).isFalse();
    assertThat(isRefused(method, new KnownLengthStream(new byte[0]))).isFalse();
  }

  @Test
  void aRequestAtTheLimitIsParsedAndOneOverIsRefused() throws IOException {
    final ServerMethodDefinition<?, ?> method = getDatabaseInfo(LIMIT);

    assertThat(isRefused(method, new ByteArrayInputStream(requestOfSize(LIMIT)))).as("at the limit").isFalse();
    assertThat(isRefused(method, new ByteArrayInputStream(requestOfSize(LIMIT + 1)))).as("one over").isTrue();
    assertThat(isRefused(method, new KnownLengthStream(requestOfSize(LIMIT)))).as("at the limit, length known").isFalse();
    assertThat(isRefused(method, new KnownLengthStream(requestOfSize(LIMIT + 1)))).as("one over, length known").isTrue();
  }

  @Test
  void aRequestOfKnownLengthOverTheLimitIsRefusedWithoutReadingIt() {
    final ServerMethodDefinition<?, ?> method = getDatabaseInfo(LIMIT);
    final KnownLengthStream stream = new KnownLengthStream(new byte[LIMIT + 1]);

    assertThat(isRefused(method, stream)).isTrue();
    assertThat(stream.readBytes).as("nothing was read to refuse it").isZero();
  }

  @Test
  void aRequestThatDeclaresMoreThanTheLimitIsNotReadPastTheLimit() throws IOException {
    final ServerMethodDefinition<?, ?> method = getDatabaseInfo(LIMIT);
    // a field that declares 100 MB, followed by a stream that never ends and says it has plenty to give
    final EndlessStream stream = new EndlessStream(100 * 1024 * 1024);

    assertThat(isRefused(method, stream)).isTrue();
    assertThat(stream.served.get()).as("what was read from the stream").isLessThan(LIMIT + 64 * 1024);
    // the parser does not size a buffer by what the field declares or the stream claims to have left
    assertThat(stream.largestRead).as("the largest read asked of the stream").isLessThan(64 * 1024);
  }

  @Test
  void aRequestOfOneMegabyteIsParsedAndOneByteMoreIsRefused() throws IOException {
    final ServerMethodDefinition<?, ?> method = getDatabaseInfo(GrpcRequestSizeLimit.MAX_REQUEST_BYTES);

    assertThat(GrpcRequestSizeLimit.MAX_REQUEST_BYTES).isEqualTo(1024 * 1024);
    assertThat(isRefused(method, new ByteArrayInputStream(requestOfSize(GrpcRequestSizeLimit.MAX_REQUEST_BYTES)))).isFalse();
    assertThat(isRefused(method, new ByteArrayInputStream(requestOfSize(GrpcRequestSizeLimit.MAX_REQUEST_BYTES + 1)))).isTrue();
  }

  /**
   * Census. The authority is what the authentication interceptor treats apart: the health and reflection methods, and every method
   * of the administrative service, which reads its credentials from the request. Every method the plugin registers that is one of
   * them must limit its request, and the census reads the registered services, so a method added to one of those services is
   * covered, or this test is red.
   */
  @Test
  void everyMethodDecodedBeforeTheCallerIsKnownLimitsItsRequest(@TempDir final Path tempDir) throws Exception {
    final ContextConfiguration config = new ContextConfiguration();
    final ArcadeDBServer arcadeServer = TestServerHelper.unstartedServer(tempDir, config);
    final GrpcServerPlugin plugin = new GrpcServerPlugin();
    plugin.configure(arcadeServer, config);

    final NettyServerBuilder builder = NettyServerBuilder.forPort(0);
    plugin.configureServer(builder, config);
    final Server server = builder.build();
    try {
      final byte[] oversized = requestOfSize(GrpcRequestSizeLimit.MAX_REQUEST_BYTES + 1);
      final Set<String> services = new HashSet<>();
      final List<String> unlimited = new ArrayList<>();
      int checked = 0;
      for (final ServerServiceDefinition service : server.getServices()) {
        services.add(service.getServiceDescriptor().getName());
        for (final ServerMethodDefinition<?, ?> method : service.getMethods()) {
          final String name = method.getMethodDescriptor().getFullMethodName();
          if (!GrpcAuthInterceptor.isHealthOrReflection(name) && !name.startsWith(ArcadeDbAdminServiceGrpc.SERVICE_NAME + "/"))
            continue;
          checked++;
          if (!isRefused(method, new ByteArrayInputStream(oversized)))
            unlimited.add(name);
          assertThat(isRefused(method, new ByteArrayInputStream(new byte[0]))).as("an empty request to %s is not the refusal", name)
              .isFalse();
        }
      }

      assertThat(services).as("the census still reaches the services the plugin registers")
          .contains(ArcadeDbAdminServiceGrpc.SERVICE_NAME, ArcadeDbServiceGrpc.SERVICE_NAME, HealthGrpc.SERVICE_NAME,
              ServerReflectionGrpc.SERVICE_NAME);
      assertThat(checked).as("the census still reaches every method of the administrative, health and reflection services")
          .isEqualTo(ArcadeDbAdminServiceGrpc.getServiceDescriptor().getMethods().size()
              + HealthGrpc.getServiceDescriptor().getMethods().size() + ServerReflectionGrpc.getServiceDescriptor().getMethods().size());
      assertThat(unlimited).as("methods of the health, reflection and administrative services that do not limit their request")
          .isEmpty();

      // The control: the probe tells a limited method from an unlimited one. The data-plane methods keep the server-wide limit,
      // so the same request is parsed by them
      int control = 0;
      for (final ServerServiceDefinition service : server.getServices())
        if (service.getServiceDescriptor().getName().equals(ArcadeDbServiceGrpc.SERVICE_NAME))
          for (final ServerMethodDefinition<?, ?> method : service.getMethods()) {
            control++;
            assertThat(isRefused(method, new ByteArrayInputStream(oversized))).as("the control, %s",
                method.getMethodDescriptor().getFullMethodName()).isFalse();
          }
      assertThat(control).as("the control still reaches the data-plane methods").isEqualTo(ArcadeDbServiceGrpc.getServiceDescriptor().getMethods().size());
    } finally {
      server.shutdownNow();
      plugin.stopService();
    }
  }

  /** A stream that knows its length, as the one of an uncompressed request does; counts what is read from it. */
  private static final class KnownLengthStream extends ByteArrayInputStream implements KnownLength {
    int readBytes;

    private KnownLengthStream(final byte[] bytes) {
      super(bytes);
    }

    @Override
    public synchronized int read(final byte[] b, final int off, final int len) {
      final int read = super.read(b, off, len);
      if (read > 0)
        readBytes += read;
      return read;
    }

    @Override
    public synchronized int read() {
      final int b = super.read();
      if (b >= 0)
        readBytes++;
      return b;
    }
  }

  /** The start of a request that declares a field of {@code declared} bytes, then zeros for ever. */
  private static final class EndlessStream extends InputStream {
    private final byte[]     prefix;
    private       int        position;
    final         AtomicLong served = new AtomicLong();
    volatile      int        largestRead;

    private EndlessStream(final int declared) throws IOException {
      final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      final CodedOutputStream out = CodedOutputStream.newInstance(bytes);
      out.writeTag(1000, WireFormat.WIRETYPE_LENGTH_DELIMITED);
      out.writeUInt32NoTag(declared);
      out.flush();
      prefix = bytes.toByteArray();
    }

    @Override
    public int read() {
      served.incrementAndGet();
      return position < prefix.length ? prefix[position++] : 0;
    }

    @Override
    public int read(final byte[] b, final int off, final int len) {
      largestRead = Math.max(largestRead, len);
      for (int i = 0; i < len; i++)
        b[off + i] = position < prefix.length ? prefix[position++] : 0;
      served.addAndGet(len);
      return len;
    }

    @Override
    public int available() {
      return Integer.MAX_VALUE;
    }
  }
}
