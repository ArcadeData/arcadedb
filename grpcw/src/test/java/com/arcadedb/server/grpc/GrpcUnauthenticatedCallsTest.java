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
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.server.grpc.GrpcUnauthenticatedCallLimit.Limits;
import com.arcadedb.server.grpc.GrpcUnauthenticatedCallLimit.Slots;
import com.arcadedb.server.network.PreAuthConnectionGate;
import com.google.protobuf.MessageLite;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.reflection.v1alpha.ServerReflectionGrpc;
import io.grpc.reflection.v1alpha.ServerReflectionRequest;
import io.grpc.xds.XdsServerBuilder;
import org.assertj.core.api.ThrowableAssert;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.assertj.core.api.Assertions.fail;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * The limits of {@link GrpcUnauthenticatedCallLimit} and {@link GrpcUnauthenticatedConnectionLimit} on a real server: the slots of
 * each group of calls, the time a request has to arrive, its size, the calls of one connection, and the connections without a known
 * user.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class GrpcUnauthenticatedCallsTest extends BaseGrpcServerTest {
  private static final String PING       = ArcadeDbAdminServiceGrpc.getPingMethod().getFullMethodName();
  private static final String QUERY      = ArcadeDbServiceGrpc.getExecuteQueryMethod().getFullMethodName();
  private static final String CHECK      = HealthGrpc.getCheckMethod().getFullMethodName();
  private static final String WATCH      = HealthGrpc.getWatchMethod().getFullMethodName();
  private static final String REFLECTION = ServerReflectionGrpc.getServerReflectionInfoMethod().getFullMethodName();
  private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
  private static final byte[] EMPTY      = new byte[0];
  private static final long   LONG       = 600_000L;
  private static final long   SHORT      = 1_500L;

  private final List<ManagedChannel> channels = new ArrayList<>();
  private       GrpcServerPlugin     plugin;

  @AfterEach
  void stopPlugin() throws InterruptedException {
    for (final ManagedChannel channel : channels)
      channel.shutdownNow();
    for (final ManagedChannel channel : channels)
      channel.awaitTermination(10, TimeUnit.SECONDS);
    if (plugin != null)
      plugin.stopService();
  }

  /** A gRPC endpoint of its own on the server of the test, with 3 slots of each kind. */
  private void startPlugin(final long requestTimeoutMs) {
    final Slots three = new Slots(3, 3, 0);
    plugin = new GrpcServerPlugin(new Limits(three, three, three, three, requestTimeoutMs));
    plugin.configure(getServer(0), getServer(0).getConfiguration());
    plugin.startService();
  }

  @Test
  void adminCallsWithoutARequestTakeOnlyTheirOwnSlots() {
    startPlugin(LONG);
    final List<HeldCall> held = hold(connect(), PING, 3);
    awaitOpen(PING, 3);

    final ManagedChannel other = connect();
    assertThat(refusal(() -> ping(other, DEFAULT_PASSWORD_FOR_TESTS))).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);

    // what an orchestrator asks, and the calls of the data plane, are answered as before
    probe(other);
    query(other);

    held.getFirst().call.cancel("the client gives up", null);
    awaitOpen(PING, 2);
    ping(other, DEFAULT_PASSWORD_FOR_TESTS);
  }

  @Test
  void theSlotsOfALostConnectionGoBack() {
    startPlugin(LONG);
    final ManagedChannel channel = connect();
    hold(channel, PING, 2);
    hold(channel, CHECK, 2);
    hold(channel, REFLECTION, 2);
    awaitOpen(PING, 2);
    awaitOpen(CHECK, 2);
    awaitOpen(REFLECTION, 2);

    channel.shutdownNow();
    awaitOpen(PING, 0);
    awaitOpen(CHECK, 0);
    awaitOpen(REFLECTION, 0);
  }

  @Test
  void aCallWhoseRequestDoesNotArriveEnds() {
    startPlugin(SHORT);
    final ManagedChannel channel = connect();
    // three of each kind, so the slots they held are needed again below
    for (final String method : List.of(PING, CHECK, REFLECTION))
      for (final HeldCall call : hold(channel, method, 3))
        assertThat(call.status().getCode()).as(method).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
    // a health method runs when the client says its request is complete, which this one never does
    final HeldCall incomplete = hold(channel, WATCH, 1).getFirst();
    incomplete.call.sendMessage(EMPTY);
    assertThat(incomplete.status().getCode()).isEqualTo(Status.Code.DEADLINE_EXCEEDED);

    awaitOpen(PING, 0);
    awaitOpen(CHECK, 0);
    awaitOpen(REFLECTION, 0);
    ping(channel, DEFAULT_PASSWORD_FOR_TESTS);
    probe(channel);
  }

  @Test
  void theCallOfAKnownUserHoldsNoSlotAndDoesNotExpire() throws Exception {
    startPlugin(SHORT);
    final HeldCall call = hold(connect(), PING, 1).getFirst();
    call.call.sendMessage(PingRequest.newBuilder().setCredentials(credentials(DEFAULT_PASSWORD_FOR_TESTS)).build().toByteArray());
    awaitOpen(PING, 0);

    // twice the time a request has to arrive
    assertThat(call.closed.completeOnTimeout(null, 2 * SHORT, TimeUnit.MILLISECONDS).get()).as("still open").isNull();
    call.call.halfClose();
    assertThat(call.message.get(30, TimeUnit.SECONDS)).isNotNull();
  }

  @Test
  void slotsGoBackWhateverTheAnswer() {
    startPlugin(LONG);
    final ManagedChannel channel = connect();
    for (int i = 0; i < 10; i++) {
      ping(channel, DEFAULT_PASSWORD_FOR_TESTS);
      assertThat(refusal(() -> ping(channel, "not-the-password"))).isEqualTo(Status.Code.UNAUTHENTICATED);
      awaitOpen(PING, 0);
      probe(channel);
      awaitOpen(CHECK, 0);
    }
  }

  @Test
  void aWatchStaysOpenAndTakesNoSlotOfAProbe() throws Exception {
    startPlugin(SHORT);
    final ManagedChannel channel = connect();
    final List<HeldCall> watches = hold(channel, WATCH, 3);
    for (final HeldCall watch : watches) {
      watch.send(HealthCheckRequest.getDefaultInstance());
      assertThat(watch.message.get(30, TimeUnit.SECONDS)).isNotNull();
    }
    awaitOpen(WATCH, 3);
    awaitOpen(CHECK, 0);
    probe(channel);

    final HeldCall refused = hold(channel, WATCH, 1).getFirst();
    refused.send(HealthCheckRequest.getDefaultInstance());
    assertThat(refused.status().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);

    assertThat(watches.getFirst().closed.completeOnTimeout(null, 2 * SHORT, TimeUnit.MILLISECONDS).get()).as("still open").isNull();
    watches.getLast().call.cancel("the client gives up", null);
    awaitOpen(WATCH, 2);
  }

  @Test
  void anInterruptedStopEndsTheOpenCalls() throws Exception {
    startPlugin(LONG);
    final HeldCall held = hold(connect(), PING, 1).getFirst();
    awaitOpen(PING, 1);
    Thread.currentThread().interrupt();
    try {
      plugin.stopService();
    } finally {
      assertThat(Thread.interrupted()).isTrue();
    }
    assertThat(held.status().getCode()).isNotEqualTo(Status.Code.OK);
  }

  @Test
  void aReflectionStreamStaysOpenOnceItAsked() throws Exception {
    startPlugin(SHORT);
    final HeldCall stream = hold(connect(), REFLECTION, 1).getFirst();
    stream.call.sendMessage(ServerReflectionRequest.newBuilder().setListServices("").build().toByteArray());
    assertThat(stream.message.get(30, TimeUnit.SECONDS)).isNotNull();

    assertThat(stream.closed.completeOnTimeout(null, 2 * SHORT, TimeUnit.MILLISECONDS).get()).as("still open").isNull();
    awaitOpen(REFLECTION, 1);
    stream.call.halfClose();
    awaitOpen(REFLECTION, 0);
  }

  /** The answer comes for what arrived, without waiting for the rest. */
  @Test
  void aLargeRequestIsRefusedWhileItArrives() throws IOException {
    startPlugin(LONG);
    try (final Socket socket = new Socket(InetAddress.getLoopbackAddress(), plugin.getPort())) {
      socket.setSoTimeout(30_000);
      final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
      final DataInputStream in = openHttp2(out, socket);
      writeFrame(out, 1, 0x4, 1, headersOf(PING));

      final ByteArrayOutputStream start = new ByteArrayOutputStream();
      final DataOutputStream message = new DataOutputStream(start);
      message.writeByte(0);
      message.writeInt(50 * 1024 * 1024);
      writeFrame(out, 0, 0, 1, start.toByteArray());
      for (int i = 0; i < 10; i++)
        writeFrame(out, 0, 0, 1, new byte[10 * 1024]);
      out.flush();

      // the headers that end the stream
      int[] frame;
      do
        frame = readFrame(in);
      while (frame[0] != 1);
      assertThat(frame[1] & 1).as("the call ended").isEqualTo(1);
    }
    awaitOpen(PING, 0);
  }

  @Test
  void oneConnectionHasOnlySoManyCallsOpen() throws Exception {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.GRPC_MAX_CONCURRENT_CALLS_PER_CONNECTION, 2);
    startPlugin(LONG);
    final ManagedChannel channel = connect();
    probe(channel);
    final List<HeldCall> watches = openWatches(channel, 2);

    // the client keeps the third one to itself, rather than have it refused
    assertThat(refusal(() -> HealthGrpc.newBlockingStub(channel).withDeadlineAfter(1, TimeUnit.SECONDS)
        .check(HealthCheckRequest.getDefaultInstance()))).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
    probe(connect());

    // The client of gRPC Java does not flush the call that takes the place of a cancelled one: it leaves when the client writes
    // something else on the connection. So a call that got stuck gives up, and the next one goes through
    watches.getFirst().call.cancel("the client gives up", null);
    Awaitility.await().atMost(30, TimeUnit.SECONDS)
        .ignoreExceptionsMatching(e -> Status.fromThrowable(e).getCode() == Status.Code.DEADLINE_EXCEEDED)
        .until(() -> HealthGrpc.newBlockingStub(channel).withDeadlineAfter(1, TimeUnit.SECONDS)
            .check(HealthCheckRequest.getDefaultInstance()) != null);
    probe(channel);
    // the other watch is still open, so it was the same connection
    assertThat(watches.getLast().closed).isNotDone();
  }

  @Test
  void aNonPositiveNumberOfCallsMeansNoLimit() throws Exception {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.GRPC_MAX_CONCURRENT_CALLS_PER_CONNECTION, 0);
    startPlugin(LONG);
    final ManagedChannel channel = connect();
    openWatches(channel, 3);
    probe(channel);
  }

  @Test
  void onlySoManyConnectionsWithoutAKnownUser() {
    limitConnectionsWithoutUser(2, LONG);
    startPlugin(LONG);
    final ManagedChannel first = connect();
    final ManagedChannel second = connect();
    // a call that is refused, and one to a method that does not exist
    assertThat(hold(first, QUERY, 1).getFirst().status().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
    assertThat(hold(second, "no.such.Service/Method", 1).getFirst().status().getCode()).isEqualTo(Status.Code.UNIMPLEMENTED);
    awaitConnectionsWithoutUser(2);

    // each way to authenticate makes room for one
    ping(first, DEFAULT_PASSWORD_FOR_TESTS);
    awaitConnectionsWithoutUser(1);
    probe(connect());
    awaitConnectionsWithoutUser(2);
    query(second);
    awaitConnectionsWithoutUser(1);
    ping(second, DEFAULT_PASSWORD_FOR_TESTS);
    awaitConnectionsWithoutUser(1);
    assertThat(gate().getDisplaced()).isZero();
    assertThat(gate().getRefused()).isZero();
  }

  @Test
  void theOldestConnectionWithoutAKnownUserIsClosedToAdmitOneMore() throws Exception {
    limitConnectionsWithoutUser(2, LONG);
    startPlugin(LONG);
    // the connections of a known user are older than any other, and stay
    final ManagedChannel known = connect();
    ping(known, DEFAULT_PASSWORD_FOR_TESTS);
    final HeldCall ofKnown = openWatches(known, 1).getFirst();

    // a call the client never ends does not hold its connection open
    final HeldCall oldest = openWatches(connect(), 1).getFirst();
    final HeldCall second = openWatches(connect(), 1).getFirst();
    awaitConnectionsWithoutUser(2);

    final ManagedChannel newcomer = connect();
    probe(newcomer);
    assertThat(oldest.status().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(second.closed).isNotDone();
    assertThat(gate().getPending()).isEqualTo(2);
    assertThat(gate().getDisplaced()).isEqualTo(1);
    assertThat(gate().getRefused()).isZero();

    // the user of the new connection becomes known, and then nobody is closed for the next one
    query(newcomer);
    awaitConnectionsWithoutUser(1);
    probe(connect());
    assertThat(second.closed).isNotDone();
    assertThat(ofKnown.closed).isNotDone();
    assertThat(gate().getDisplaced()).isEqualTo(1);
  }

  /** A client that holds one connection keeps it when another one holds more. */
  @Test
  void theConnectionsWithoutAKnownUserAreCountedByAddress() throws IOException {
    limitConnectionsWithoutUser(3, LONG);
    startPlugin(LONG);
    final InetAddress otherAddress = InetAddress.getByName("::1");
    try (final Socket single = connectTo(otherAddress)) {
      assumeThat(single).as("the server is reached at a second address of the host").isNotNull();
      awaitConnectionsWithoutUser(1);
      try (final Socket first = connectTo(LOOPBACK)) {
        awaitConnectionsWithoutUser(2);
        try (final Socket second = connectTo(LOOPBACK)) {
          awaitConnectionsWithoutUser(3);
          try (final Socket third = connectTo(LOOPBACK)) {
            awaitEnd(new DataInputStream(first.getInputStream()));
            assertThat(gate().getDisplaced()).isEqualTo(1);
            assertOpen(single);
            assertOpen(second);
            assertOpen(third);
          }
        }
      }
    }
    awaitConnectionsWithoutUser(0);
  }

  /** Many at once, so that some are closed for another one before their event loop knows them. */
  @Test
  void everySlotGoesBackAfterManyConnectionsAtOnce() throws IOException {
    limitConnectionsWithoutUser(8, LONG);
    startPlugin(LONG);
    final int count = 200;
    final List<Socket> sockets = new ArrayList<>(count);
    try {
      for (int i = 0; i < count; i++)
        sockets.add(connectTo(LOOPBACK));
      // each of the others was closed for a later one, or refused while those were still closing
      Awaitility.await().atMost(30, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(gate().getDisplaced() + gate().getRefused()).isEqualTo(count - 8));
      assertThat(gate().getPending()).isEqualTo(8);
      assertThat(gate().getDisplaced()).isPositive();
    } finally {
      for (final Socket socket : sockets)
        socket.close();
    }
    awaitConnectionsWithoutUser(0);
    // one that did not give its place back would have the address refused by now
    for (int i = 0; i < 20; i++)
      probe(connect());
    assertThat(gate().getPending()).isEqualTo(8);
  }

  /** A connection that sends nothing, or null when the server cannot be reached at {@code address}. */
  private Socket connectTo(final InetAddress address) throws IOException {
    try {
      final Socket socket = new Socket(address, plugin.getPort());
      socket.setSoTimeout(30_000);
      return socket;
    } catch (final SocketException e) {
      if (address == LOOPBACK)
        throw e;
      return null;
    }
  }

  /** The server sends its settings when a connection starts, so what is read there is not the end of it. */
  private static void assertOpen(final Socket socket) throws IOException {
    socket.setSoTimeout(200);
    try {
      int read;
      do
        read = socket.getInputStream().read();
      while (read != -1);
      fail("closed by the server");
    } catch (final SocketTimeoutException e) {
      // still open
    }
  }

  private PreAuthConnectionGate gate() {
    return plugin.getUnauthenticatedConnectionLimit().gate();
  }

  @Test
  void aClosedConnectionMakesRoom() {
    limitConnectionsWithoutUser(1, LONG);
    startPlugin(LONG);
    final ManagedChannel channel = connect();
    probe(channel);
    awaitConnectionsWithoutUser(1);
    channel.shutdownNow();
    awaitConnectionsWithoutUser(0);
    probe(connect());
  }

  @Test
  void aConnectionWithoutAKnownUserIsClosedInTime() throws IOException {
    limitConnectionsWithoutUser(10, SHORT);
    startPlugin(LONG);
    try (final Socket silent = new Socket(InetAddress.getLoopbackAddress(), plugin.getPort());
        final Socket busy = new Socket(InetAddress.getLoopbackAddress(), plugin.getPort())) {
      silent.setSoTimeout(30_000);
      busy.setSoTimeout(30_000);
      final DataOutputStream out = new DataOutputStream(busy.getOutputStream());
      final DataInputStream in = openHttp2(out, busy);
      // never ended by the client, and it ignores that the server asks it to go
      writeFrame(out, 1, 0x4, 1, headersOf(QUERY));
      writeFrame(out, 1, 0x4, 3, headersOf("no.such.Service/Method"));
      writeFrame(out, 1, 0x4, 5, headersOf(PING));
      out.flush();
      awaitConnectionsWithoutUser(2);

      awaitEnd(new DataInputStream(silent.getInputStream()));
      awaitEnd(in);
    }
    awaitConnectionsWithoutUser(0);
    assertThat(gate().getExpired()).isEqualTo(2);
  }

  @Test
  void theConnectionOfAKnownUserStaysOpen() throws Exception {
    limitConnectionsWithoutUser(10, SHORT);
    startPlugin(LONG);
    final ManagedChannel admin = connect();
    ping(admin, DEFAULT_PASSWORD_FOR_TESTS);
    final ManagedChannel data = connect();
    query(data);
    final HeldCall ofAdmin = openWatches(admin, 1).getFirst();
    final HeldCall ofData = openWatches(data, 1).getFirst();

    // a connection opened after them is closed first
    final HeldCall ofNobody = openWatches(connect(), 1).getFirst();
    assertThat(ofNobody.status().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(ofAdmin.closed).isNotDone();
    assertThat(ofData.closed).isNotDone();
  }

  /** The connection a call belongs to is found with TLS too. */
  @Test
  void theUserOfATlsConnectionIsKnown(@TempDir final Path directory) throws Exception {
    final Path certificate = directory.resolve("server.pem");
    final Path key = directory.resolve("server.key");
    writeCertificate(directory.resolve("server.p12"), certificate, key);
    final ContextConfiguration configuration = getServer(0).getConfiguration();
    configuration.setValue(GlobalConfiguration.GRPC_TLS_ENABLED, true);
    configuration.setValue(GlobalConfiguration.GRPC_TLS_CERT, certificate.toString());
    configuration.setValue(GlobalConfiguration.GRPC_TLS_KEY, key.toString());
    limitConnectionsWithoutUser(10, LONG);
    startPlugin(LONG);

    final ManagedChannel channel = NettyChannelBuilder.forAddress("localhost", plugin.getPort())
        .sslContext(GrpcSslContexts.forClient().trustManager(certificate.toFile()).build()).build();
    channels.add(channel);
    probe(channel);
    awaitConnectionsWithoutUser(1);
    ping(channel, DEFAULT_PASSWORD_FOR_TESTS);
    awaitConnectionsWithoutUser(0);
  }

  /** A self-signed certificate for localhost and its key, both as PEM. */
  private static void writeCertificate(final Path store, final Path certificate, final Path key) throws Exception {
    final Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(), "-genkeypair",
        "-alias", "s", "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=localhost", "-ext", "san=dns:localhost", "-validity", "2",
        "-storetype", "PKCS12", "-keystore", store.toString(), "-storepass", "changeit").redirectErrorStream(true)
        .redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
    assertThat(keytool.waitFor(60, TimeUnit.SECONDS)).isTrue();
    assertThat(keytool.exitValue()).isZero();

    final KeyStore keyStore = KeyStore.getInstance(store.toFile(), "changeit".toCharArray());
    writePem(certificate, "CERTIFICATE", keyStore.getCertificate("s").getEncoded());
    writePem(key, "PRIVATE KEY", keyStore.getKey("s", "changeit".toCharArray()).getEncoded());
  }

  private static void writePem(final Path file, final String type, final byte[] content) throws IOException {
    Files.writeString(file,
        "-----BEGIN " + type + "-----\n" + Base64.getMimeEncoder().encodeToString(content) + "\n-----END " + type + "-----\n");
  }

  /** The client connects again by itself, and no probe fails. */
  @Test
  void probesAreAnsweredWhenTheirConnectionIsClosed() {
    limitConnectionsWithoutUser(10, SHORT);
    startPlugin(LONG);
    final ManagedChannel channel = connect();
    Awaitility.await().atMost(60, TimeUnit.SECONDS).pollInterval(20, TimeUnit.MILLISECONDS).until(() -> {
      probe(channel);
      return gate().getExpired() >= 2;
    });
  }

  /** The xDS server is limited through the builder of its transport, which must stay the one the standard server uses. */
  @Test
  void theConnectionLimitsApplyToTheXdsServer() {
    startPlugin(LONG);
    final XdsServerBuilder xds = XdsServerBuilder.forPort(0, InsecureServerCredentials.create());
    assertThat(xds.transportBuilder()).isInstanceOfSatisfying(NettyServerBuilder.class,
        builder -> plugin.limitConnections(builder, getServer(0).getConfiguration()));
  }

  private List<HeldCall> openWatches(final ManagedChannel channel, final int count) throws Exception {
    final List<HeldCall> watches = hold(channel, WATCH, count);
    for (final HeldCall watch : watches) {
      watch.send(HealthCheckRequest.getDefaultInstance());
      assertThat(watch.message.get(30, TimeUnit.SECONDS)).isNotNull();
    }
    return watches;
  }

  private void limitConnectionsWithoutUser(final int connections, final long timeoutMs) {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.NETWORK_MAX_PREAUTH_CONNECTIONS, connections);
    getServer(0).getConfiguration().setValue(GlobalConfiguration.NETWORK_PREAUTH_TIMEOUT, timeoutMs);
  }

  private void awaitConnectionsWithoutUser(final int connections) {
    Awaitility.await().atMost(30, TimeUnit.SECONDS).pollInterval(10, TimeUnit.MILLISECONDS)
        .untilAsserted(() -> assertThat(gate().getPending()).isEqualTo(connections));
  }

  /** Reads until the server closes the connection. A read that waits longer than the timeout of the socket fails. */
  private static void awaitEnd(final DataInputStream in) throws IOException {
    try {
      while (in.read() != -1)
        ;
    } catch (final SocketException e) {
      // closed with something of the client still unread
    }
  }

  /** Opens an HTTP/2 connection and answers what the server sends on it. */
  private static DataInputStream openHttp2(final DataOutputStream out, final Socket socket) throws IOException {
    out.write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
    writeFrame(out, 4, 0, 0, EMPTY);
    // the window the server gives applies once its settings, the first frame it sends, are acknowledged
    final DataInputStream in = new DataInputStream(socket.getInputStream());
    assertThat(readFrame(in)[0]).as("the settings of the server").isEqualTo(4);
    writeFrame(out, 4, 1, 0, EMPTY);
    return in;
  }

  private static byte[] headersOf(final String method) {
    final ByteArrayOutputStream headers = new ByteArrayOutputStream();
    for (final String[] header : new String[][] { { ":method", "POST" }, { ":scheme", "http" }, { ":path", "/" + method },
        { ":authority", "localhost" }, { "content-type", "application/grpc" }, { "te", "trailers" } }) {
      // a literal header without indexing, not compressed
      headers.write(0);
      for (final String text : header) {
        headers.write(text.length());
        headers.writeBytes(text.getBytes(StandardCharsets.US_ASCII));
      }
    }
    return headers.toByteArray();
  }

  /** Reads an HTTP/2 frame and answers its type and its flags. */
  private static int[] readFrame(final DataInputStream in) throws IOException {
    final int length = in.readUnsignedShort() << 8 | in.readUnsignedByte();
    final int[] frame = { in.readUnsignedByte(), in.readUnsignedByte() };
    in.readInt();
    in.readFully(new byte[length]);
    return frame;
  }

  private static void writeFrame(final DataOutputStream out, final int type, final int flags, final int stream, final byte[] payload)
      throws IOException {
    out.writeByte(payload.length >> 16);
    out.writeShort(payload.length);
    out.writeByte(type);
    out.writeByte(flags);
    out.writeInt(stream);
    out.write(payload);
  }

  private ManagedChannel connect() {
    final ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", plugin.getPort()).usePlaintext().build();
    channels.add(channel);
    return channel;
  }

  private void awaitOpen(final String method, final int calls) {
    Awaitility.await().atMost(30, TimeUnit.SECONDS).pollInterval(10, TimeUnit.MILLISECONDS)
        .untilAsserted(() -> assertThat(plugin.getUnauthenticatedCallLimit().openCalls(method)).as(method).isEqualTo(calls));
  }

  private static DatabaseCredentials credentials(final String password) {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(password).build();
  }

  private static void ping(final ManagedChannel channel, final String password) {
    assertThat(ArcadeDbAdminServiceGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
        .ping(PingRequest.newBuilder().setCredentials(credentials(password)).build())).isNotNull();
  }

  private static void probe(final ManagedChannel channel) {
    assertThat(HealthGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
        .check(HealthCheckRequest.getDefaultInstance())).isNotNull();
    assertThat(ArcadeDbAdminServiceGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
        .health(HealthRequest.getDefaultInstance())).isNotNull();
  }

  private void query(final ManagedChannel channel) {
    assertThat(ArcadeDbServiceGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
        .withInterceptors(new GrpcTestAuthInterceptor("root", DEFAULT_PASSWORD_FOR_TESTS, getDatabaseName())).executeQuery(
            ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials(DEFAULT_PASSWORD_FOR_TESTS))
                .setLanguage("sql").setQuery("SELECT 1 AS one").build()).getResultsCount()).isEqualTo(1);
  }

  private static Status.Code refusal(final ThrowableAssert.ThrowingCallable call) {
    final StatusRuntimeException e = catchThrowableOfType(StatusRuntimeException.class, call);
    assertThat(e).as("the call is refused").isNotNull();
    return e.getStatus().getCode();
  }

  private static List<HeldCall> hold(final ManagedChannel channel, final String method, final int count) {
    final List<HeldCall> calls = new ArrayList<>(count);
    for (int i = 0; i < count; i++)
      calls.add(new HeldCall(channel, method));
    return calls;
  }

  /**
   * A call that sends its headers and then only what the test tells it to. Declared as a stream whatever the method is, because a
   * client holds the headers of a method with one request back until that request is there.
   */
  private static final class HeldCall {
    private static final MethodDescriptor.Marshaller<byte[]> BYTES = new MethodDescriptor.Marshaller<>() {
      @Override
      public InputStream stream(final byte[] value) {
        return new ByteArrayInputStream(value);
      }

      @Override
      public byte[] parse(final InputStream stream) {
        try {
          return stream.readAllBytes();
        } catch (final IOException e) {
          throw new IllegalStateException(e);
        }
      }
    };

    private final ClientCall<byte[], byte[]> call;
    private final CompletableFuture<byte[]>  message = new CompletableFuture<>();
    private final CompletableFuture<Status>  closed  = new CompletableFuture<>();

    private HeldCall(final ManagedChannel channel, final String method) {
      call = channel.newCall(MethodDescriptor.<byte[], byte[]>newBuilder(BYTES, BYTES).setFullMethodName(method)
          .setType(MethodDescriptor.MethodType.BIDI_STREAMING).build(), CallOptions.DEFAULT);
      call.start(new ClientCall.Listener<>() {
        @Override
        public void onMessage(final byte[] response) {
          message.complete(response);
        }

        @Override
        public void onClose(final Status status, final Metadata trailers) {
          closed.complete(status);
        }
      }, new Metadata());
      call.request(10);
    }

    private void send(final MessageLite request) {
      call.sendMessage(request.toByteArray());
      call.halfClose();
    }

    private Status status() {
      return closed.orTimeout(30, TimeUnit.SECONDS).join();
    }
  }
}
