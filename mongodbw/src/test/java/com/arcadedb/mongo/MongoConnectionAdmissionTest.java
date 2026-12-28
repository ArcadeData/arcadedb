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
package com.arcadedb.mongo;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.server.network.PreAuthConnectionGate;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.wire.message.MessageHeader;
import de.bwaldvogel.mongo.wire.message.MongoMessage;
import io.netty.channel.embedded.EmbeddedChannel;
import org.bson.BsonBinary;
import org.bson.BsonBinaryWriter;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The connections of the MongoDB listener that have not authenticated are bounded in number and in time, as the ones of the
 * other wire protocols are, and the ones a driver monitors the server with, which never log in, stay open for as long as they
 * send requests.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MongoConnectionAdmissionTest extends BaseMongoServerTest {
  private static final int  OP_MSG          = 2013;
  private static final int  MAX_CONNECTIONS = 4;
  private static final long DEADLINE_MS     = 3_000;

  private final List<Socket> sockets = new ArrayList<>();

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("MongoDB:com.arcadedb.mongo.MongoDBProtocolPlugin");
    GlobalConfiguration.NETWORK_PREAUTH_TIMEOUT.setValue(DEADLINE_MS);
    GlobalConfiguration.NETWORK_MAX_PREAUTH_CONNECTIONS.setValue(MAX_CONNECTIONS);
  }

  @AfterEach
  @Override
  public void endTest() {
    try {
      for (final Socket socket : sockets)
        socket.close();
    } catch (final IOException e) {
      // the server closed it first
    } finally {
      GlobalConfiguration.SERVER_PLUGINS.setValue("");
      GlobalConfiguration.NETWORK_PREAUTH_TIMEOUT.reset();
      GlobalConfiguration.NETWORK_MAX_PREAUTH_CONNECTIONS.reset();
      super.endTest();
    }
  }

  @Test
  void aConnectionWithoutACompleteRequestIsClosedAtTheDeadline() throws Exception {
    final Socket silent = connect();
    final Socket partial = connect();
    final byte[] request = ping();
    partial.getOutputStream().write(request, 0, request.length - 1);

    assertThat(closedByServer(silent)).as("nothing was sent").isTrue();
    assertThat(closedByServer(partial)).as("a request was started and not finished").isTrue();
  }

  @Test
  @Tag("slow")
  void aConnectionThatSendsRequestsWithoutALoginOutlivesTheDeadline() throws Exception {
    final Socket monitor = connect();
    assertAnswered(monitor);

    Thread.sleep(DEADLINE_MS + 3_000);

    assertAnswered(monitor);
  }

  @Test
  @Tag("slow")
  void anAuthenticatedConnectionOutlivesTheDeadline() throws Exception {
    final Socket socket = connect();
    login(socket);

    Thread.sleep(DEADLINE_MS + 3_000);

    assertAnswered(socket);
  }

  @Test
  void theOldestUnauthenticatedConnectionIsClosedToAdmitOneMore() throws Exception {
    final Socket oldest = connect();
    // the connections are given their permits by different threads: one at a time, so that their order is known
    awaitPending(1);
    for (int i = 2; i <= MAX_CONNECTIONS; i++) {
      connect();
      awaitPending(i);
    }

    try (final MongoClient client = new MongoClient(new ServerAddress("localhost", getServerMongoPort()),
        MongoCredential.createPlainCredential("root", getDatabaseName(), DEFAULT_PASSWORD_FOR_TESTS.toCharArray()),
        MongoClientOptions.builder().serverSelectionTimeout(20_000).build())) {
      assertThat(client.getDatabase(getDatabaseName()).runCommand(new org.bson.Document("ping", 1)).getDouble("ok")).isEqualTo(1.0);
    }
    assertThat(closedByServer(oldest)).isTrue();
    assertThat(plugin().getNewConnections().getDisplaced()).isPositive();
  }

  @Test
  void theConnectionsThatSentARequestAreCountedApart() throws Exception {
    final Socket monitor = connect();
    assertAnswered(monitor);

    final List<Socket> silent = new ArrayList<>();
    for (int i = 0; i < MAX_CONNECTIONS * 3; i++) {
      silent.add(connect());
      if (i < MAX_CONNECTIONS)
        awaitPending(i + 1);
      else
        // one at a time: a client whose closed connections have not ended yet would be refused
        assertThat(closedByServer(silent.get(i - MAX_CONNECTIONS))).isTrue();
    }
    assertAnswered(monitor);

    // and up to the same maximum
    for (int i = 0; i < MAX_CONNECTIONS; i++)
      assertAnswered(connect());
    assertThat(closedByServer(monitor)).as("the oldest of them").isTrue();
  }

  @Test
  void authenticatedConnectionsAreNotCounted() throws Exception {
    final List<Socket> authenticated = new ArrayList<>();
    for (int i = 0; i < MAX_CONNECTIONS * 3; i++) {
      final Socket socket = connect();
      login(socket);
      authenticated.add(socket);
    }
    for (final Socket socket : authenticated)
      assertAnswered(socket);
  }

  @Test
  void anIdleConnectionWithoutALoginIsClosed() throws Exception {
    final PreAuthConnectionGate newConnections = new PreAuthConnectionGate("TEST", 1, 60_000);
    final PreAuthConnectionGate idleConnections = new PreAuthConnectionGate("TEST idle", 1, 1_000, true);
    final EmbeddedChannel channel = new EmbeddedChannel(new MongoConnectionAdmission(newConnections, idleConnections));
    assertThat(newConnections.getPending()).isEqualTo(1);

    channel.writeInbound(new MongoMessage(channel, new MessageHeader(1, 0), new Document("ping", 1)));
    assertThat((Object) channel.readInbound()).as("the request goes on to the library").isNotNull();
    assertThat(newConnections.getPending()).isZero();
    assertThat(idleConnections.getPending()).isEqualTo(1);

    // a hang detector, not a latency bound: the reaper ticks every second
    final long giveUpAt = System.currentTimeMillis() + 30_000;
    while (channel.isOpen() && System.currentTimeMillis() < giveUpAt) {
      Thread.sleep(50);
      channel.runPendingTasks();
    }
    assertThat(channel.isOpen()).isFalse();
    assertThat(idleConnections.getExpired()).isEqualTo(1);
    assertThat(idleConnections.getPending()).isZero();
  }

  @Test
  void aLoginTakesTheHandlerOffTheConnection() {
    final PreAuthConnectionGate newConnections = new PreAuthConnectionGate("TEST", 1);
    final PreAuthConnectionGate idleConnections = new PreAuthConnectionGate("TEST idle", 1);
    final EmbeddedChannel channel = new EmbeddedChannel(new MongoConnectionAdmission(newConnections, idleConnections));

    MongoConnectionAdmission.authenticated(channel);
    MongoConnectionAdmission.authenticated(channel);

    assertThat(channel.pipeline().get(MongoConnectionAdmission.class)).isNull();
    assertThat(newConnections.getPending()).isZero();
    channel.close();
    assertThat(newConnections.getPending()).isZero();
  }

  private MongoDBProtocolPlugin plugin() {
    return (MongoDBProtocolPlugin) getServer(0).getPlugins().stream().filter(p -> p instanceof MongoDBProtocolPlugin).findFirst()
        .orElseThrow();
  }

  private void awaitPending(final int expected) throws InterruptedException {
    final PreAuthConnectionGate gate = plugin().getNewConnections();
    final long giveUpAt = System.currentTimeMillis() + 30_000;
    while (gate.getPending() < expected && System.currentTimeMillis() < giveUpAt)
      Thread.sleep(5);
    assertThat(gate.getPending()).isEqualTo(expected);
  }

  private Socket connect() throws IOException {
    final Socket socket = new Socket("localhost", getServerMongoPort());
    socket.setSoTimeout(20_000);
    sockets.add(socket);
    return socket;
  }

  private static boolean closedByServer(final Socket socket) throws IOException {
    try {
      return socket.getInputStream().read() == -1;
    } catch (final SocketTimeoutException e) {
      return false;
    } catch (final SocketException e) {
      return true;
    }
  }

  private static byte[] ping() {
    return message(new BsonDocument("ping", new BsonInt32(1)).append("$db", new BsonString("admin")));
  }

  private static void assertAnswered(final Socket socket) throws IOException {
    assertThat(exchange(socket, ping())).as("the reply to a ping").contains("ok");
  }

  private static void login(final Socket socket) throws IOException {
    final byte[] payload = ("\0root\0" + DEFAULT_PASSWORD_FOR_TESTS).getBytes();
    final String reply = exchange(socket, message(
        new BsonDocument("saslStart", new BsonInt32(1)).append("mechanism", new BsonString("PLAIN")).append("payload", new BsonBinary(payload))
            .append("$db", new BsonString("admin"))));
    assertThat(reply).contains("conversationId");
  }

  /** Sends a message and answers the bytes of the reply as text: enough to look a field name up. */
  private static String exchange(final Socket socket, final byte[] message) throws IOException {
    socket.getOutputStream().write(message);
    socket.getOutputStream().flush();
    final DataInputStream in = new DataInputStream(socket.getInputStream());
    final byte[] reply = new byte[Integer.reverseBytes(in.readInt()) - Integer.BYTES];
    in.readFully(reply);
    return new String(reply, StandardCharsets.ISO_8859_1);
  }

  private static byte[] message(final BsonDocument command) {
    final BasicOutputBuffer body = new BasicOutputBuffer();
    new BsonDocumentCodec().encode(new BsonBinaryWriter(body), command, EncoderContext.builder().build());
    final byte[] document = body.toByteArray();
    final int length = 4 * Integer.BYTES + Integer.BYTES + 1 + document.length;
    final ByteBuffer frame = ByteBuffer.allocate(length).order(ByteOrder.LITTLE_ENDIAN);
    frame.putInt(length).putInt(1).putInt(0).putInt(OP_MSG).putInt(0).put((byte) 0).put(document);
    return frame.array();
  }
}
