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
import com.arcadedb.query.RunningQuery;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoCredential;
import com.mongodb.MongoException;
import com.mongodb.ServerAddress;
import org.bson.BsonBinaryReader;
import org.bson.BsonBinaryWriter;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;
import org.bson.types.Binary;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A long aggregation over the MongoDB protocol stops on a terminate and when its client goes away, and watching the client does
 * not lose what a client sends while the command runs.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MongoAggregateTerminationTest extends BaseMongoServerTest {
  private static final String COLLECTION = "Looping";

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("MongoDB:com.arcadedb.mongo.MongoDBProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  @Timeout(120)
  void aTerminateStopsALoop() {
    try (final MongoClient client = client(0)) {
      createCollection(client);
      final CompletableFuture<Object> running = CompletableFuture.supplyAsync(() -> aggregate(client, loops(20_000)));

      await().atMost(30, TimeUnit.SECONDS).until(() -> getServer(0).getRunningQueries().size() == 1);
      final RunningQuery query = getServer(0).getRunningQueries().getRunning().getFirst();
      query.terminate("root");

      assertThatThrownBy(running::join).hasCauseInstanceOf(MongoException.class)
          .satisfies(e -> assertThat(((MongoException) e.getCause()).getCode()).isEqualTo(11601));
      assertThat(query.getOutcome()).isEqualTo(RunningQuery.Outcome.TERMINATED);
    }
  }

  @Test
  @Timeout(120)
  void aClientThatGoesAwayStopsItsLoop() {
    try (final MongoClient setUp = client(0)) {
      createCollection(setUp);
    }
    // gives up on its answer, and closes its connection, long before the loop is over
    try (final MongoClient client = client(2_000)) {
      assertThatThrownBy(() -> aggregate(client, loops(20_000))).isInstanceOf(MongoException.class);
      await().atMost(30, TimeUnit.SECONDS).until(() -> getServer(0).getRunningQueries().size() == 0);
    }
  }

  @Test
  @Timeout(120)
  void whatAClientSendsWhileACommandRunsIsAnsweredAfterIt() throws IOException {
    try (final MongoClient client = client(0)) {
      createCollection(client);
    }
    try (final Socket socket = new Socket("localhost", getServerMongoPort())) {
      socket.setSoTimeout(60_000);
      final OutputStream out = socket.getOutputStream();
      final DataInputStream in = new DataInputStream(socket.getInputStream());

      final byte[] credentials = ("\0root\0" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8);
      out.write(message(1, new Document("saslStart", 1).append("mechanism", "PLAIN").append("payload", new Binary(credentials))
          .append("$db", getDatabaseName())));
      assertThat(reply(in).get("ok")).isEqualTo(1.0);

      // long enough for the socket to be looked at while it runs, with the next command already in it
      out.write(message(2, new Document("aggregate", COLLECTION).append("pipeline", loops(3_000)).append("cursor", new Document())
          .append("$db", getDatabaseName())));
      out.flush();
      // sent once the command runs: in one write with it, the two would be read together before it starts
      await().atMost(30, TimeUnit.SECONDS).pollInterval(10, TimeUnit.MILLISECONDS)
          .until(() -> getServer(0).getRunningQueries().size() == 1);
      out.write(message(3, new Document("ping", 1).append("$db", getDatabaseName())));
      out.flush();

      final Document r1 = reply(in);
      assertThat(r1.get("ok")).as(r1.toJson()).isEqualTo(1.0);
      assertThat(reply(in).get("ok")).isEqualTo(1.0);
      out.write(message(4, new Document("ping", 1).append("$db", getDatabaseName())));
      assertThat(reply(in).get("ok")).isEqualTo(1.0);
    }
  }

  private MongoClient client(final int readTimeout) {
    return new MongoClient(new ServerAddress("localhost", getServerMongoPort()),
        MongoCredential.createPlainCredential("root", getDatabaseName(), DEFAULT_PASSWORD_FOR_TESTS.toCharArray()),
        MongoClientOptions.builder().serverSelectionTimeout(5000).socketTimeout(readTimeout).build());
  }

  private void createCollection(final MongoClient client) {
    getDatabase(0);
    client.getDatabase(getDatabaseName()).createCollection(COLLECTION);
    client.getDatabase(getDatabaseName()).getCollection(COLLECTION).insertOne(new Document("name", "one"));
  }

  private Object aggregate(final MongoClient client, final List<Document> pipeline) {
    return client.getDatabase(getDatabaseName()).getCollection(COLLECTION).aggregate(pipeline).first();
  }

  /** Two nested loops of {@code size} elements each: their work grows with the square of it, what they hold does not. */
  private static List<Document> loops(final int size) {
    return List.of(Document.parse("{$addFields: {r: {$range: [0, " + size + "]}}}"),
        Document.parse("{$project: {x: {$size: {$map: {input: '$r', as: 'a', in: {$size: {$map: {input: '$r', as: 'b', in: 1}}}}}}}}"));
  }

  private static byte[] message(final int requestId, final Document command) {
    final BasicOutputBuffer body = new BasicOutputBuffer();
    new DocumentCodec().encode(new BsonBinaryWriter(body), command, EncoderContext.builder().build());
    final byte[] document = body.toByteArray();
    // header, flag bits and one body section
    final ByteBuffer message = ByteBuffer.allocate(16 + 4 + 1 + document.length).order(ByteOrder.LITTLE_ENDIAN);
    message.putInt(message.capacity()).putInt(requestId).putInt(0).putInt(2013).putInt(0).put((byte) 0).put(document);
    return message.array();
  }

  private static Document reply(final DataInputStream in) throws IOException {
    final byte[] header = in.readNBytes(16);
    final byte[] rest = in.readNBytes(ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN).getInt() - 16);
    return new DocumentCodec().decode(new BsonBinaryReader(ByteBuffer.wrap(rest, 5, rest.length - 5).slice()),
        DecoderContext.builder().build());
  }
}
