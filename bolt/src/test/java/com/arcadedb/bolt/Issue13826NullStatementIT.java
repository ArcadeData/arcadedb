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
package com.arcadedb.bolt;

import com.arcadedb.bolt.message.BoltMessage;
import com.arcadedb.bolt.packstream.PackStreamWriter;
import com.arcadedb.schema.Type;

import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13826: a RUN without a statement was run as a query with a null statement, so the server answered
 * {@code Neo.DatabaseError.General.UnknownError} with the text of a Java NullPointerException
 * ("Cannot invoke \"String.trim()\" because \"query\" is null") and left the connection dead: the next request of the
 * client was never answered. Neo4j 5.26 refuses the request with
 * {@code Neo.ClientError.Request.Invalid} ("Illegal value for field \"statement\": Unexpected type: Expected STRING but
 * got NONE") and keeps the connection usable.
 */
class Issue13826NullStatementIT extends BaseBoltServerTest {

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    com.arcadedb.GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @org.junit.jupiter.api.AfterEach
  @Override
  public void endTest() {
    com.arcadedb.GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void aRunWithoutAStatementIsRefusedAndTheConnectionGoesOn() throws Exception {
    try (Socket socket = new Socket("localhost", getServerBoltPort())) {
      final OutputStream rawOut = socket.getOutputStream();

      final ByteBuffer handshake = ByteBuffer.allocate(20);
      handshake.put((byte) 0x60).put((byte) 0x60).put((byte) 0xB0).put((byte) 0x17);
      handshake.putInt(0x00020404);
      handshake.putInt(0x00000004);
      handshake.putInt(0x00000003);
      handshake.putInt(0x00000000);
      handshake.flip();
      rawOut.write(handshake.array());
      rawOut.flush();

      final DataInputStream rawIn = new DataInputStream(socket.getInputStream());
      final byte[] negotiatedVersion = new byte[4];
      rawIn.readFully(negotiatedVersion);

      final BoltChunkedOutput chunkedOut = new BoltChunkedOutput(rawOut);
      final BoltChunkedInput chunkedIn = new BoltChunkedInput(socket.getInputStream());

      final PackStreamWriter hello = new PackStreamWriter();
      hello.writeStructureHeader(BoltMessage.HELLO, 1);
      hello.writeMap(Map.of("user_agent", "issue13826/1.0", "scheme", "basic",
          "principal", "root", "credentials", DEFAULT_PASSWORD_FOR_TESTS));
      chunkedOut.writeMessage(hello.toByteArray());
      assertThat(chunkedIn.readMessage()[1]).as("HELLO must succeed").isEqualTo(BoltMessage.SUCCESS);

      // A RUN without a statement
      final PackStreamWriter run = new PackStreamWriter();
      run.writeStructureHeader(BoltMessage.RUN, 3);
      run.writeNull();
      run.writeMap(Map.of());
      run.writeMap(Map.of());
      chunkedOut.writeMessage(run.toByteArray());

      final byte[] failure = chunkedIn.readMessage();
      assertThat(failure[1]).as("a RUN without a statement must be refused").isEqualTo(BoltMessage.FAILURE);
      final String failureText = new String(failure, java.nio.charset.StandardCharsets.UTF_8);
      assertThat(failureText).contains("Neo.ClientError.Request.Invalid");
      assertThat(failureText).doesNotContain("NullPointerException");
      assertThat(failureText).doesNotContain("\"query\" is null");

      // The connection stays usable: the next request is answered
      final PackStreamWriter next = new PackStreamWriter();
      next.writeStructureHeader(BoltMessage.RUN, 3);
      next.writeString("RETURN 1 AS x");
      next.writeMap(Map.of());
      next.writeMap(Map.of());
      chunkedOut.writeMessage(next.toByteArray());

      final byte[] success = chunkedIn.readMessage();
      assertThat(success[1]).as("the connection must go on after the refusal").isEqualTo(BoltMessage.SUCCESS);
    }
  }
}
