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
package com.arcadedb.e2e;

import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static com.arcadedb.e2e.FineGrainedAcl.denyRecordsWhere;
import static com.arcadedb.e2e.FineGrainedAcl.typeEntry;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The change stream of {@code /ws} sends a subscriber the changes of the records its group may read, judged on what is stored and at
 * the time of the change: a group edited while the subscription is open applies to the next change on the same connection, with no
 * reconnect. A subscriber whose group hides a record is never sent it, nor the property a mask hides from it.
 * <p>
 * Every case ends on a marker record the member may read, so that "nothing arrived" is read after the stream went past the changes
 * that were not to arrive, not after a timeout.
 */
class FineGrainedAccessControlStreamIT extends ArcadeContainerTemplate {
  private static final String DATABASE = "fgacstream";
  private static final String GROUP    = "fgacStreamAnalyst";
  private static final String USER     = "fgac-stream-analyst";
  private static final String PASSWORD = "fgacStreamPassword1";

  private static FineGrainedAcl acl;

  private final List<Subscriber> open = new ArrayList<>();

  @BeforeAll
  static void createRestrictedMember() {
    acl = new FineGrainedAcl(ARCADE.getHost(), ARCADE.getMappedPort(2480));
    acl.createDatabase(DATABASE);
    acl.rootCommand(DATABASE, "sqlscript", """
        CREATE DOCUMENT TYPE Msg;
        CREATE PROPERTY Msg.name STRING;
        CREATE PROPERTY Msg.secret BOOLEAN;
        CREATE PROPERTY Msg.tier STRING;
        CREATE PROPERTY Msg.ssn STRING;
        """);
    acl.saveGroup(DATABASE, GROUP, types(false));
    acl.createUser(USER, PASSWORD, DATABASE, GROUP);
  }

  @AfterAll
  static void dropRestrictedMember() {
    if (acl == null)
      return;
    acl.dropUser(USER);
    acl.deleteGroup(DATABASE, GROUP);
    acl.dropDatabase(DATABASE);
  }

  @AfterEach
  void closeSubscribers() {
    open.forEach(Subscriber::close);
    open.clear();
    acl.saveGroup(DATABASE, GROUP, types(false));
  }

  /** {@code Msg} hides {@code secret = true} and the property {@code ssn}; with {@code alsoGold} it hides {@code tier = 'gold'} too. */
  private static JSONObject types(final boolean alsoGold) {
    final JSONObject msg = typeEntry(denyRecordsWhere("secret", "=", true), FineGrainedAcl.denyProperties("readProperty", "ssn"));
    if (alsoGold)
      msg.getJSONArray("privileges").put(denyRecordsWhere("tier", "=", "gold"));
    return new JSONObject().put("Msg", msg);
  }

  private Subscriber subscribe(final String user, final String password) throws Exception {
    final Subscriber subscriber = new Subscriber(ARCADE.getHost(), ARCADE.getMappedPort(2480), user, password);
    open.add(subscriber);
    final JSONObject answer = new JSONObject(subscriber.request(
        new JSONObject().put("action", "subscribe").put("database", DATABASE).put("type", "Msg").toString()));
    assertThat(answer.getString("result", "")).as(answer.toString()).isEqualTo("ok");
    return subscriber;
  }

  private static void insert(final String name, final boolean secret, final String tier) {
    acl.rootCommand(DATABASE, "sql",
        "INSERT INTO Msg SET name = '" + name + "', secret = " + secret + ", tier = '" + tier + "', ssn = 'ssn-" + name + "'");
  }

  /** The names of the {@code create} changes up to and including {@code marker}, which the stream carries in order. */
  private static List<String> namesUntil(final Subscriber subscriber, final String marker) throws Exception {
    final List<String> names = new ArrayList<>();
    for (int i = 0; i < 50; i++) {
      final String frame = subscriber.next(15);
      assertThat(frame).as("the stream went quiet before the marker '%s', after %s", marker, names).isNotNull();
      final JSONObject event = new JSONObject(frame);
      if (!event.has("record"))
        continue;
      final JSONObject record = event.getJSONObject("record");
      final String name = record.getString("name", "?");
      names.add(name);
      if (marker.equals(name))
        return names;
    }
    throw new AssertionError("the marker '" + marker + "' never arrived: " + names);
  }

  @Test
  void aSubscriberIsSentOnlyTheChangesItsGroupMayRead() throws Exception {
    final Subscriber member = subscribe(USER, PASSWORD);
    final Subscriber root = subscribe("root", FineGrainedAcl.ROOT_PASSWORD);

    insert("s-visible", false, "silver");
    insert("s-hidden", true, "silver");
    insert("s-marker", false, "silver");

    assertThat(namesUntil(root, "s-marker")).containsExactly("s-visible", "s-hidden", "s-marker");
    assertThat(namesUntil(member, "s-marker")).containsExactly("s-visible", "s-marker");
  }

  @Test
  void aMaskedPropertyIsNeverInTheFrameOfAChangeTheMemberMayRead() throws Exception {
    final Subscriber member = subscribe(USER, PASSWORD);
    final Subscriber root = subscribe("root", FineGrainedAcl.ROOT_PASSWORD);

    insert("p-one", false, "silver");
    String frame = member.next(15);
    assertThat(frame).isNotNull();
    final JSONObject seen = new JSONObject(frame).getJSONObject("record");
    assertThat(seen.getString("name")).isEqualTo("p-one");
    assertThat(seen.has("ssn")).as("the masked ssn in %s", frame).isFalse();
    assertThat(frame).doesNotContain("ssn-p-one");

    frame = root.next(15);
    assertThat(new JSONObject(frame).getJSONObject("record").getString("ssn")).isEqualTo("ssn-p-one");
  }

  @Test
  void aGroupEditedWhileSubscribedAppliesToTheNextChangeOnTheSameConnection() throws Exception {
    final Subscriber member = subscribe(USER, PASSWORD);

    insert("g-first", false, "gold");
    assertThat(namesUntil(member, "g-first")).containsExactly("g-first");

    // the group now hides gold records too: no reconnect, no new subscription
    acl.saveGroup(DATABASE, GROUP, types(true));
    awaitStoredPrivileges(3);
    insert("g-gold-hidden", false, "gold");
    insert("g-marker-narrow", false, "silver");
    assertThat(namesUntil(member, "g-marker-narrow")).containsExactly("g-marker-narrow");

    // and back: gold records flow again
    acl.saveGroup(DATABASE, GROUP, types(false));
    awaitStoredPrivileges(2);
    insert("g-gold-visible", false, "gold");
    assertThat(namesUntil(member, "g-gold-visible")).containsExactly("g-gold-visible");
  }

  private static void awaitStoredPrivileges(final int count) throws InterruptedException {
    for (int i = 0; i < 100; i++) {
      final JSONObject types = acl.storedTypes(DATABASE, GROUP);
      if (types.getJSONObject("Msg").getJSONArray("privileges").length() == count)
        return;
      Thread.sleep(100);
    }
    throw new AssertionError("the group was not stored with " + count + " privileges");
  }

  /** One authenticated WebSocket connection to {@code /ws}, with the frames it received queued whole. */
  private static final class Subscriber implements WebSocket.Listener {
    private final LinkedBlockingQueue<String> frames = new LinkedBlockingQueue<>();
    private final StringBuilder               partial = new StringBuilder();
    private final WebSocket                   socket;

    Subscriber(final String host, final int port, final String user, final String password) throws Exception {
      this.socket = HttpClient.newHttpClient().newWebSocketBuilder().connectTimeout(Duration.ofSeconds(20))
          .header("Authorization", FineGrainedAcl.basic(user, password)).buildAsync(URI.create("ws://" + host + ":" + port + "/ws"), this)
          .get(30, TimeUnit.SECONDS);
    }

    /** Sends a control frame and answers the next frame, which is its answer: nothing else is pushed before a subscription exists. */
    String request(final String message) throws Exception {
      socket.sendText(message, true).get(15, TimeUnit.SECONDS);
      final String answer = next(15);
      assertThat(answer).as("answer to %s", message).isNotNull();
      return answer;
    }

    /** The next frame, or null when none came within {@code seconds}. */
    String next(final int seconds) throws InterruptedException {
      return frames.poll(seconds, TimeUnit.SECONDS);
    }

    @Override
    public CompletionStage<?> onText(final WebSocket webSocket, final CharSequence data, final boolean last) {
      partial.append(data);
      if (last) {
        frames.add(partial.toString());
        partial.setLength(0);
      }
      webSocket.request(1);
      return null;
    }

    @Override
    public void onOpen(final WebSocket webSocket) {
      webSocket.request(1);
    }

    void close() {
      socket.sendClose(WebSocket.NORMAL_CLOSURE, "done");
      socket.abort();
    }
  }
}
