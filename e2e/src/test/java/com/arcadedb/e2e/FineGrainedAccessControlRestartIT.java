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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.github.dockerjava.api.model.Bind;
import com.github.dockerjava.api.model.Volume;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.arcadedb.e2e.FineGrainedAcl.VISIBLE_PEOPLE;
import static com.arcadedb.e2e.FineGrainedAcl.names;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rules survive a restart of the server: a group stored through the API is written to {@code config/server-groups.json} with
 * its privileges, and the server that starts on that configuration enforces them. Runs its own container on named volumes, apart
 * from the shared one, so that stopping it disturbs no other test.
 */
class FineGrainedAccessControlRestartIT {
  private static final String DATABASE = "fgacrestart";
  private static final String GROUP    = "fgacRestartAnalyst";
  private static final String USER     = "fgac-restart-analyst";
  private static final String PASSWORD = "fgacRestartPassword1";

  private final List<String> volumes = new ArrayList<>();

  @AfterEach
  void removeVolumes() {
    for (final String volume : volumes)
      DockerClientFactory.instance().client().removeVolumeCmd(volume).exec();
  }

  @Test
  void theRulesOfAStoredGroupAreEnforcedAfterARestart() {
    final String config = newVolume();
    final String databases = newVolume();

    try (final GenericContainer<?> first = server(config, databases)) {
      first.start();
      final FineGrainedAcl acl = new FineGrainedAcl(first.getHost(), first.getMappedPort(2480));
      acl.createDatabase(DATABASE);
      acl.createPeople(DATABASE);
      acl.saveGroup(DATABASE, GROUP, FineGrainedAcl.analystTypes());
      acl.createUser(USER, PASSWORD, DATABASE, GROUP);
      assertMemberView(acl);
    }

    try (final GenericContainer<?> second = server(config, databases)) {
      second.start();
      final FineGrainedAcl acl = new FineGrainedAcl(second.getHost(), second.getMappedPort(2480));
      assertMemberView(acl);

      final JSONObject stored = acl.storedTypes(DATABASE, GROUP);
      final JSONObject expected = FineGrainedAcl.analystTypes();
      for (final String type : expected.keySet())
        assertThat(stored.getJSONObject(type).toString()).as(type).isEqualTo(expected.getJSONObject(type).toString());
    }
  }

  private static void assertMemberView(final FineGrainedAcl acl) {
    final JSONArray people = acl.query(DATABASE, "sql", "SELECT FROM Person ORDER BY name", FineGrainedAcl.basic(USER, PASSWORD))
        .result();
    assertThat(names(people)).containsExactlyElementsOf(VISIBLE_PEOPLE);
    for (int i = 0; i < people.length(); i++)
      assertThat(people.getJSONObject(i).has("ssn")).isFalse();
    assertThat(people.getJSONObject(1).has("salary")).isFalse();
  }

  private String newVolume() {
    final String volume = DockerClientFactory.instance().client().createVolumeCmd().withLabels(DockerClientFactory.DEFAULT_LABELS)
        .exec().getName();
    volumes.add(volume);
    return volume;
  }

  private static GenericContainer<?> server(final String config, final String databases) {
    return new GenericContainer<>(TestImage.NAME).withExposedPorts(2480).withStartupTimeout(Duration.ofSeconds(90))
        .withEnv(Map.of("arcadedb.server.rootPassword", FineGrainedAcl.ROOT_PASSWORD))
        .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withBinds(
            new Bind(config, new Volume("/home/arcadedb/config")), new Bind(databases, new Volume("/home/arcadedb/databases"))))
        .waitingFor(Wait.forHttp("/api/v1/ready").forPort(2480).forStatusCode(204));
  }
}
