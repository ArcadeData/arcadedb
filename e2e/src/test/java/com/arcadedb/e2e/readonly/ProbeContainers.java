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
package com.arcadedb.e2e.readonly;

import com.arcadedb.e2e.TestImage;
import com.github.dockerjava.api.command.CreateContainerCmd;
import com.github.dockerjava.api.model.AccessMode;
import com.github.dockerjava.api.model.Bind;
import com.github.dockerjava.api.model.Volume;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.images.builder.ImageFromDockerfile;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assumptions.assumeFalse;

/** Runs {@link ReadOnlyProbe} in one-shot containers of the image under test, on named Docker volumes. */
final class ProbeContainers {
  record Result(int exitCode, String log) {
  }

  private static final String       EXIT    = "PROBE-EXIT ";
  private static final List<String> VOLUMES = new CopyOnWriteArrayList<>();
  /** Built on first use, after {@link #assumeJvmImage()}: a native image cannot be derived this way. */
  private static final class ProbeImage {
    // The probe classes are baked into a derived image: a container with a read-only root filesystem accepts no file copy
    private static final String NAME = new ImageFromDockerfile().withFileFromClasspath("probe", "com/arcadedb/e2e/readonly")
        .withDockerfileFromBuilder(builder -> builder.from(TestImage.NAME).copy("probe", "/probe/com/arcadedb/e2e/readonly")
            // a new volume takes the ownership of the directory it is mounted on: probe and server run as the image's user
            .user("root").run("mkdir /data && chown arcadedb:arcadedb /data").user("arcadedb").build()).get();
  }

  /** Built on first use only: the other tests need neither the packages nor the network access to install them. */
  private static final class DiscImage {
    private static final String NAME = new ImageFromDockerfile().withFileFromClasspath("disc.sh", "readonly/disc.sh")
        .withDockerfileFromBuilder(builder -> builder.from(ProbeImage.NAME).user("root")
            .run("apk add --no-cache xorriso udftools").copy("disc.sh", "/disc.sh").build()).get();
  }

  private ProbeContainers() {
  }

  /** Removes the volumes of {@link #newFixtureVolume}: Testcontainers reaps containers, not these. */
  static void removeVolumes() {
    for (final String volume : VOLUMES)
      DockerClientFactory.instance().client().removeVolumeCmd(volume).exec();
    VOLUMES.clear();
  }

  static void assumeJvmImage() {
    assumeFalse(TestImage.NATIVE, "the probe needs the jars of the JVM image");
  }

  // Each entry is a filed defect: remove it together with its fix
  static boolean isKnownDefect(final String logLine) {
    return logLine.contains(".ts.sealed (Read-only file system)") // #15516
        || logLine.contains("vector graph manifest") && logLine.contains(".vecgraphfp"); // #15517
  }

  /** A new volume, mounted at /data, holding the fixture database at {@code databasePath}. */
  static String newFixtureVolume(final String databasePath) {
    final String volume = DockerClientFactory.instance().client().createVolumeCmd()
        .withLabels(DockerClientFactory.DEFAULT_LABELS).exec().getName();
    VOLUMES.add(volume);
    final Result result = run(volume, AccessMode.rw, "create", databasePath);
    if (result.exitCode() != 0)
      throw new IllegalStateException("Cannot create the fixture database:\n" + result.log());
    return volume;
  }

  static Result run(final String volume, final AccessMode mode, final String... probeArgs) {
    return run(volume, mode, false, null, probeArgs);
  }

  static Result runWithReadOnlyRootFilesystem(final String volume, final String... probeArgs) {
    return run(volume, AccessMode.ro, true, null, probeArgs);
  }

  static Result runAsUser(final String uid, final String volume, final String... probeArgs) {
    return run(volume, AccessMode.ro, false, uid, probeArgs);
  }

  private static Result run(final String volume, final AccessMode mode, final boolean readOnlyRoot, final String uid,
      final String... probeArgs) {
    final List<String> args = new ArrayList<>(List.of(probeArgs));
    return start(ProbeImage.NAME,
        "java --add-modules jdk.incubator.vector -cp '/probe:/home/arcadedb/lib/*' " + ReadOnlyProbe.class.getName() + " \"$@\"",
        args, cmd -> {
          cmd.getHostConfig().withBinds(new Bind(volume, new Volume("/data"), mode));
          if (uid != null)
            cmd.withUser(uid);
          if (readOnlyRoot)
            cmd.getHostConfig().withReadonlyRootfs(true).withTmpFs(Map.of("/tmp", ""));
        });
  }

  /** Burns the volume to a disc image of the given variant, loop-mounts it and runs the checks on it. Privileged. */
  static Result runOnDisc(final String volume, final String variant) {
    return start(DiscImage.NAME, "sh /disc.sh \"$@\"", List.of(variant), cmd -> {
      cmd.withUser("root").getHostConfig().withPrivileged(true)
          .withBinds(new Bind(volume, new Volume("/data"), AccessMode.ro));
    });
  }

  private static Result start(final String image, final String script, final List<String> args,
      final Consumer<CreateContainerCmd> configure) {
    // The shell reports the exit code on stdout, so a failing probe still leaves a container whose log can be read
    final List<String> command = new ArrayList<>(List.of("-c", script + "; echo " + EXIT + "$?", "sh"));
    command.addAll(args);

    try (final GenericContainer<?> container = new GenericContainer<>(image)) {
      container.withCreateContainerCmdModifier(cmd -> {
        cmd.withEntrypoint("sh");
        configure.accept(cmd);
      });
      container.withCommand(command.toArray(new String[0]))
          .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofMinutes(3)));
      container.start();
      return result(container.getLogs());
    }
  }

  private static Result result(final String log) {
    final int exit = log.lastIndexOf(EXIT);
    if (exit < 0)
      return new Result(-1, log);
    // stderr is merged into the same log and may follow the marker line
    return new Result(Integer.parseInt(log.substring(exit + EXIT.length()).lines().findFirst().orElse("-1").strip()), log);
  }
}
