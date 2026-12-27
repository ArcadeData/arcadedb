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

import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestWatcher;
import org.testcontainers.containers.ContainerLaunchException;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.OutputFrame;
import org.testcontainers.containers.output.ToStringConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.MountableFile;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * Starts one ArcadeDB container for the whole e2e battery. The image is a parameter, so the same tests run against the JVM
 * image and the GraalVM native one:
 * <ul>
 *   <li>{@code -Darcadedb.test.image=<name:tag>} (the property {@code load-tests} and {@code e2e-ha} already read), else</li>
 *   <li>the {@code ARCADEDB_DOCKER_IMAGE} environment variable (the convention of CI and the other e2e suites), else</li>
 *   <li>{@code arcadedata/arcadedb:latest}.</li>
 * </ul>
 * The server is configured through environment variables named after the settings ({@code arcadedb.server.rootPassword}
 * ...), which {@code GlobalConfiguration} reads in both images. {@code JAVA_OPTS} would not do: the native image has no
 * shell script to expand it, its entrypoint is the binary itself.
 */
@ExtendWith(ArcadeContainerTemplate.ContainerLogOnFailure.class)
public abstract class ArcadeContainerTemplate {
  static final String             IMAGE  = TestImage.NAME;
  static final boolean            NATIVE = TestImage.NATIVE;
  static final GenericContainer<?> ARCADE;

  private static final String DATASET_URL          = "https://github.com/ArcadeData/arcadedb-datasets/raw/main/orientdb/OpenBeer.gz";
  private static final String DATASET_IN_CONTAINER = "/tmp/OpenBeer.gz";

  static {
    final List<Integer> ports = new ArrayList<>(List.of(2480, 6379, 5432, 7687, 27017, 50051));
    final StringBuilder plugins = new StringBuilder(
        "PostgresProtocolPlugin,GrpcServerPlugin,BoltProtocolPlugin,PrometheusMetricsPlugin,RedisProtocolPlugin,MongoDBProtocolPlugin");
    if (!NATIVE) {
      ports.add(8182);
      plugins.append(",GremlinServerPlugin");
    }

    // the copy CI downloads once for all the e2e suites; without it, the server downloads the file while it starts
    final String datasetPath = System.getenv("ARCADEDB_E2E_DATASET");
    final String dataset = datasetPath == null || datasetPath.isBlank() ? null : datasetPath;

    final StartupLog startupLog = new StartupLog();
    ARCADE = new GenericContainer<>(IMAGE)
        .withExposedPorts(ports.toArray(new Integer[0]))
        .withEnv(Map.of(
            "arcadedb.server.rootPassword", "playwithdata",
            "arcadedb.postgres.debug", "false",
            "arcadedb.grpc.enabled", "true",
            "arcadedb.grpc.port", "50051",
            "arcadedb.grpc.mode", "standard",
            "arcadedb.grpc.reflection.enabled", "true",
            "arcadedb.grpc.health.enabled", "true",
            "arcadedb.server.defaultDatabases",
            "beer[root]{import:" + (dataset != null ? "file://" + DATASET_IN_CONTAINER : DATASET_URL) + "}",
            "arcadedb.server.plugins", plugins.toString()))
        // the limit goes on the wait strategy: withStartupTimeout() on the container sets it on the strategy it has at that
        // moment, which waitingFor() then replaces
        .waitingFor(Wait.forHttp("/api/v1/ready").forPort(2480).forStatusCode(204).withStartupTimeout(Duration.ofSeconds(180)))
        // the server exits when the download of the beer database fails: a new container tries again
        .withStartupAttempts(2)
        .withLogConsumer(startupLog);
    // deliberate output, not debug: which image a CI run tested must be visible in its log. Not a logger: in this module
    // slf4j-api resolves to 1.7.x through Testcontainers, which finds no binding and logs nothing
    System.out.println("ArcadeDB e2e image: " + IMAGE + (NATIVE ? " (native)" : ""));
    if (dataset != null)
      ARCADE.withCopyFileToContainer(MountableFile.forHostPath(dataset, 0644), DATASET_IN_CONTAINER);
    try {
      ARCADE.start();
      startupLog.started = true;
    } catch (final ContainerLaunchException e) {
      System.out.println("===== ArcadeDB container log (failed to start) =====");
      System.out.println(startupLog.toUtf8String());
      System.out.println("===== end ArcadeDB container log =====");
      throw e;
    }
  }

  protected String host      = ARCADE.getHost();
  protected int    httpPort  = ARCADE.getMappedPort(2480);
  protected int    redisPort = ARCADE.getMappedPort(6379);
  protected int    pgsqlPort = ARCADE.getMappedPort(5432);
  protected int    mongoPort = ARCADE.getMappedPort(27017);
  protected int    grpcPort  = ARCADE.getMappedPort(50051);
  protected int    boltPort  = ARCADE.getMappedPort(7687);

  /** Gremlin is bundled in the JVM image only. */
  protected static void assumeGremlin() {
    assumeFalse(NATIVE, "the native image does not bundle Gremlin");
  }

  /**
   * The log of the server while it starts, not of the whole run, which would pile up in the memory of the tests. A class and
   * not a lambda: the frames arrive on another thread, where a lambda of the template would wait for its static initializer.
   */
  private static class StartupLog extends ToStringConsumer {
    private volatile boolean started;

    @Override
    public void accept(final OutputFrame frame) {
      if (!started)
        super.accept(frame);
    }
  }

  /**
   * Dumps the ArcadeDB container's server log when a test fails. Wire-protocol drivers surface only a
   * generic message (e.g. "Error executing Cypher command"), so the server-side cause is otherwise
   * invisible in CI output. Best-effort: never fails the test itself.
   */
  static class ContainerLogOnFailure implements TestWatcher {
    @Override
    public void testFailed(final ExtensionContext context, final Throwable cause) {
      try {
        System.out.println("===== ArcadeDB container log (failed: " + context.getDisplayName() + ") =====");
        System.out.println(ARCADE.getLogs());
        System.out.println("===== end ArcadeDB container log =====");
      } catch (final RuntimeException ignored) {
        // best-effort diagnostic only
      }
    }
  }
}
