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

import com.github.dockerjava.api.model.AccessMode;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ArcadeDB embedded, opened {@code READ_ONLY} on a volume mounted {@code :ro} (issue #15511): every query answers, every
 * write is refused and nothing fails trying to write.
 */
class ReadOnlyEmbeddedIT {
  private static String fixture;

  @BeforeAll
  static void createFixture() {
    ProbeContainers.assumeJvmImage();
    fixture = ProbeContainers.newFixtureVolume("/data/db");
  }

  @AfterAll
  static void removeVolumes() {
    ProbeContainers.removeVolumes();
  }

  @Test
  void queriesWorkOnReadOnlyMount() {
    final ProbeContainers.Result result = ProbeContainers.run(fixture, AccessMode.ro, "check", "/data/db");
    assertPassed(result);
    assertMountedReadOnly(result, "/data");
  }

  @Test
  @Disabled("https://github.com/ArcadeData/arcadedb/issues/15516")
  void timeSeriesWorksOnReadOnlyMount() {
    assertPassed(ProbeContainers.run(fixture, AccessMode.ro, "check-timeseries", "/data/db"));
  }

  @Test
  void nothingIsWrittenOnAWritableMount() {
    // the vector graph manifest has its own test below
    assertNothingWritten(".vecgraphfp");
  }

  @Test
  @Disabled("https://github.com/ArcadeData/arcadedb/issues/15517")
  void vectorSearchWritesNothing() {
    assertNothingWritten(null);
  }

  @Test
  void uncleanDatabaseIsRefused() {
    final String volume = ProbeContainers.newFixtureVolume("/data/db");
    assertPassed(ProbeContainers.run(volume, AccessMode.rw, "dirty", "/data/db"));
    assertPassed(ProbeContainers.run(volume, AccessMode.ro, "dirty-check", "/data/db"));
  }

  @Test
  void twoReadersAtOnce() {
    final CompletableFuture<ProbeContainers.Result> first = CompletableFuture.supplyAsync(
        () -> ProbeContainers.run(fixture, AccessMode.ro, "check", "/data/db"));
    final CompletableFuture<ProbeContainers.Result> second = CompletableFuture.supplyAsync(
        () -> ProbeContainers.run(fixture, AccessMode.ro, "check", "/data/db"));
    assertPassed(first.join());
    assertPassed(second.join());
  }

  @Test
  void worksWithReadOnlyRootFilesystem() {
    final ProbeContainers.Result result = ProbeContainers.runWithReadOnlyRootFilesystem(fixture, "check", "/data/db");
    assertPassed(result);
    assertMountedReadOnly(result, "/");
  }

  @Test
  @Disabled("https://github.com/ArcadeData/arcadedb/issues/15518")
  void readableByAnotherUser() {
    assertPassed(ProbeContainers.runAsUser("2000", fixture, "check", "/data/db"));
  }

  @Test
  void databaseAtMountRoot() {
    final String volume = ProbeContainers.newFixtureVolume("/data");
    assertPassed(ProbeContainers.run(volume, AccessMode.ro, "check", "/data"));
  }

  @Test
  void fixtureHasNoPersistedVectorGraph() {
    // the first vector search on read-only storage is the path under test: a graph built by the fixture would skip it
    final String emptyFile = "HASH e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 ";
    assertThat(hashes(fixture, null).stream().filter(line -> line.endsWith(".vecgraph"))).isNotEmpty()
        .allMatch(line -> line.startsWith(emptyFile));
  }

  @Test
  void onlyTheFiledDefectsAreTolerated() {
    assertThat(ProbeContainers.isKnownDefect("x: /data/db/Reading_shard_0.ts.sealed (Read-only file system)")).isTrue();
    assertThat(ProbeContainers.isKnownDefect("Could not write the vector graph manifest '/d/a.vecgraphfp': Read-only file system"))
        .isTrue();
    assertThat(ProbeContainers.isKnownDefect("/data/db/Reading_shard_0.ts.sealed.tmp: Read-only file system")).isFalse();
    assertThat(ProbeContainers.isKnownDefect("Cannot create /data/db/a.vecgraphfp: Read-only file system")).isFalse();
  }

  private static void assertMountedReadOnly(final ProbeContainers.Result result, final String mountPoint) {
    assertThat(result.log().lines().filter(line -> line.startsWith("MOUNT ") && line.contains(" " + mountPoint + " ")))
        .as(result.log()).isNotEmpty().allMatch(line -> line.matches(".* ro[, ].*"));
  }

  private static void assertNothingWritten(final String ignoredSuffix) {
    final String volume = ProbeContainers.newFixtureVolume("/data/db");
    final List<String> before = hashes(volume, ignoredSuffix);
    assertPassed(ProbeContainers.run(volume, AccessMode.rw, "check", "/data/db"));
    assertThat(before).isNotEmpty();
    assertThat(hashes(volume, ignoredSuffix)).isEqualTo(before);
  }

  private static List<String> hashes(final String volume, final String ignoredSuffix) {
    final ProbeContainers.Result result = ProbeContainers.run(volume, AccessMode.ro, "hash", "/data/db");
    assertPassed(result);
    return result.log().lines().filter(line -> line.startsWith("HASH "))
        .filter(line -> ignoredSuffix == null || !line.endsWith(ignoredSuffix)).toList();
  }

  static void assertPassed(final ProbeContainers.Result result) {
    assertThat(result.exitCode()).as(result.log()).isZero();
    assertThat(result.log()).doesNotContain("FAIL ", "ReadOnlyFileSystemException");
    assertThat(result.log().lines().filter(line -> line.contains("Read-only file system") && !ProbeContainers.isKnownDefect(line)))
        .as(result.log()).isEmpty();
  }
}
