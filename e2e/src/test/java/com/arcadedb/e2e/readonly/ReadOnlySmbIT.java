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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A database on an SMB share mounted with the kernel's CIFS client over loopback (issue #15510, step 2). Two ways to be
 * read-only: the client mounts the share {@code ro} (writes fail with EROFS), or the server publishes it read-only and the
 * client mounts it read-write (writes fail with EACCES). Needs privileged containers: a host that cannot mount skips these
 * tests, except in CI where that is a failure.
 */
class ReadOnlySmbIT {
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
  void clientMountedReadOnly() {
    final ProbeContainers.Result result = run("client-ro");
    assertPassed(result);
    assertThat(result.log()).contains(" /mnt/smb cifs ro");
  }

  @Test
  void serverSideReadOnlyShare() {
    final ProbeContainers.Result result = run("server-ro");
    assertPassed(result);
    // the client side is writable on purpose: only the server refuses
    assertThat(result.log()).contains(" /mnt/smb cifs rw", "SERVER-REFUSES-WRITE");
  }

  private static ProbeContainers.Result run(final String variant) {
    return ProbeContainers.skipOrFailIfUnsupported(ProbeContainers.runOnSmb(fixture, variant), "SMB " + variant);
  }

  private static void assertPassed(final ProbeContainers.Result result) {
    assertThat(result.exitCode()).as(result.log()).isZero();
    assertThat(result.log()).contains("OK second open", "UNCHANGED")
        .doesNotContain("FAIL ", "Read-only file system", "Permission denied", "Access is denied");
  }
}
