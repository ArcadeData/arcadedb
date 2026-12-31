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
 * A database on the NTFS file system of a VHDX image attached read-only with {@code qemu-nbd} (issue #15510, step 2). Needs
 * privileged containers and the host's {@code nbd} kernel module: a host without them skips this test, except in CI where
 * that is a failure.
 */
class ReadOnlyVhdxIT {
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
  void ntfsInsideReadOnlyVhdx() {
    final ProbeContainers.Result result = ProbeContainers.skipOrFailIfUnsupported(ProbeContainers.runOnVhdx(fixture), "VHDX");
    assertThat(result.exitCode()).as(result.log()).isZero();
    // the checks ran on the NTFS inside the image, and the image was attached read-only at the block device
    assertThat(result.log()).containsPattern(" /mnt/vhdx (ntfs3|fuseblk) ro[, ]")
        .contains("NBD-READONLY 1", "UNCHANGED", "OK second open")
        .doesNotContain("FAIL ", "Read-only file system", "Permission denied");
  }
}
