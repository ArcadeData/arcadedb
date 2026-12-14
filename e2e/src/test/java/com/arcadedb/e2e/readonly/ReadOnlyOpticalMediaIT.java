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
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A database burned on an optical disc image and loop-mounted with the kernel's ISO9660 or UDF driver (issue #15513). Needs
 * privileged containers: a host that cannot mount the image skips these tests, except in CI where that is a failure.
 */
class ReadOnlyOpticalMediaIT {
  private static final int MOUNT_UNSUPPORTED = 42;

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
  void rockRidgeDisc() {
    assertPassed(burnAndCheck("rockridge"), "iso9660");
  }

  @Test
  void jolietOnlyDisc() {
    assertPassed(burnAndCheck("joliet"), "iso9660");
  }

  @Test
  void udfDisc() {
    assertPassed(burnAndCheck("udf"), "udf");
  }

  private static ProbeContainers.Result burnAndCheck(final String variant) {
    final ProbeContainers.Result result = ProbeContainers.runOnDisc(fixture, variant);
    if (result.exitCode() == MOUNT_UNSUPPORTED) {
      if (System.getenv("CI") != null)
        fail("this CI host cannot loop-mount the %s image:\n%s", variant, result.log());
      assumeTrue(false, "this host cannot loop-mount the " + variant + " image");
    }
    return result;
  }

  private static void assertPassed(final ProbeContainers.Result result, final String fileSystem) {
    assertThat(result.exitCode()).as(result.log()).isZero();
    // the checks ran on the disc image and not on the volume it was burned from
    assertThat(result.log()).contains(" /mnt/disc " + fileSystem + " ro", "OK second open").doesNotContain("FAIL ");
    assertThat(result.log().lines()
        .filter(line -> line.contains("Read-only file system") && !ProbeContainers.isKnownDefect(line)))
        .as(result.log()).isEmpty();
  }
}
