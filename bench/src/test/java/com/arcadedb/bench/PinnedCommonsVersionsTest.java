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
package com.arcadedb.bench;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The Meterian scan goes red (security below 90) when testcontainers reaches, through commons-compress, a commons library with a
 * published advisory: commons-codec 1.19.0 with CVE-2026-119078 (#12503), then commons-lang3 3.18.0 with CVE-2026-159123,
 * CVE-2026-159125 and CVE-2026-159126. The root pom manages both to a fixed version; this test pins that management on the
 * classpath of the module the scanner names. When commons-compress or testcontainers ship a fixed version and its pin in the root
 * pom is dropped, drop its test here with it.
 * <p>
 * The version is read from the manifest of the jar that provides the codec classes, never from the
 * {@code META-INF/maven} descriptor: Surefire's own shaded utilities jar carries a copy of that descriptor
 * (of whatever version Surefire was built with) ahead of the project dependencies on the test classpath.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PinnedCommonsVersionsTest {
  @Test
  void commonsCodecOnTheClasspathIsNotAffectedByCve2026119078() throws ClassNotFoundException {
    assertAtLeast("commons-codec", "org.apache.commons.codec.binary.Base64", "1.23.0");
  }

  @Test
  void commonsLang3OnTheClasspathIsNotAffectedByCve2026159126() throws ClassNotFoundException {
    // 3.21.0 fixes the other two advisories
    assertAtLeast("commons-lang3", "org.apache.commons.lang3.StringUtils", "3.22.0");
  }

  @Test
  void versionComparisonOrdersNumericComponents() {
    assertThat(compareVersions("1.19.0", "1.23.0")).isNegative();
    assertThat(compareVersions("1.9.0", "1.23.0")).isNegative();
    assertThat(compareVersions("1.11", "1.23.0")).isNegative();
    assertThat(compareVersions("1.23.0", "1.23.0")).isZero();
    assertThat(compareVersions("1.23", "1.23.0")).isZero();
    assertThat(compareVersions("1.23.1", "1.23.0")).isPositive();
    assertThat(compareVersions("2.0.0", "1.23.0")).isPositive();
  }

  private static void assertAtLeast(final String library, final String className, final String fixedVersion) throws ClassNotFoundException {
    final Class<?> type = Class.forName(className);
    final String resolved = type.getPackage().getImplementationVersion();
    final Object location = type.getProtectionDomain().getCodeSource().getLocation();

    assertThat(resolved).as("the jar %s declares no Implementation-Version", location).isNotNull();
    assertThat(compareVersions(resolved, fixedVersion)).as(
        "%s %s (%s) is on the classpath, its advisories are fixed in %s: manage it in the root pom dependencyManagement", library, resolved,
        location, fixedVersion).isGreaterThanOrEqualTo(0);
  }

  private static int compareVersions(final String left, final String right) {
    final String[] a = left.split("\\.");
    final String[] b = right.split("\\.");
    for (int i = 0; i < Math.max(a.length, b.length); i++) {
      final int ai = i < a.length ? Integer.parseInt(a[i]) : 0;
      final int bi = i < b.length ? Integer.parseInt(b[i]) : 0;
      if (ai != bi)
        return Integer.compare(ai, bi);
    }
    return 0;
  }
}
