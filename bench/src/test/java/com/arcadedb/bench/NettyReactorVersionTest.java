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

import io.netty.util.Version;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for the Meterian scan, which went red (security 0, minimum 90) on the dependencies the Neo4j driver brings
 * into this module: Netty 4.2.17.Final (CVE-2026-89044, HTTP request smuggling, fixed in 4.2.21.Final), reactor-core 3.7.19
 * (CVE-2026-47857 and CVE-2026-47863, fixed in 3.9.0) and netty-tcnative-classes, whose three HIGH advisories are old Netty CVEs
 * matched by artifact name and have no safe version. The scanner reads the Maven reactor from the root pom, so the bench is
 * reported although it ships in no distribution. {@code bench/pom.xml} pins the first two and excludes the third; this test pins
 * that on the classpath of the module the scanner names. When neo4j-java-driver ships fixed versions of its own and the pins are
 * dropped, drop this test with them.
 * <p>
 * Versions are read from the jar that provides the classes (Netty's own version table, the manifest for reactor), never from the
 * {@code META-INF/maven} descriptors: Surefire's shaded utilities jar carries copies of those ahead of the project dependencies.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class NettyReactorVersionTest {
  private static final String NETTY_FIXED   = "4.2.21";
  private static final String REACTOR_FIXED = "3.9.0";

  @Test
  void nettyOnTheClasspathIsNotAffectedByCve202689044() {
    final Version netty = Version.identify().get("netty-common");

    assertThat(netty).as("netty-common is not on the classpath").isNotNull();
    assertThat(compareVersions(stripQualifier(netty.artifactVersion()), NETTY_FIXED)).as(
        "Netty %s is on the classpath, CVE-2026-89044 is fixed in %s.Final: import netty-bom in bench/pom.xml", netty.artifactVersion(),
        NETTY_FIXED).isGreaterThanOrEqualTo(0);
  }

  @Test
  void reactorCoreOnTheClasspathIsNotAffectedByCve202647857() throws ClassNotFoundException {
    final Class<?> flux = Class.forName("reactor.core.publisher.Flux");
    final String resolved = flux.getPackage().getImplementationVersion();
    final Object location = flux.getProtectionDomain().getCodeSource().getLocation();

    assertThat(resolved).as("the jar %s declares no Implementation-Version", location).isNotNull();
    assertThat(compareVersions(resolved, REACTOR_FIXED)).as(
        "reactor-core %s (%s) is on the classpath, CVE-2026-47857 and CVE-2026-47863 are fixed in %s: manage it in bench/pom.xml", resolved,
        location, REACTOR_FIXED).isGreaterThanOrEqualTo(0);
  }

  @Test
  void nettyTcnativeIsNotShipped() {
    assertThatThrownBy(() -> Class.forName("io.netty.internal.tcnative.SSL")).as(
        "netty-tcnative-classes is back on the classpath: its HIGH advisories have no safe version, exclude it from neo4j-java-driver in bench/pom.xml")
        .isInstanceOf(ClassNotFoundException.class);
  }

  @Test
  void versionComparisonOrdersNumericComponents() {
    assertThat(compareVersions("4.2.17", NETTY_FIXED)).isNegative();
    assertThat(compareVersions("4.2.9", NETTY_FIXED)).isNegative();
    assertThat(compareVersions("4.2.21", NETTY_FIXED)).isZero();
    assertThat(compareVersions("4.2.22", NETTY_FIXED)).isPositive();
    assertThat(compareVersions("4.3.0", NETTY_FIXED)).isPositive();
    assertThat(stripQualifier("4.2.21.Final")).isEqualTo("4.2.21");
  }

  private static String stripQualifier(final String version) {
    final int dot = version.indexOf(".Final");
    return dot < 0 ? version : version.substring(0, dot);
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
