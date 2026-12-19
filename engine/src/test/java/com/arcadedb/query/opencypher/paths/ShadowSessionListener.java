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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.query.opencypher.planner.CypherPlanningObserver;
import org.junit.platform.launcher.LauncherSession;
import org.junit.platform.launcher.LauncherSessionListener;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;

/**
 * Installs a {@link ShadowObserver} for a whole test run when the JVM runs with {@code -Darcadedb.opencypher.shadow=true}, and writes
 * its report to {@code target/opencypher-shadow/report-<pid>.tsv} when the run ends (#15724). Without the property it does nothing.
 * <p>
 * The route census of #15593 is re-run after each tier with:
 * <pre>
 * cd engine
 * mvn test -Dtest='com.arcadedb.query.opencypher.**' -DexcludedGroups=benchmark -Darcadedb.opencypher.shadow=true
 * mvn test -Dsurefire.includes='**&#47;OpenCypherTCKSuite.java' -Darcadedb.opencypher.shadow=true
 * </pre>
 */
public final class ShadowSessionListener implements LauncherSessionListener {
  static final String PROPERTY = "arcadedb.opencypher.shadow";

  private ShadowObserver observer;

  @Override
  public void launcherSessionOpened(final LauncherSession session) {
    if (!Boolean.getBoolean(PROPERTY))
      return;
    observer = new ShadowObserver();
    CypherPlanningObserver.install(observer);
  }

  @Override
  public void launcherSessionClosed(final LauncherSession session) {
    if (observer == null)
      return;
    CypherPlanningObserver.install(null);
    try {
      observer.writeReport(Path.of("target", "opencypher-shadow", "report-" + ProcessHandle.current().pid() + ".tsv"));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
