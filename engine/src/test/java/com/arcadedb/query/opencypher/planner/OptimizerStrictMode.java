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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.GlobalConfiguration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Leaves the strict mode the engine tests run in (issue #15585), where an exception of the openCypher optimizer fails the statement
 * instead of falling back to the step pipeline. To be used in a try-with-resources.
 */
public final class OptimizerStrictMode implements AutoCloseable {
  private final boolean previous = GlobalConfiguration.OPENCYPHER_OPTIMIZER_STRICT.getValueAsBoolean();
  private final int     issue;
  private final long    failuresBefore = OptimizerFailures.getCount();

  private OptimizerStrictMode(final int issue) {
    this.issue = issue;
    GlobalConfiguration.OPENCYPHER_OPTIMIZER_STRICT.setValue(false);
  }

  /** For a test of the fallback itself. */
  public static OptimizerStrictMode off() {
    return new OptimizerStrictMode(0);
  }

  /**
   * For a test whose query runs into an optimizer bug that is filed and not fixed yet. Closing it fails once the optimizer no longer
   * fails, so the exemption goes away with the bug.
   */
  public static OptimizerStrictMode knownFailure(final int issue) {
    return new OptimizerStrictMode(issue);
  }

  @Override
  public void close() {
    GlobalConfiguration.OPENCYPHER_OPTIMIZER_STRICT.setValue(previous);
    if (issue > 0)
      assertThat(OptimizerFailures.getCount()).as("the optimizer no longer fails here: remove the exemption of issue #" + issue)
          .isGreaterThan(failuresBefore);
  }
}
