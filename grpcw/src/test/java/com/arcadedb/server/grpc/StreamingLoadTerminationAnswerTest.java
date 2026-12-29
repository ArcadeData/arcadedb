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
package com.arcadedb.server.grpc;

import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.query.RunningQueryRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the client of a terminated load is answered with: a load whose user was removed ends with the refusal of a user that can no
 * longer act, whether the termination or the check of the user came first, and any other termination is told as one.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class StreamingLoadTerminationAnswerTest {
  private static final String USER = "alice";

  private final RunningQueryRegistry registry = new RunningQueryRegistry();

  @Test
  void aLoadOfARemovedUserEndsWithTheRefusalOfTheUser() {
    final StreamingLoadEntry entry = open();
    assertThat(registry.terminateStatementsOf(USER, System.nanoTime())).isEqualTo(1);

    assertThat(entry.isTerminated()).isTrue();
    assertThat(entry.terminated("nothing was written")).isInstanceOf(GrpcCallUser.NoLongerValid.class);
    assertThat(entry.failureFor(new QueryTerminatedException("the commit was refused"))).isInstanceOf(GrpcCallUser.NoLongerValid.class);
    entry.close();
  }

  @Test
  void aLoadTerminatedOnRequestIsToldSo() {
    final StreamingLoadEntry entry = open();
    entry.get().terminate("root");

    assertThat(entry.terminated("nothing was written")).isInstanceOf(QueryTerminatedException.class)
        .hasMessageContaining("terminated by root").hasMessageContaining("nothing was written");
    final Exception failure = new QueryTerminatedException("the commit was refused");
    assertThat(entry.failureFor(failure)).isSameAs(failure);
    entry.close();
  }

  /** The name of an administrator may be spelled like the reason. */
  @Test
  void whoTerminatedALoadIsNotReadAsWhy() {
    final StreamingLoadEntry entry = open();
    entry.get().terminate(RunningQueryRegistry.USER_REMOVAL);

    assertThat(entry.terminated("nothing was written")).isInstanceOf(QueryTerminatedException.class);
    entry.close();
  }

  @Test
  void aLoadThatWasNotTerminatedKeepsItsOwnFailure() {
    final Exception failure = new IllegalArgumentException("a chunk that cannot be read");
    assertThat(new StreamingLoadEntry(null, "InsertStream").failureFor(failure)).isSameAs(failure);

    final StreamingLoadEntry entry = open();
    assertThat(entry.failureFor(failure)).isSameAs(failure);
    entry.close();
  }

  private StreamingLoadEntry open() {
    final StreamingLoadEntry entry = new StreamingLoadEntry(registry, "InsertStream");
    entry.open("graph", USER, null, () -> "InsertStream", () -> {
    });
    return entry;
  }
}
