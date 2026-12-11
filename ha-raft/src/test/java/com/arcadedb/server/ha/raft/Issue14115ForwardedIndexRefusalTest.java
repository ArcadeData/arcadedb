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
package com.arcadedb.server.ha.raft;

import com.arcadedb.exception.TransactionException;
import com.arcadedb.index.IndexBuildRefusedException;
import com.arcadedb.index.NullIndexKeyException;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issues #14102 and #14115: a CREATE INDEX a follower forwards to the leader is refused there for the definition or a key the caller wrote
 * ({@link IndexBuildRefusedException}, answered 400). The follower rebuilds the exception from the answer by its class name: without an
 * entry it fell to the generic {@link TransactionException}, which the follower answers 500.
 */
class Issue14115ForwardedIndexRefusalTest {

  @Test
  void aRefusedIndexBuildIsRebuiltAsTheRefusalTheLeaderRaised() {
    final String body = new JSONObject().put("error", "Cannot execute command").put("exception", IndexBuildRefusedException.class.getName())
        .put("detail", "Error on creating index on type 'P', properties [a]: Full text index can only be defined on STRING properties").toString();

    final RuntimeException rebuilt = RaftReplicatedDatabase.reconstructLeaderException(400, body, null);

    assertThat(rebuilt).isInstanceOf(IndexBuildRefusedException.class).isNotInstanceOf(TransactionException.class)
        .hasMessageContaining("Full text index can only be defined on STRING properties");
  }

  /**
   * The null key a {@code NULL_STRATEGY ERROR} index refuses on a write went out as a {@code java.lang.IllegalArgumentException},
   * which the follower rebuilt and answered 400. With a type of its own it has to be rebuilt as that type, still an
   * {@link IllegalArgumentException}: fallen to the {@link TransactionException}, the follower would answer 500 what the leader
   * answers 400.
   */
  @Test
  void aNullKeyRefusedOnAForwardedWriteIsRebuiltAsTheIllegalArgumentItIs() {
    final String body = new JSONObject().put("error", "Cannot execute command").put("exception", NullIndexKeyException.class.getName())
        .put("detail", "Indexed key N[a] cannot be NULL ([null])").toString();

    final RuntimeException rebuilt = RaftReplicatedDatabase.reconstructLeaderException(400, body, null);

    assertThat(rebuilt).isInstanceOf(NullIndexKeyException.class).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("cannot be NULL");
  }
}
