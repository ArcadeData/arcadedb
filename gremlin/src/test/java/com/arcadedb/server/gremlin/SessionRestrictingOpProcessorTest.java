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
package com.arcadedb.server.gremlin;

import com.arcadedb.server.ServerException;
import org.apache.tinkerpop.gremlin.server.OpProcessor;
import org.apache.tinkerpop.gremlin.server.op.session.SessionOpProcessor;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The replacement of the session processor in a processor table, on tables of its own: the one of the JVM is not touched.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SessionRestrictingOpProcessorTest {
  @Test
  void theSessionProcessorIsReplacedOnce() {
    final Map<String, OpProcessor> processors = new HashMap<>();
    processors.put(SessionOpProcessor.OP_PROCESSOR_NAME, new SessionOpProcessor());

    SessionRestrictingOpProcessor.install(processors);
    final OpProcessor installed = processors.get(SessionOpProcessor.OP_PROCESSOR_NAME);
    assertThat(installed).isInstanceOf(SessionRestrictingOpProcessor.class);
    assertThat(installed.getName()).isEqualTo(SessionOpProcessor.OP_PROCESSOR_NAME);

    SessionRestrictingOpProcessor.install(processors);
    assertThat(processors.get(SessionOpProcessor.OP_PROCESSOR_NAME)).isSameAs(installed);
  }

  @Test
  void aTableWithoutASessionProcessorIsRefused() {
    final Map<String, OpProcessor> processors = new HashMap<>();

    assertThatThrownBy(() -> SessionRestrictingOpProcessor.install(processors)).isInstanceOf(ServerException.class)
        .hasMessageContaining("no session processor");
    assertThat(processors).isEmpty();
  }
}
