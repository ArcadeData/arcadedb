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
package com.arcadedb.server.http.handler;

import com.arcadedb.serializer.json.JSONObject;
import io.undertow.server.HttpServerExchange;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The answer of a forwarded batch whose body arrives below the minimum rate.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostBatchHandlerTransferRateTest {
  @Test
  void aForwardedBodyCutForItsRateIsAnswered408WithANote() throws IOException {
    // One byte every 10 ms, far below the minimum, with no grace time
    final InputStream slow = new ByteArrayInputStream(new byte[16]) {
      @Override
      public synchronized int read(final byte[] b, final int off, final int len) {
        try {
          Thread.sleep(10);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return super.read(b, off, 1);
      }
    };

    try (final PostBatchHandler.CountingInputStream body = new PostBatchHandler.CountingInputStream(new HttpServerExchange(null),
        slow, -1, 0)) {
      assertThat(PostBatchHandler.answerIfCutForRate(body)).isNull();
      assertThatThrownBy(() -> body.read(new byte[16], 0, 16)).hasMessageContaining("minimum rate");

      final ExecutionResponse answer = PostBatchHandler.answerIfCutForRate(body);
      assertThat(answer.getCode()).isEqualTo(408);
      assertThat(new JSONObject(answer.getResponse()).getString("error")).contains("applied in part");
    }
  }
}
