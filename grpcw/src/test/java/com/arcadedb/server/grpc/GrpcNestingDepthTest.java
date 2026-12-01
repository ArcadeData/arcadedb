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

import com.arcadedb.database.Database;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.server.BaseGraphServerTest;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * A protobuf decoder refuses a message nested more than 100 levels deep, and a map costs three levels (GrpcMap, its entry, the GrpcValue
 * of the value), so a document with a map nested 33 levels deep was encoded into a response that no client can read: the call
 * succeeded on the server and failed on the client with {@code CANCELLED: Failed to read message}, after the statement of an
 * auto-commit command had been committed. The server now answers {@code RESOURCE_EXHAUSTED}, as it does for a result larger than
 * its message size.
 */
class GrpcNestingDepthTest extends BaseGraphServerTest {
  private ArcadeDbGrpcService service;

  @BeforeEach
  void setupService() {
    final String databasePath = getServer(0).getRootPath() + File.separator + "databases";
    service = new ArcadeDbGrpcService(databasePath, getServer(0), 0L, 0L, 0L);
    final Database db = getServerDatabase(0, getDatabaseName());
    db.getSchema().createDocumentType("NestingDepth");
    for (final int depth : new int[] { 10, 32, 33, 100 })
      db.transaction(() -> {
        final MutableDocument doc = db.newDocument("NestingDepth").set("depth", depth);
        Object value = 1;
        for (int i = 0; i < depth; i++) {
          final Map<String, Object> map = new LinkedHashMap<>();
          map.put("a", value);
          value = map;
        }
        doc.set("p", value).save();
      });
    db.transaction(() -> {
      final MutableDocument doc = db.newDocument("NestingDepth").set("depth", 60);
      Object value = 1;
      for (int i = 0; i < 60; i++)
        value = List.of(value);
      doc.set("p", value).save();
    });
  }

  @AfterEach
  void teardownService() {
    if (service != null)
      service.close();
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  /** The response, or the status the call ended with. */
  private Object select(final int depth) {
    @SuppressWarnings("unchecked")
    final StreamObserver<ExecuteQueryResponse> resp = mock(StreamObserver.class);
    service.executeQuery(ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setQuery("select p from NestingDepth where depth = " + depth).build(), resp);
    try {
      verify(resp, never()).onNext(any());
    } catch (final AssertionError answered) {
      final org.mockito.ArgumentCaptor<ExecuteQueryResponse> answer = org.mockito.ArgumentCaptor.forClass(ExecuteQueryResponse.class);
      verify(resp).onNext(answer.capture());
      return answer.getValue();
    }
    final org.mockito.ArgumentCaptor<Throwable> error = org.mockito.ArgumentCaptor.forClass(Throwable.class);
    verify(resp).onError(error.capture());
    return ((StatusRuntimeException) error.getValue()).getStatus().getCode();
  }

  @Test
  void aResponseTheServerSendsIsOneAClientCanParse() throws Exception {
    for (final int depth : new int[] { 10, 32 }) {
      final Object answer = select(depth);
      assertThat(answer).as("depth %d", depth).isInstanceOf(ExecuteQueryResponse.class);
      // what a client does with the bytes: its parser stops at 100 levels
      final ExecuteQueryResponse parsed = ExecuteQueryResponse.parseFrom(((ExecuteQueryResponse) answer).toByteArray());
      assertThat(parsed.getResults(0).getRecordsCount()).as("depth %d", depth).isEqualTo(1);
    }
  }

  @Test
  void aMapNestedBeyondWhatAClientCanParseIsRefusedInsteadOfSentUnreadable() {
    for (final int depth : new int[] { 33, 100 })
      assertThat(select(depth)).as("depth %d", depth).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }

  @Test
  void aListNestedBeyondWhatAClientCanParseIsRefused() {
    assertThat(select(60)).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }
}
