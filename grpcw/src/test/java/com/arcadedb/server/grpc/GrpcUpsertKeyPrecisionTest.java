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

import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.BaseGraphServerTest;
import com.google.protobuf.Timestamp;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * A key of CONFLICT_UPDATE / CONFLICT_IGNORE is looked up in the database as the row sent it, but stored as its column holds it. For
 * a DATETIME (milliseconds), DATETIME_SECOND or DATETIME_MICROS key sent with a finer timestamp, which is what
 * {@code Instant.now()} gives, the lookup never matched what the first send stored: every send of the same row inserted it again.
 */
class GrpcUpsertKeyPrecisionTest extends BaseGraphServerTest {
  private static final String[] PRECISIONS = { "DATETIME", "DATETIME_SECOND", "DATETIME_MICROS" };

  private ArcadeDbGrpcService service;

  @BeforeEach
  void setupService() {
    final String databasePath = getServer(0).getRootPath() + File.separator + "databases";
    service = new ArcadeDbGrpcService(databasePath, getServer(0), 0L, 0L, 0L);
    for (final String precision : PRECISIONS) {
      exec("CREATE DOCUMENT TYPE UpsertKey_" + precision + " IF NOT EXISTS");
      exec("CREATE PROPERTY UpsertKey_" + precision + ".k IF NOT EXISTS " + precision);
    }
  }

  @AfterEach
  void teardownService() {
    if (service != null)
      service.close();
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private void exec(final String sql) {
    @SuppressWarnings("unchecked")
    final StreamObserver<ExecuteCommandResponse> resp = mock(StreamObserver.class);
    service.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setCommand(sql).build(), resp);
  }

  /** Sends the one row of key {@code 2024-01-15T10:20:30.123456789Z} and answers what the load did with it. */
  private InsertSummary send(final String precision, final InsertOptions.ConflictMode mode) {
    final GrpcValue key = GrpcValue.newBuilder().setTimestampValue(Timestamp.newBuilder().setSeconds(1705314030L).setNanos(123_456_789)).build();
    @SuppressWarnings("unchecked")
    final StreamObserver<InsertSummary> resp = mock(StreamObserver.class);
    service.bulkInsert(BulkInsertRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setOptions(InsertOptions.newBuilder().setTargetClass("UpsertKey_" + precision).setDatabase(getDatabaseName()).setCredentials(credentials())
            .setConflictMode(mode).addKeyColumns("k"))
        .addRows(GrpcRecord.newBuilder().putProperties("k", key)).build(), resp);
    verify(resp, never()).onError(any());
    final org.mockito.ArgumentCaptor<InsertSummary> summary = org.mockito.ArgumentCaptor.forClass(InsertSummary.class);
    verify(resp).onNext(summary.capture());
    return summary.getValue();
  }

  private long count(final String precision) {
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "select count(*) as c from UpsertKey_" + precision)) {
      return rs.next().<Long>getProperty("c");
    }
  }

  @Test
  void anUpsertOfAKeyFinerThanItsColumnUpdatesTheRowItStoredInsteadOfInsertingItAgain() {
    for (final String precision : PRECISIONS) {
      assertThat(send(precision, InsertOptions.ConflictMode.CONFLICT_UPDATE).getInserted()).as("%s first send", precision).isEqualTo(1);
      for (int again = 0; again < 2; again++) {
        final InsertSummary summary = send(precision, InsertOptions.ConflictMode.CONFLICT_UPDATE);
        assertThat(summary.getUpdated()).as("%s send #%d updates the stored row", precision, again + 2).isEqualTo(1);
        assertThat(summary.getInserted()).as("%s send #%d inserts nothing", precision, again + 2).isZero();
      }
      assertThat(count(precision)).as("%s rows after three sends of one key", precision).isEqualTo(1);
    }
  }

  @Test
  void anIgnoreOfAKeyFinerThanItsColumnIgnoresTheRowItStored() {
    for (final String precision : PRECISIONS) {
      assertThat(send(precision, InsertOptions.ConflictMode.CONFLICT_IGNORE).getInserted()).as("%s first send", precision).isEqualTo(1);
      final InsertSummary summary = send(precision, InsertOptions.ConflictMode.CONFLICT_IGNORE);
      assertThat(summary.getIgnored()).as("%s second send is ignored", precision).isEqualTo(1);
      assertThat(summary.getInserted()).as("%s second send inserts nothing", precision).isZero();
      assertThat(count(precision)).as("%s rows after two sends of one key", precision).isEqualTo(1);
    }
  }
}
