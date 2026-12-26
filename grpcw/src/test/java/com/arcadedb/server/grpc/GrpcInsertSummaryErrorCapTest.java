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

import com.arcadedb.server.grpc.ArcadeDbGrpcService.Counts;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The bounds of the error list an insert summary or acknowledgement carries (issue #14205): a number of row errors, a number of
 * bytes for them all, a length for each message. None of them touches {@code failed}. A transaction-level error has bounds of
 * its own, and the latest one is always listed.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class GrpcInsertSummaryErrorCapTest {

  private static int listedBytes(final Counts counts) {
    int bytes = 0;
    for (final InsertError error : counts.errors)
      bytes += error.getSerializedSize();
    return bytes;
  }

  @Test
  void aTransactionLevelErrorIsListedPastTheCap() {
    final Counts counts = new Counts();
    for (int i = 0; i < Counts.MAX_REPORTED_ERRORS + 500; i++)
      counts.err(i, "DB_ERROR", "row " + i, "");
    assertThat(counts.errors).hasSize(Counts.MAX_REPORTED_ERRORS);

    counts.err(-1, "COMMIT_FAILED", "the commit failed", "");

    assertThat(counts.failed).isEqualTo(Counts.MAX_REPORTED_ERRORS + 501);
    assertThat(counts.errors).hasSize(Counts.MAX_REPORTED_ERRORS + 1);
    assertThat(counts.errors.getLast().getCode()).isEqualTo("COMMIT_FAILED");
  }

  @Test
  void wideErrorsAreBoundedInBytesAndStayTheFirstFailedRows() {
    final String wide = "The property 'D.n' is mandatory, but not found on record: @D[" + "x".repeat(5000) + "]";
    final Counts counts = new Counts();
    for (int i = 0; i < Counts.MAX_REPORTED_ERRORS; i++)
      counts.err(i, "DB_ERROR", wide, "");
    // Shorter than what was refused: it must not be listed behind the rows that were left out
    counts.err(Counts.MAX_REPORTED_ERRORS, "DB_ERROR", "short", "");

    assertThat(counts.failed).isEqualTo(Counts.MAX_REPORTED_ERRORS + 1);
    assertThat(counts.errors).isNotEmpty().hasSizeLessThan(Counts.MAX_REPORTED_ERRORS);
    assertThat(listedBytes(counts)).isLessThanOrEqualTo(Counts.MAX_REPORTED_ERROR_BYTES);
    for (int i = 0; i < counts.errors.size(); i++) {
      assertThat(counts.errors.get(i).getRowIndex()).isEqualTo(i);
      assertThat(counts.errors.get(i).getMessage()).isEqualTo(wide);
    }

    counts.err(-1, "COMMIT_FAILED", "the commit failed", "");
    assertThat(counts.errors.getLast().getRowIndex()).as("a transaction-level error is listed past the byte bound").isEqualTo(-1);
  }

  @Test
  void aMessageLongerThanAnErrorDescriptionIsCut() {
    final Counts counts = new Counts();
    counts.err(0, "DB_ERROR", "head " + "x".repeat(200_000), "");
    counts.err(-1, "COMMIT_FAILED", "head " + "y".repeat(200_000), "");

    assertThat(counts.errors).hasSize(2);
    for (final InsertError error : counts.errors) {
      assertThat(error.getMessage()).startsWith("head ").endsWith(GrpcErrorMapper.TRUNCATED_MARK);
      assertThat(error.getMessage().length()).isLessThanOrEqualTo(GrpcErrorMapper.MAX_ENCODED_DESCRIPTION);
    }
    assertThat(counts.errors.get(0).getCode()).isEqualTo("DB_ERROR");
    assertThat(counts.errors.get(1).getRowIndex()).isEqualTo(-1);
  }

  @Test
  void mergingChunksKeepsTheBoundsAndCountsEveryFailedRow() {
    final String wide = "w".repeat(5000);
    final Counts totals = new Counts();
    for (int chunk = 0; chunk < 10; chunk++) {
      final Counts perChunk = new Counts();
      for (int i = 0; i < 100; i++)
        perChunk.err(i, "DB_ERROR", wide, "");
      assertThat(perChunk.errors).hasSize(100);
      totals.add(perChunk);
    }

    assertThat(totals.failed).isEqualTo(1000);
    assertThat(totals.errors).isNotEmpty().hasSizeLessThan(1000);
    assertThat(listedBytes(totals)).isLessThanOrEqualTo(Counts.MAX_REPORTED_ERROR_BYTES);
  }

  @Test
  void transactionLevelErrorsAreBoundedInNumberAndTheLatestIsListed() {
    final Counts totals = new Counts();
    final int chunks = Counts.MAX_REPORTED_CALL_ERRORS * 10;
    for (int chunk = 0; chunk < chunks; chunk++) {
      final Counts perChunk = new Counts();
      perChunk.err(-1, "DB_ERROR", "chunk " + chunk, "");
      totals.add(perChunk);
    }

    assertThat(totals.failed).isEqualTo(chunks);
    assertThat(totals.errors).hasSize(Counts.MAX_REPORTED_CALL_ERRORS);
    assertThat(totals.errors.getFirst().getMessage()).isEqualTo("chunk 0");
    assertThat(totals.errors.get(Counts.MAX_REPORTED_CALL_ERRORS - 2).getMessage())
        .isEqualTo("chunk " + (Counts.MAX_REPORTED_CALL_ERRORS - 2));
    assertThat(totals.errors.getLast().getMessage()).isEqualTo("chunk " + (chunks - 1));
  }

  @Test
  void transactionLevelErrorsAreBoundedInBytes() {
    final String wide = "x".repeat(20_000);
    final Counts counts = new Counts();
    for (int i = 0; i < Counts.MAX_REPORTED_CALL_ERRORS; i++)
      counts.err(-1, "DB_ERROR", wide, "");
    counts.err(-1, "COMMIT_FAILED", "the commit failed", "");

    assertThat(counts.errors).hasSizeLessThan(Counts.MAX_REPORTED_CALL_ERRORS);
    assertThat(listedBytes(counts)).isLessThanOrEqualTo(
        Counts.MAX_REPORTED_CALL_ERROR_BYTES + GrpcErrorMapper.MAX_ENCODED_DESCRIPTION);
    assertThat(counts.errors.getLast().getCode()).isEqualTo("COMMIT_FAILED");
  }

  @Test
  void transactionLevelErrorsLeaveTheRowErrorsTheirOwnRoom() {
    final Counts counts = new Counts();
    for (int i = 0; i < Counts.MAX_REPORTED_CALL_ERRORS * 2; i++)
      counts.err(-1, "DB_ERROR", "chunk " + i, "");
    for (int i = 0; i < Counts.MAX_REPORTED_ERRORS + 1; i++)
      counts.err(i, "DB_ERROR", "row " + i, "");
    counts.err(-1, "COMMIT_FAILED", "the commit failed", "");

    assertThat(counts.errors.stream().filter(e -> e.getRowIndex() >= 0).count()).isEqualTo(Counts.MAX_REPORTED_ERRORS);
    assertThat(counts.errors).hasSize(Counts.MAX_REPORTED_ERRORS + Counts.MAX_REPORTED_CALL_ERRORS);
    assertThat(counts.errors.getLast().getCode()).isEqualTo("COMMIT_FAILED");
  }

  @Test
  void theLeaderAddressStaysListedPastTheBounds() {
    final Counts counts = new Counts();
    for (int i = 0; i < Counts.MAX_REPORTED_CALL_ERRORS; i++)
      counts.err(-1, "DB_ERROR", "chunk " + i, "");
    counts.err(InsertError.newBuilder().setRowIndex(-1).setCode("NOT_LEADER").setLeaderAddress("leader:50051").build());
    for (int i = 0; i < 10; i++)
      counts.err(-1, "COMMIT_FAILED", "later " + i, "");

    assertThat(counts.errors).hasSize(Counts.MAX_REPORTED_CALL_ERRORS + 1);
    assertThat(counts.errors.stream().filter(e -> "leader:50051".equals(e.getLeaderAddress())).count()).isOne();
    assertThat(counts.errors.getLast().getMessage()).isEqualTo("later 9");
  }
}
