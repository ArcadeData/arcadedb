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
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.utility.NumberUtils;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code decimal_value} carries its scale as a bare int32 and its unscaled value as up to a message of bytes. The server turned
 * both into a BigDecimal without any bound, and a statement that does arithmetic with it ({@code select :x + 1}) builds 10^scale:
 * seconds of CPU at a scale of 10^7 and minutes at 10^8, for a request of a dozen bytes. The HTTP API refuses a JSON number
 * whose exponent is beyond 1,000, so a value out of range is answered {@code INVALID_ARGUMENT} here too.
 */
class GrpcDecimalScaleBoundTest extends BaseGraphServerTest {
  private static final String TYPE = "DecimalScaleBound";

  private ArcadeDbGrpcService service;

  @BeforeEach
  void setupService() {
    final String databasePath = getServer(0).getRootPath() + File.separator + "databases";
    service = new ArcadeDbGrpcService(databasePath, getServer(0), 0L, 0L, 0L);
  }

  @AfterEach
  void teardownService() {
    if (service != null)
      service.close();
  }

  @Test
  void aScaleBeyondTheBoundIsRefusedAsInvalidArgument() {
    // The first scale beyond the bound comes first: without the bound it is answered at once, so the test fails rather than burns CPU
    for (final int scale : new int[] { GrpcTypeConverter.MAX_DECIMAL_SCALE + 1, -GrpcTypeConverter.MAX_DECIMAL_SCALE - 1, 1_000_000,
        -1_000_000, Integer.MAX_VALUE, Integer.MIN_VALUE }) {
      final Outcome<ExecuteQueryResponse> outcome = query(decimal(GrpcDecimal.newBuilder().setUnscaled(1).setScale(scale)));
      assertRefused(outcome, "scale " + scale);
      assertThat(outcome.error).as("scale %d", scale).hasMessageContaining("scale of " + scale);
    }
  }

  @Test
  void aScaleAtTheBoundIsAccepted() {
    for (final int scale : new int[] { GrpcTypeConverter.MAX_DECIMAL_SCALE, -GrpcTypeConverter.MAX_DECIMAL_SCALE }) {
      final BigDecimal x = new BigDecimal(BigInteger.ONE, scale);
      assertThat(answer(query(GrpcTypeConverter.toGrpcValue(x)), "scale " + scale)).as("scale %d", scale)
          .isEqualByComparingTo(x.add(BigDecimal.ONE));
    }
  }

  @Test
  void anUnscaledValueBeyondTheBoundIsRefusedAsInvalidArgument() {
    for (final int bytes : new int[] { GrpcTypeConverter.MAX_DECIMAL_UNSCALED_BYTES + 1, 1024 }) {
      final Outcome<ExecuteQueryResponse> outcome = query(decimal(GrpcDecimal.newBuilder().setUnscaledBytes(unscaledOf(bytes)).setScale(2)));
      assertRefused(outcome, bytes + " unscaled bytes");
      assertThat(outcome.error).as("%d unscaled bytes", bytes).hasMessageContaining(bytes + " unscaled bytes");
    }
  }

  @Test
  void anUnscaledValueAtTheBoundIsAccepted() {
    final ByteString unscaled = unscaledOf(GrpcTypeConverter.MAX_DECIMAL_UNSCALED_BYTES);
    final BigDecimal x = new BigDecimal(new BigInteger(unscaled.toByteArray()), 2);
    assertThat(answer(query(decimal(GrpcDecimal.newBuilder().setUnscaledBytes(unscaled).setScale(2))), "512 unscaled bytes"))
        .isEqualByComparingTo(x.add(BigDecimal.ONE));
  }

  // #14362: one bound for a decimal read from text, whichever surface it arrives through
  @Test
  void theGrpcDecimalBoundsAreTheEngineBounds() {
    assertThat(GrpcTypeConverter.MAX_DECIMAL_SCALE).isEqualTo(NumberUtils.MAX_DECIMAL_SCALE);
    assertThat(GrpcTypeConverter.MAX_DECIMAL_TEXT_LENGTH).isEqualTo(NumberUtils.MAX_DECIMAL_TEXT_LENGTH);
  }

  @Test
  void aDecimalOfTextBeyondTheBoundIsRefusedForADecimalProperty() {
    createDecimalType();
    final String tooLong = "1".repeat(GrpcTypeConverter.MAX_DECIMAL_TEXT_LENGTH + 1);
    for (final String text : new String[] { "1E-2001", "1E+2001", "1E-1000000", "1E+1000000", tooLong }) {
      final String what = text.length() > 20 ? text.length() + " characters" : text;
      assertRefused(create(text), what);
      assertThat(storedDecimals()).as("nothing is stored for %s", what).isEmpty();
    }
  }

  @Test
  void aDecimalOfTextAtTheBoundIsStoredForADecimalProperty() {
    createDecimalType();
    final String longest = "1".repeat(GrpcTypeConverter.MAX_DECIMAL_TEXT_LENGTH);
    final List<BigDecimal> expected = new ArrayList<>();
    for (final String text : new String[] { "1E-2000", "1E+2000", "123.45", longest }) {
      final Outcome<CreateRecordResponse> outcome = create(text);
      assertThat(outcome.error).as("%s is accepted", text).isNull();
      assertThat(outcome.values).as("%s is answered", text).hasSize(1);
      expected.add(new BigDecimal(text));
    }
    assertThat(storedDecimals()).usingElementComparator(BigDecimal::compareTo).containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  void textThatIsNotANumberIsStillRefusedAsInvalidArgument() {
    createDecimalType();
    assertRefused(create("not-a-number"), "malformed text");
    assertThat(storedDecimals()).isEmpty();
  }

  @Test
  void decimalsOfRealisticPrecisionStillWork() {
    // 38 digits, the widest a DECIMAL(38, s) column holds, and a scale of 18: well inside the bound
    final BigDecimal x = new BigDecimal(new BigInteger("12345678901234567890123456789012345678"), 18);
    assertThat(answer(query(GrpcTypeConverter.toGrpcValue(x)), "38 digits")).isEqualByComparingTo(x.add(BigDecimal.ONE));
  }

  @Test
  void aStoredDecimalBeyondTheRequestBoundIsStillReturned() {
    // The bound is on what a client sends: a decimal that reached a record another way must still be readable over gRPC
    createDecimalType();
    final BigDecimal wide = new BigDecimal(BigInteger.valueOf(7), GrpcTypeConverter.MAX_DECIMAL_SCALE + 1_000);
    final Database database = getServer(0).getDatabaseForOperator(getDatabaseName());
    database.transaction(() -> database.newDocument(TYPE).set("d", wide).save());

    final Outcome<ExecuteQueryResponse> outcome = run("select d from " + TYPE, null);
    assertThat(outcome.error).isNull();
    assertThat(outcome.values).hasSize(1);
    final GrpcDecimal d = outcome.values.getFirst().getResults(0).getRecords(0).getPropertiesOrThrow("d").getDecimalValue();
    assertThat(GrpcTypeConverter.toUnboundedBigDecimal(d)).isEqualTo(wide);
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private static GrpcValue decimal(final GrpcDecimal.Builder d) {
    return GrpcValue.newBuilder().setDecimalValue(d).build();
  }

  /** A positive unscaled value of exactly that many bytes. */
  private static ByteString unscaledOf(final int bytes) {
    final byte[] unscaled = new byte[bytes];
    unscaled[0] = 0x7f;
    return ByteString.copyFrom(unscaled);
  }

  private Outcome<ExecuteQueryResponse> query(final GrpcValue x) {
    return run("select :x + 1 as y", x);
  }

  private Outcome<ExecuteQueryResponse> run(final String sql, final GrpcValue x) {
    final ExecuteQueryRequest.Builder req = ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setQuery(sql);
    if (x != null)
      req.putParameters("x", x);
    final Outcome<ExecuteQueryResponse> outcome = new Outcome<>();
    service.executeQuery(req.build(), outcome);
    return outcome;
  }

  /** The {@code y} of the one row {@code select :x + 1 as y} answered. */
  private static BigDecimal answer(final Outcome<ExecuteQueryResponse> outcome, final String what) {
    assertThat(outcome.error).as("%s is accepted", what).isNull();
    assertThat(outcome.values).as("%s is answered", what).hasSize(1);
    final QueryResult result = outcome.values.getFirst().getResults(0);
    assertThat(result.getRecordsCount()).as("%s answers one row", what).isEqualTo(1);
    final GrpcValue y = result.getRecords(0).getPropertiesOrThrow("y");
    assertThat(y.hasDecimalValue()).as("%s answers a decimal", what).isTrue();
    // Unbounded, as a client reads it: 1E+2000 + 1 is 2,001 digits, wider than what a request may carry
    return GrpcTypeConverter.toUnboundedBigDecimal(y.getDecimalValue());
  }

  private static void assertRefused(final Outcome<?> outcome, final String what) {
    assertThat(outcome.values).as("%s is not answered", what).isEmpty();
    assertThat(outcome.error).as("%s is refused", what).isInstanceOf(StatusRuntimeException.class);
    assertThat(((StatusRuntimeException) outcome.error).getStatus().getCode()).as("%s is refused as invalid", what)
        .isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  private void createDecimalType() {
    final Database database = getServer(0).getDatabaseForOperator(getDatabaseName());
    database.getSchema().createDocumentType(TYPE).createProperty("d", BigDecimal.class);
  }

  private Outcome<CreateRecordResponse> create(final String decimalText) {
    final CreateRecordRequest req = CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setType(TYPE)
        .setRecord(GrpcRecord.newBuilder().putProperties("d", GrpcValue.newBuilder().setStringValue(decimalText).build())).build();
    final Outcome<CreateRecordResponse> outcome = new Outcome<>();
    service.createRecord(req, outcome);
    return outcome;
  }

  private List<BigDecimal> storedDecimals() {
    final Database database = getServer(0).getDatabaseForOperator(getDatabaseName());
    final List<BigDecimal> stored = new ArrayList<>();
    database.transaction(() -> database.iterateType(TYPE, false).forEachRemaining(r -> stored.add(r.asDocument().getDecimal("d"))));
    return stored;
  }

  private static final class Outcome<T> implements StreamObserver<T> {
    private final List<T> values = new ArrayList<>();
    private Throwable     error;

    @Override
    public void onNext(final T value) {
      values.add(value);
    }

    @Override
    public void onError(final Throwable t) {
      error = t;
    }

    @Override
    public void onCompleted() {
      // The answer is what onNext collected
    }
  }
}
