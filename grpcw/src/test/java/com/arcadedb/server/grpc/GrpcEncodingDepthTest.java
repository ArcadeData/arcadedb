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

import com.arcadedb.database.RID;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * Issue #14141: the depth a {@link GrpcEncodingBudget} lets the value encoder reach is the depth a protobuf decoder reads, no less
 * and no more. The authority is the decoder itself: every value is encoded once with no depth limit, placed in the response it
 * goes out in and parsed, and the encoder must refuse exactly the values that do not parse.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class GrpcEncodingDepthTest {

  /** A response and the depth it places the value of a record's property at. */
  private enum Response {
    EXECUTE_QUERY(GrpcEncodingBudget.EXECUTE_QUERY_VALUE_DEPTH) {
      @Override
      byte[] holding(final GrpcValue value) {
        return ExecuteQueryResponse.newBuilder()
            .addResults(QueryResult.newBuilder().addRecords(GrpcRecord.newBuilder().putProperties("p", value))).build().toByteArray();
      }

      @Override
      void parse(final byte[] bytes) throws InvalidProtocolBufferException {
        ExecuteQueryResponse.parseFrom(bytes);
      }
    },
    STREAM_QUERY(GrpcEncodingBudget.RECORD_VALUE_DEPTH) {
      @Override
      byte[] holding(final GrpcValue value) {
        return QueryResult.newBuilder().addRecords(GrpcRecord.newBuilder().putProperties("p", value)).build().toByteArray();
      }

      @Override
      void parse(final byte[] bytes) throws InvalidProtocolBufferException {
        QueryResult.parseFrom(bytes);
      }
    },
    EXECUTE_COMMAND(GrpcEncodingBudget.RECORD_VALUE_DEPTH) {
      @Override
      byte[] holding(final GrpcValue value) {
        return ExecuteCommandResponse.newBuilder().addRecords(GrpcRecord.newBuilder().putProperties("p", value)).build().toByteArray();
      }

      @Override
      void parse(final byte[] bytes) throws InvalidProtocolBufferException {
        ExecuteCommandResponse.parseFrom(bytes);
      }
    },
    LOOKUP_BY_RID(GrpcEncodingBudget.RECORD_VALUE_DEPTH) {
      @Override
      byte[] holding(final GrpcValue value) {
        return LookupByRidResponse.newBuilder().setRecord(GrpcRecord.newBuilder().putProperties("p", value)).build().toByteArray();
      }

      @Override
      void parse(final byte[] bytes) throws InvalidProtocolBufferException {
        LookupByRidResponse.parseFrom(bytes);
      }
    };

    final int valueDepth;

    Response(final int valueDepth) {
      this.valueDepth = valueDepth;
    }

    abstract byte[] holding(GrpcValue value);

    abstract void parse(byte[] bytes) throws InvalidProtocolBufferException;

    /** What a client does with the bytes: its parser stops at 100 levels of messages. */
    boolean isReadable(final GrpcValue value) {
      try {
        parse(holding(value));
        return true;
      } catch (final InvalidProtocolBufferException tooDeep) {
        assertThat(tooDeep).hasMessageContaining("too many levels of nesting");
        return false;
      }
    }

    GrpcEncodingBudget budget() {
      return GrpcEncodingBudget.ofDefault().valuesAt(valueDepth);
    }
  }

  private static final Map<String, UnaryOperator<Object>> CONTAINERS = containers();

  private static Map<String, UnaryOperator<Object>> containers() {
    final Map<String, UnaryOperator<Object>> containers = new LinkedHashMap<>();
    containers.put("map", value -> {
      final Map<String, Object> map = new LinkedHashMap<>();
      map.put("a", value);
      return map;
    });
    containers.put("list", Collections::singletonList);
    containers.put("array", value -> new Object[] { value });
    // what out() and in() answer: an Iterable that is not a Collection
    containers.put("iterable", value -> (Iterable<Object>) () -> Collections.singletonList(value).iterator());
    return containers;
  }

  /** A leaf with no message of its own, leaves that are one (a decimal, a timestamp, a link), and containers that hold nothing. */
  private static List<Object> leaves() {
    final List<Object> leaves = new ArrayList<>();
    leaves.add(1);
    leaves.add("text");
    leaves.add(null);
    leaves.add(new BigDecimal("1.5"));
    leaves.add(LocalDateTime.of(2026, 12, 1, 10, 0));
    leaves.add(new RID(1, 2));
    leaves.add(new LinkedHashMap<String, Object>());
    leaves.add(new ArrayList<>());
    leaves.add(new float[] { 1.0f });
    return leaves;
  }

  private static Object nested(final Object leaf, final int levels, final UnaryOperator<Object> container) {
    Object value = leaf;
    for (int i = 0; i < levels; i++)
      value = container.apply(value);
    return value;
  }

  /** The value as the encoder writes it when nothing stops it: what the decoder is asked about. */
  private static GrpcValue unlimited(final Object value) {
    return GrpcTypeConverter.toGrpcValue(value, GrpcEncodingBudget.ofDefault().valuesAt(-1_000_000));
  }

  private static boolean isEncoded(final Object value, final GrpcEncodingBudget budget) {
    final StatusRuntimeException refusal = catchThrowableOfType(StatusRuntimeException.class,
        () -> GrpcTypeConverter.toGrpcValue(value, budget));
    if (refusal == null)
      return true;
    assertThat(refusal.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(refusal.getStatus().getDescription()).contains("nested too deeply").contains("100");
    return false;
  }

  @Test
  void theEncoderRefusesExactlyWhatAClientCannotParse() {
    for (final Response response : Response.values())
      for (final Map.Entry<String, UnaryOperator<Object>> container : CONTAINERS.entrySet())
        for (final Object leaf : leaves()) {
          int encoded = 0;
          int refused = 0;
          for (int levels = 25; levels <= 55; levels++) {
            final Object value = nested(leaf, levels, container.getValue());
            final boolean readable = response.isReadable(unlimited(value));
            assertThat(isEncoded(value, response.budget())).as("%s: %d levels of %s around %s", response, levels, container.getKey(),
                leaf == null ? "null" : leaf.getClass().getSimpleName()).isEqualTo(readable);
            if (readable)
              encoded++;
            else
              refused++;
          }
          // the scan still reaches both sides of the decoder's limit: a range that stopped crossing it would compare nothing
          assertThat(encoded).as("%s, %s: levels a client reads", response, container.getKey()).isPositive();
          assertThat(refused).as("%s, %s: levels a client cannot read", response, container.getKey()).isPositive();
        }
  }

  @Test
  void aMapIsReadDownTo32LevelsAndAListDownTo48() {
    final UnaryOperator<Object> map = CONTAINERS.get("map");
    final UnaryOperator<Object> list = CONTAINERS.get("list");
    for (final Response response : Response.values()) {
      assertThat(isEncoded(nested(1, 32, map), response.budget())).as("%s: 32 maps", response).isTrue();
      assertThat(isEncoded(nested(1, 33, map), response.budget())).as("%s: 33 maps", response).isFalse();
      assertThat(isEncoded(nested(1, 48, list), response.budget())).as("%s: 48 lists", response).isTrue();
      assertThat(isEncoded(nested(1, 49, list), response.budget())).as("%s: 49 lists", response).isFalse();
    }
  }

  @Test
  void aResponseThatHoldsItsRecordsItselfReadsOneLevelMore() {
    // 48 lists around a decimal: the decimal is a message of its own, at level 101 of an ExecuteQueryResponse and 100 of the others
    final Object value = nested(new BigDecimal("1.5"), 48, CONTAINERS.get("list"));

    assertThat(isEncoded(value, Response.EXECUTE_QUERY.budget())).isFalse();
    for (final Response response : List.of(Response.STREAM_QUERY, Response.EXECUTE_COMMAND, Response.LOOKUP_BY_RID)) {
      assertThat(isEncoded(value, response.budget())).as("%s", response).isTrue();
      assertThat(response.isReadable(GrpcTypeConverter.toGrpcValue(value, response.budget()))).as("%s", response).isTrue();
    }
  }

  @Test
  void aBudgetStartsWhereAnExecuteQueryResponsePlacesAValue() {
    // the deepest any response places one: a budget nobody told otherwise must not let through what that response cannot carry
    final Object value = nested(new BigDecimal("1.5"), 48, CONTAINERS.get("list"));

    assertThat(isEncoded(value, GrpcEncodingBudget.ofDefault())).isFalse();
    assertThat(isEncoded(nested(new BigDecimal("1.5"), 47, CONTAINERS.get("list")), GrpcEncodingBudget.ofDefault())).isTrue();
  }

  @Test
  void aRefusedValueLeavesTheBudgetAtTheDepthItStartedFrom() {
    final UnaryOperator<Object> map = CONTAINERS.get("map");
    final GrpcEncodingBudget budget = Response.EXECUTE_QUERY.budget();

    assertThat(isEncoded(nested(1, 40, map), budget)).isFalse();

    // the levels the refused value had opened are closed again: the next value is measured from the root, not from where it stopped
    assertThat(isEncoded(nested(1, 32, map), budget)).isTrue();
    assertThat(isEncoded(nested(1, 33, map), budget)).isFalse();
    assertThat(isEncoded(nested(1, 32, map), budget)).isTrue();
  }

  @Test
  void aValueEncodedAfterAnotherIsMeasuredFromTheSameDepth() {
    // siblings share a budget: the levels of the first are not charged to the second
    final Map<String, Object> row = new LinkedHashMap<>();
    for (int i = 0; i < 10; i++)
      row.put("p" + i, nested(1, 31, CONTAINERS.get("map")));

    final GrpcEncodingBudget budget = Response.EXECUTE_QUERY.budget();
    assertThat(isEncoded(row, budget)).isTrue();
    assertThat(Response.EXECUTE_QUERY.isReadable(GrpcTypeConverter.toGrpcValue(row, Response.EXECUTE_QUERY.budget()))).isTrue();
  }
}
