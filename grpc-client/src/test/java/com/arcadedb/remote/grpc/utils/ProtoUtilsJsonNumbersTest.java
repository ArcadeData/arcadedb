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
package com.arcadedb.remote.grpc.utils;

import com.arcadedb.server.grpc.GrpcValue;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A record that reaches the client inside a map, a list or a path is sent as JSON (logical type "json"). Its numbers must come back
 * as the HTTP client reads them: a DECIMAL keeps every digit instead of being rounded to a double.
 */
class ProtoUtilsJsonNumbersTest {

  @SuppressWarnings("unchecked")
  private static Map<String, Object> decode(final String json) {
    final GrpcValue value = GrpcValue.newBuilder().setBytesValue(ByteString.copyFromUtf8(json)).setLogicalType("json").build();
    return (Map<String, Object>) ProtoUtils.fromGrpcValue(value);
  }

  @Test
  void aDecimalOfMoreDigitsThanADoubleHoldsKeepsEveryDigit() {
    final Map<String, Object> map = decode("{\"d\":12345678901234567890.123456789}");
    assertThat(map.get("d")).isEqualTo(new BigDecimal("12345678901234567890.123456789"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void wholeNumbersAreLongsAndShortFractionsAreDoubles() {
    final Map<String, Object> map = decode("{\"a\":7,\"b\":9007199254740993,\"c\":-9223372036854775808,\"d\":1.5,\"e\":[1,2.25]}");
    assertThat(map.get("a")).isEqualTo(7L);
    assertThat(map.get("b")).isEqualTo(9007199254740993L);
    assertThat(map.get("c")).isEqualTo(Long.MIN_VALUE);
    assertThat(map.get("d")).isEqualTo(1.5D);
    assertThat((List<Object>) map.get("e")).containsExactly(1L, 2.25D);
  }

  @Test
  void aWholeNumberBeyondTheLongRangeKeepsEveryDigit() {
    assertThat(decode("{\"x\":123456789012345678901234567890}").get("x")).isEqualTo(new BigDecimal("123456789012345678901234567890"));
  }
}
