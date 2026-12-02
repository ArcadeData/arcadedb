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

import com.arcadedb.server.grpc.GrpcTemporalCodec;
import com.arcadedb.server.grpc.GrpcValue;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13181, gRPC side: the shared temporal encoder had no arm for {@link OffsetDateTime}, so {@link ProtoUtils} sent it as an
 * untagged {@code string_value} the server bound as a plain String. It now travels tagged {@code zoned_datetime}, the offset
 * being the zone, and decodes as the {@link ZonedDateTime} of the same instant and offset.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue13181ProtoUtilsOffsetDateTimeTest {

  @Test
  void offsetDateTimeIsEncodedTaggedAsAZonedDateTime() {
    final OffsetDateTime odt = OffsetDateTime.of(2024, 2, 29, 13, 14, 15, 123456789, ZoneOffset.ofHours(2));

    final GrpcValue encoded = ProtoUtils.toGrpcValue(odt);

    assertThat(encoded.getKindCase()).isEqualTo(GrpcValue.KindCase.STRING_VALUE);
    assertThat(encoded.getLogicalType()).isEqualTo(GrpcTemporalCodec.ZONED_DATETIME);
    assertThat(encoded.getStringValue()).isEqualTo("2024-02-29T13:14:15.123456789+02:00");

    final Object decoded = ProtoUtils.fromGrpcValue(encoded);
    assertThat(decoded).isEqualTo(odt.toZonedDateTime());
    assertThat(((ZonedDateTime) decoded).toOffsetDateTime()).isEqualTo(odt);
  }

  @Test
  void theSharedCodecHandlesOffsetDateTime() {
    assertThat(GrpcTemporalCodec.encode(OffsetDateTime.of(2024, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC))).isNotNull();
  }
}
