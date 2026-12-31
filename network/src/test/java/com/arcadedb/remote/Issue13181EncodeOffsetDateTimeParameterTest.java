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
package com.arcadedb.remote;

import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13181: an {@link OffsetDateTime} parameter went on the wire as a bare epoch-millis number, because the encoder had no
 * arm for it and the JSON serializer writes a temporal with an epoch form as one. It now travels as the {@code $zonedDateTime}
 * marker the server already decodes, with the offset as the zone and the nanoseconds kept.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue13181EncodeOffsetDateTimeParameterTest {

  private static final OffsetDateTime ODT = OffsetDateTime.of(2024, 2, 29, 13, 14, 15, 123456789, ZoneOffset.ofHours(2));

  @Test
  void offsetDateTimeBecomesAZonedMarker() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("odt", ODT);

    final Map<String, Object> out = RemoteHttpComponent.encodeParameters(in);

    assertThat(out.get("odt")).isEqualTo(Map.of("$zonedDateTime", "2024-02-29T13:14:15.123456789+02:00"));
  }

  @Test
  void theMarkerTextParsesBackToTheSameInstantAndOffset() {
    @SuppressWarnings("unchecked")
    final Map<String, Object> marker = (Map<String, Object>) RemoteHttpComponent.encodeParameter(ODT);
    // The server decodes the marker with ZonedDateTime::parse
    final ZonedDateTime decoded = ZonedDateTime.parse((String) marker.get("$zonedDateTime"));

    assertThat(decoded.toOffsetDateTime()).isEqualTo(ODT);
    assertThat(decoded.getZone()).isEqualTo(ZoneOffset.ofHours(2));
  }

  @Test
  void offsetDateTimeNestedInACollectionIsEncodedToo() {
    final Object out = RemoteHttpComponent.encodeParameter(List.of(ODT, Map.of("at", ODT)));

    final Map<String, Object> marker = Map.of("$zonedDateTime", "2024-02-29T13:14:15.123456789+02:00");
    assertThat(out).isEqualTo(List.of(marker, Map.of("at", marker)));
  }
}
