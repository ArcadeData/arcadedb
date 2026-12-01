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

import com.arcadedb.server.http.RequestRefusedBeforeExecutionException;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The $double / $float markers the Java remote client sends for a NaN or infinite parameter, which a JSON number cannot be. */
class NonFiniteJsonMarkersTest {

  @Test
  @SuppressWarnings("unchecked")
  void markersDecodeIntoTheNonFiniteNumber() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("nan", Map.of("$double", "NaN"));
    in.put("inf", Map.of("$double", "PosInfinity"));
    in.put("ninf", Map.of("$double", "NegInfinity"));
    in.put("fnan", Map.of("$float", "NaN"));
    in.put("finf", Map.of("$float", "PosInfinity"));
    in.put("fninf", Map.of("$float", "NegInfinity"));
    in.put("nested", List.of(1.5d, Map.of("k", Map.of("$double", "NaN"))));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("nan")).isInstanceOf(Double.class);
    assertThat((Double) out.get("nan")).isNaN();
    assertThat(out.get("inf")).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(out.get("ninf")).isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(out.get("fnan")).isInstanceOf(Float.class);
    assertThat((Float) out.get("fnan")).isNaN();
    assertThat(out.get("finf")).isEqualTo(Float.POSITIVE_INFINITY);
    assertThat(out.get("fninf")).isEqualTo(Float.NEGATIVE_INFINITY);
    final List<Object> nested = (List<Object>) out.get("nested");
    assertThat(nested.get(0)).isEqualTo(1.5d);
    assertThat((Double) ((Map<String, Object>) nested.get(1)).get("k")).isNaN();
  }

  @Test
  void aMarkerThatIsNotOneOfTheThreeSpellingsIsRefused() {
    for (final Map<String, Object> marker : List.<Map<String, Object>>of(
        Map.of("$double", "nan"), Map.of("$double", "Infinity"), Map.of("$double", ""), Map.of("$double", 5), Map.of("$double", 1.5),
        Map.of("$float", "1.5"), Map.of("$float", List.of("NaN"))))
      assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(new LinkedHashMap<>(Map.of("p", marker))))
          .as(marker.toString())
          .isInstanceOf(RequestRefusedBeforeExecutionException.class);
  }
}
