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
package com.arcadedb.server.http.handler.prometheus;

import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.Label;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.Sample;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.TimeSeries;
import com.arcadedb.server.http.handler.prometheus.PrometheusTypes.WriteRequest;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The metric names of an encoded remote write request are read without building its series: the names are the same ones the
 * decoded series answer, in the same order, and a message the decoder refuses is refused here too.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class WriteRequestMetricNamesTest {

  private static List<String> namesOf(final byte[] message) {
    final List<String> names = new ArrayList<>();
    WriteRequest.forEachMetricName(message, names::add);
    return names;
  }

  @Test
  void theNamesAreTheOnesOfTheDecodedSeriesInOrder() {
    final WriteRequest request = new WriteRequest(List.of(
        new TimeSeries(List.of(new Label("__name__", "cpu"), new Label("host", "a")), List.of(new Sample(1.0, 10), new Sample(2.0, 20))),
        new TimeSeries(List.of(new Label("host", "b"), new Label("__name__", "mem")), List.of(new Sample(3.0, 30))),
        new TimeSeries(List.of(new Label("host", "c")), List.of(new Sample(4.0, 40))),
        new TimeSeries(List.of(new Label("__name__", "cpu"), new Label("__name__", "second")), List.of())));
    final byte[] message = request.encode();

    final List<String> expected = new ArrayList<>();
    for (final TimeSeries series : WriteRequest.decode(message).getTimeSeries())
      expected.add(series.getMetricName());

    assertThat(namesOf(message)).isEqualTo(expected).containsExactly("cpu", "mem", null, "cpu");
  }

  @Test
  void aRequestWithNoSeriesHasNoName() {
    final ProtobufEncoder metadata = new ProtobufEncoder();
    metadata.writeString(2, "up");
    final ProtobufEncoder request = new ProtobufEncoder();
    request.writeSubMessage(3, metadata.toByteArray());

    assertThat(namesOf(request.toByteArray())).isEmpty();
    assertThat(namesOf(new byte[0])).isEmpty();
  }

  @Test
  void aMessageTheDecoderRefusesIsRefused() {
    final byte[] valid = new WriteRequest(List.of(new TimeSeries(List.of(new Label("__name__", "cpu")), List.of()))).encode();
    // a length-delimited field that declares more bytes than the message holds
    final byte[] declaresTooMuch = Arrays.copyOf(valid, valid.length + 2);
    declaresTooMuch[valid.length] = 0x0A;
    declaresTooMuch[valid.length + 1] = 0x7F;

    assertThatThrownBy(() -> WriteRequest.decode(declaresTooMuch)).isInstanceOf(IllegalStateException.class);

    final List<String> names = new ArrayList<>();
    assertThatThrownBy(() -> WriteRequest.forEachMetricName(declaresTooMuch, names::add)).isInstanceOf(IllegalStateException.class);
    assertThat(names).as("the names before the malformed field are handed over first").containsExactly("cpu");
  }
}
