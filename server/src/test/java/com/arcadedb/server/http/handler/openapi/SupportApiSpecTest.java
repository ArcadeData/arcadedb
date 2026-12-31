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
package com.arcadedb.server.http.handler.openapi;

import io.swagger.v3.oas.models.media.Schema;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The request bodies of the support routes against what {@code SupportService} and {@code SupportPeerQuery} accept. The sweeps
 * missed this contributor, and three members were declared as an object with no properties: for two of them the server refuses
 * anything but a list, so a generated client could not send a valid request.
 */
class SupportApiSpecTest {
  private final Map<String, Schema> schemas = OpenApiContributors.components(OpenApiContributors.contribute(new SupportApiSpec()));

  @Test
  void theSweepsReachTheSupportContributor() {
    assertThat(OpenApiContributors.all()).as("the contributors of OpenApiSpecGenerator").hasAtLeastOneElementOfType(SupportApiSpec.class);
  }

  @Test
  void theScreenshotsOfACommentAreAListOfIds() {
    final Schema<?> screenshots = property("SupportCommentRequest", "screenshots");
    assertThat(screenshots.getType()).isEqualTo("array");
    assertThat(screenshots.getItems().getType()).isEqualTo("string");
  }

  @Test
  void severalAnswersAreAListOfAnswersThatNameTheirRequest() {
    final Schema<?> responses = property("SupportAnswersRequest", "responses");
    assertThat(responses.getType()).isEqualTo("array");
    assertThat(responses.getItems().get$ref()).isEqualTo("#/components/schemas/SupportAnswerItem");
    assertThat(required("SupportAnswerItem")).containsExactlyInAnyOrder("requestId", "outcome");
  }

  @Test
  void theResultOfAnAnswerDeclaresItsTable() {
    final Schema<?> result = property("SupportAnswerRequest", "result");
    assertThat(result.getProperties()).containsOnlyKeys("columns", "rows", "truncated", "masked");
    assertThat(result.getProperties().get("rows").getItems().getType()).as("a row is a list of values").isEqualTo("array");
  }

  @Test
  void aPeerQueryRequiresWhatTheServerRefusesToRunWithout() {
    assertThat(required("SupportPeerQueryRequest")).containsExactlyInAnyOrder("database", "language", "statement");
  }

  @Test
  void anIssueAndMoreFilesTakeScreenshotsAsACommentDoes() {
    for (final String request : List.of("SupportCreateIssueRequest", "SupportAttachRequest")) {
      final Schema<?> screenshots = property(request, "screenshots");
      assertThat(screenshots).as(request).isNotNull();
      assertThat(screenshots.getType()).as(request).isEqualTo("array");
    }
  }

  @Test
  void onlyWhatHasNoDefaultIsRequired() {
    assertThat(required("SupportCreateIssueRequest")).as("severity defaults to S3").containsExactly("title");
    assertThat(required("SupportAttachRequest")).as("a preview, screenshots or both").isNullOrEmpty();
  }

  @Test
  void theAnswersOfTheConnectionAndOfThePeersAreDeclared() {
    assertThat(required("SupportConnectCode")).containsExactlyInAnyOrder("userCode", "verifyUrl", "expiresIn");
    assertThat(required("SupportConnectStatus")).as("the others depend on the state").containsExactly("status");
    assertThat(required("SupportPeers")).containsExactlyInAnyOrder("ha", "peers");
    assertThat(required("SupportPeerQueryResult")).containsExactlyInAnyOrder("ha", "nodes");
    assertThat(required("SupportPeerQueryNode")).as("records and error exclude each other").containsExactlyInAnyOrder("node", "status");
  }

  private List<String> required(final String component) {
    return ((Schema<?>) schemas.get(component)).getRequired();
  }

  private Schema<?> property(final String component, final String name) {
    return (Schema<?>) schemas.get(component).getProperties().get(name);
  }
}
