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
package com.arcadedb.mcp.tools;

import com.arcadedb.mcp.MCPToolArgumentException;
import com.arcadedb.query.search.CitationChecker;
import com.arcadedb.query.search.VectorLeg;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CheckCitationsToolTest {

  @Test
  void aCitationTheSearchNeverReturnedIsReportedInvalid() {
    final JSONObject result = CheckCitationsTool.execute(new JSONObject()
        .put("answer", "Returns are accepted for 30 days [1]. Gift cards are excluded [9].")
        .put("evidence", new JSONArray().put(1)));

    assertThat(result.getJSONArray("cited").toList()).containsExactly(1);
    assertThat(result.getJSONArray("invalid").toList()).containsExactly(9);
    assertThat(result.getBoolean("grounded")).isFalse();
  }

  @Test
  void anAnswerCitingNothingAgainstNoEvidenceIsNotGrounded() {
    final JSONObject result = CheckCitationsTool.execute(new JSONObject().put("answer", "I do not know.").put("evidence", new JSONArray()));

    assertThat(result.getBoolean("grounded")).isFalse();
    assertThat(result.getInt("evidenceCount")).isZero();
  }

  @Test
  void anArgumentOfTheWrongShapeIsRefusedAsAnArgumentFault() {
    assertThatThrownBy(() -> CheckCitationsTool.execute(new JSONObject().put("evidence", new JSONArray())))
        .isInstanceOf(MCPToolArgumentException.class).hasMessageContaining("'answer'");
    assertThatThrownBy(() -> CheckCitationsTool.execute(new JSONObject().put("answer", "x")))
        .isInstanceOf(MCPToolArgumentException.class).hasMessageContaining("'evidence'");
    assertThatThrownBy(() -> CheckCitationsTool.execute(new JSONObject().put("answer", "x").put("evidence", "1")))
        .isInstanceOf(MCPToolArgumentException.class);
    assertThatThrownBy(() -> CheckCitationsTool.execute(new JSONObject().put("answer", "x").put("evidence", new JSONArray().put("1"))))
        .isInstanceOf(MCPToolArgumentException.class);
    assertThatThrownBy(() -> CheckCitationsTool.execute(new JSONObject().put("answer", "x").put("evidence", new JSONArray().put(1.5))))
        .isInstanceOf(MCPToolArgumentException.class);
  }

  @Test
  void anAnswerOrAnEvidenceListPastItsBoundIsRefused() {
    assertThatThrownBy(() -> CheckCitationsTool.execute(new JSONObject()
        .put("answer", "x".repeat(CitationChecker.MAX_ANSWER_CHARS + 1)).put("evidence", new JSONArray())))
        .isInstanceOf(MCPToolArgumentException.class).hasMessageContaining(String.valueOf(CitationChecker.MAX_ANSWER_CHARS));

    final JSONArray tooMany = new JSONArray();
    for (int i = 1; i <= VectorLeg.MAX_K + 1; i++)
      tooMany.put(i);
    assertThatThrownBy(() -> CheckCitationsTool.execute(new JSONObject().put("answer", "x [1]").put("evidence", tooMany)))
        .isInstanceOf(MCPToolArgumentException.class).hasMessageContaining(String.valueOf(VectorLeg.MAX_K));
  }
}
