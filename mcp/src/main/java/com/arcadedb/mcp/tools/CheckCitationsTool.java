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

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * MCP {@code check_citations} tool: checks the {@code [n]} citations of a draft answer against the evidence numbers a
 * {@code hybrid_search} with {@code evidence} returned. It reads no database and holds no state: the caller passes the numbers it
 * was given, so it checks the answer against what the caller says it retrieved, and checks references only ({@link CitationChecker}).
 */
public class CheckCitationsTool {
  public static JSONObject getDefinition() {
    return new JSONObject()
        .put("name", "check_citations")
        .put("annotations", MCPToolUtils.annotations("Check citations", true, false, true, false))
        .put("description",
            """
            Check the [n] citations of a draft answer against the numbered evidence a hybrid_search with 'evidence' returned. \
            Every number the answer cites must be one of the evidence numbers you pass: 'cited' lists those that resolve, \
            'invalid' those that point at nothing, and 'malformed' markers that cannot be read, such as a backwards range. \
            'grounded' is true when the answer cites at least one passage and every marker resolves. This checks references, \
            not truth: it does not read the passages, so an answer that cites a real passage for a claim the passage does not \
            make still passes. Fix or remove an invalid citation before replying, and abstain when no passage supports the answer.""")
        .put("inputSchema", new JSONObject()
            .put("type", "object")
            .put("properties", new JSONObject()
                .put("answer", new JSONObject()
                    .put("type", "string")
                    .put("description",
                        "The draft answer, citing evidence as [1], [1, 4] or [2-5]. At most " + CitationChecker.MAX_ANSWER_CHARS
                            + " characters"))
                .put("evidence", new JSONObject()
                    .put("type", "array")
                    .put("maxItems", VectorLeg.MAX_K)
                    .put("items", new JSONObject().put("type", "integer").put("minimum", 1))
                    .put("description", "The 'n' of every evidence item the search returned. Pass [] when it returned none")))
            .put("required", new JSONArray().put("answer").put("evidence")));
  }

  public static JSONObject execute(final JSONObject args) {
    final String answer = MCPToolUtils.optionalString(args, "answer", null);
    if (answer == null)
      throw new MCPToolArgumentException("'answer' is required");
    final int[] numbers = MCPToolUtils.optionalIntArray(args, "evidence", "'evidence' must be an array of evidence numbers");
    if (numbers == null)
      throw new MCPToolArgumentException("'evidence' is required: the numbers the search returned, or [] when it returned none");
    if (numbers.length > VectorLeg.MAX_K)
      throw new MCPToolArgumentException("'evidence' has more than " + VectorLeg.MAX_K + " items, the most a search returns");

    final Set<Integer> evidence = new HashSet<>(numbers.length * 2);
    for (final int number : numbers)
      evidence.add(number);

    final CitationChecker.Result result;
    try {
      result = CitationChecker.check(answer, evidence);
    } catch (final IllegalArgumentException e) {
      throw new MCPToolArgumentException(e.getMessage());
    }

    return new JSONObject()
        .put("grounded", result.grounded())
        .put("cited", new JSONArray(result.cited()))
        .put("invalid", new JSONArray(result.invalid()))
        .put("malformed", new JSONArray(result.malformed()))
        .put("evidenceCount", evidence.size())
        .put("count", result.cited().size() + result.invalid().size());
  }
}
