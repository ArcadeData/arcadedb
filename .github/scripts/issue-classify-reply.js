//
// Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
// SPDX-License-Identifier: Apache-2.0
//
// Reads the classifier's reply and the decision at its end, for issue-classify-apply.js (which
// applies it) and issue-classify-compare.js (which only compares it with another model's).
//
// The reply is what a model wrote after reading untrusted issue text, so this module only
// extracts: it validates nothing against GitHub. Whoever acts on a decision does that.
//
// Tested by .github/scripts/tests/test-issue-workflow-scripts.js.

const fs = require("fs");

/**
 * The text of the classifier's last reply. The execution log is the JSON array of SDK messages:
 * the final `result` message carries Claude's last reply; fall back to the last assistant text
 * block. Throws when the file cannot be read or parsed.
 */
const readReply = (file) => {
  let text = "";
  const raw = JSON.parse(fs.readFileSync(file, "utf8"));
  const messages = Array.isArray(raw) ? raw : [raw];
  for (const m of messages) {
    if (m?.type === "result" && typeof m.result === "string") text = m.result;
    else if (m?.type === "assistant" && Array.isArray(m.message?.content)) {
      for (const c of m.message.content)
        if (c?.type === "text" && typeof c.text === "string") text = c.text;
    }
  }
  return text;
};

const clean = (s) => s.trim().replace(/^[`"']|[`"']$/g, "");

/**
 * The LABELS: and SEVERITY: lines of a reply. The last one of each wins, so a line quoted from
 * the issue body earlier in the reply cannot outrank the decision Claude ends on. A line that is
 * missing is null; "none" and empty entries are not labels.
 */
const decisionOf = (text) => {
  const lastLine = (keyword) => {
    const m = [...text.matchAll(new RegExp(`^\\s*${keyword}:\\s*(.*)$`, "gim"))];
    return m.length === 0 ? null : m[m.length - 1][1];
  };
  const labelsLine = lastLine("LABELS");
  const severityLine = lastLine("SEVERITY");
  const requested = (labelsLine ?? "")
    .split(",")
    .map(clean)
    .filter((s) => s.length > 0 && s.toLowerCase() !== "none");
  const severityRequested = severityLine === null ? "" : clean(severityLine);
  return { labelsLine, severityLine, requested, severityRequested };
};

module.exports = { readReply, decisionOf };
