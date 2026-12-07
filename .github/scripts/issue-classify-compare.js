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
// The Haiku trial of .github/workflows/classify-issue.yml: the same classification on a cheaper
// model, run AFTER Sonnet's decision has been applied and never applied itself. This step only
// compares the two replies and writes the result to the run log and the job summary, so that the
// question "could Haiku do this?" is answered by a few days of real issues instead of a guess.
//
// It must never fail the job and never write to GitHub: a missing or unreadable Haiku result is a
// warning and a log line, nothing more.
//
// Tested by .github/scripts/tests/test-issue-workflow-scripts.js.

const { logSafe } = require("./issue-workflow-config.js");
const { readReply, decisionOf } = require("./issue-classify-reply.js");

// The summary is HTML: whatever came out of a model's reply is escaped before it goes in.
const html = (s) => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

module.exports = async ({ core }) => {
  const issue = Number(process.env.ISSUE_NUMBER);
  const audit = (msg) => core.info(`haiku-trial: issue=${issue}, ${msg}`);

  let sonnet;
  try {
    sonnet = decisionOf(readReply(process.env.EXECUTION_FILE));
  } catch (err) {
    core.warning(`haiku-trial: unreadable Sonnet result: ${err.message}`);
    audit("no_result (the Sonnet result could not be read)");
    return;
  }
  let haiku;
  try {
    haiku = decisionOf(readReply(process.env.HAIKU_EXECUTION_FILE));
  } catch (err) {
    core.warning(`haiku-trial: unreadable Haiku result: ${err.message}`);
    audit("no_result (the Haiku step produced nothing)");
    return;
  }

  const levelOf = (d) => (d.severityRequested || "-").toLowerCase();
  const labelsOf = (d) => [...new Set(d.requested.map((l) => l.toLowerCase()))].sort();
  const sonnetSeverity = levelOf(sonnet);
  const haikuSeverity = levelOf(haiku);
  const sonnetLabels = labelsOf(sonnet);
  const haikuLabels = labelsOf(haiku);
  const severityMatch = sonnetSeverity === haikuSeverity;
  const labelsMatch = sonnetLabels.join(",") === haikuLabels.join(",");

  audit(
    `sonnet_severity=${logSafe(sonnetSeverity, 40)}, haiku_severity=${logSafe(haikuSeverity, 40)}, ` +
      `severity_match=${severityMatch}, labels_match=${labelsMatch}, ` +
      `sonnet_labels=${logSafe(sonnetLabels.join("|"), 200)}, haiku_labels=${logSafe(haikuLabels.join("|"), 200)}`
  );

  try {
    await core.summary
      .addHeading("Haiku trial (compared, never applied)", 3)
      .addTable([
        [
          { data: "Issue", header: true },
          { data: "Sonnet", header: true },
          { data: "Haiku", header: true },
          { data: "Same level", header: true },
          { data: "Same labels", header: true },
        ],
        [
          `#${issue}`,
          html(`${logSafe(sonnetSeverity, 40)} / ${logSafe(sonnetLabels.join(", "), 200)}`),
          html(`${logSafe(haikuSeverity, 40)} / ${logSafe(haikuLabels.join(", "), 200)}`),
          severityMatch ? "yes" : "NO",
          labelsMatch ? "yes" : "NO",
        ],
      ])
      .write();
  } catch (err) {
    core.warning(`haiku-trial: could not write the job summary: ${err.message}`);
  }
};
