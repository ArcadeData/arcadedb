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
// Picks the issues one run of .github/workflows/classify-issue.yml works. The workflow runs every
// ten minutes instead of once per opened issue: a burst of reports (an automated scanner files
// dozens) used to start one run per report, each holding a runner job and a model call, queued behind
// everything else in the repository.
//
// Two lists go out as step outputs, JSON arrays of issue numbers:
//
//   classify  open issues of the last CLASSIFY_LOOKBACK_HOURS that a human opened and that carry no
//             triage level yet, oldest first, at most MAX_ISSUES_PER_CLASSIFY_RUN. "Worked" is the
//             level label itself, so a run that failed halfway is simply picked up again, and the
//             leftover of a burst waits for the next run instead of being skipped.
//   sponsor   issues that arrived, or were reopened, since the last successful run of this workflow.
//             The sponsor check is idempotent and cheap, so it needs no label to say it was done.
//
// A workflow_dispatch with an issue number works exactly that one issue, for both lists, as before.
// Without a number it is a manual catch-up, and LOOKBACK_HOURS (at most a week) widens the window.
//
// Every filter fails toward "leave the issue alone": a skipped issue is picked up by the next run
// or the next manual catch-up, while a wrong pick costs a model call.
//
// Tested by .github/scripts/tests/test-issue-workflow-scripts.js.

const {
  severityOf,
  CLASSIFY_WORKFLOW_FILE,
  CLASSIFY_LOOKBACK_HOURS,
  MAX_ISSUES_PER_CLASSIFY_RUN,
  SPONSOR_FALLBACK_HOURS,
  MAX_SPONSOR_ISSUES_PER_RUN,
} = require("./issue-workflow-config.js");

const HOUR = 3600 * 1000;
const MAX_LOOKBACK_HOURS = 168;

module.exports = async ({ github, context, core }) => {
  const { owner, repo } = context.repo;
  const eventName = process.env.EVENT_NAME;
  const issueInput = (process.env.ISSUE_NUMBER || "").trim();

  const fmt = (numbers) => (numbers.length === 0 ? "-" : numbers.map((n) => `#${n}`).join("|"));
  const out = (classify, sponsor, extra = "") => {
    core.setOutput("classify", JSON.stringify(classify));
    core.setOutput("sponsor", JSON.stringify(sponsor));
    core.info(`classify-select: ${extra}classify=${fmt(classify)}, sponsor=${fmt(sponsor)}`);
  };

  if (eventName === "workflow_dispatch" && issueInput !== "") {
    if (!/^[1-9][0-9]{0,8}$/.test(issueInput)) {
      core.warning("classify-select: the issue number is not a number, nothing to do");
      out([], []);
      return;
    }
    const n = Number(issueInput);
    out([n], [n], "one issue by dispatch, ");
    return;
  }

  const now = Date.now();
  const asked = Number(process.env.LOOKBACK_HOURS);
  const lookbackHours =
    Number.isFinite(asked) && asked > 0
      ? Math.min(asked, MAX_LOOKBACK_HOURS)
      : CLASSIFY_LOOKBACK_HOURS;
  const lookbackStart = now - lookbackHours * HOUR;

  // The previous successful run is the one before this run, whatever its trigger. Its start, not its
  // end, is the watermark: an issue that arrived while it was running was not in its list.
  let watermark = now - SPONSOR_FALLBACK_HOURS * HOUR;
  try {
    const { data } = await github.rest.actions.listWorkflowRuns({
      owner,
      repo,
      workflow_id: CLASSIFY_WORKFLOW_FILE,
      status: "success",
      per_page: 10,
    });
    const previous = (data.workflow_runs || []).find((r) => r.id !== context.runId);
    if (previous && Number.isFinite(Date.parse(previous.run_started_at)))
      watermark = Date.parse(previous.run_started_at);
  } catch (err) {
    core.warning(`classify-select: could not read the previous runs, using the fallback window: ${err.message}`);
  }

  let issues;
  try {
    issues = await github.paginate(github.rest.issues.listForRepo, {
      owner,
      repo,
      state: "open",
      since: new Date(Math.min(lookbackStart, watermark)).toISOString(),
      sort: "created",
      direction: "asc",
      per_page: 100,
    });
  } catch (err) {
    core.warning(`classify-select: could not list the issues: ${err.message}`);
    out([], []);
    return;
  }

  const human = (i) =>
    !i.pull_request && i.user?.type === "User" && !String(i.user?.login ?? "").endsWith("[bot]");
  const created = (i) => Date.parse(i.created_at);
  const byCreated = (a, b) => created(a) - created(b);

  const classify = issues
    .filter(
      (i) =>
        human(i) &&
        created(i) >= lookbackStart &&
        severityOf((i.labels || []).map((l) => (typeof l === "string" ? l : l.name))) === null
    )
    .sort(byCreated)
    .slice(0, MAX_ISSUES_PER_CLASSIFY_RUN)
    .map((i) => i.number);

  const sponsor = new Set(
    issues.filter((i) => human(i) && created(i) > watermark).map((i) => i.number)
  );
  try {
    const events = await github.paginate(github.rest.issues.listEventsForRepo, {
      owner,
      repo,
      per_page: 100,
    });
    for (const e of events)
      if (e.event === "reopened" && Date.parse(e.created_at) > watermark && e.issue && !e.issue.pull_request)
        sponsor.add(e.issue.number);
  } catch (err) {
    core.warning(`classify-select: could not read the reopened events: ${err.message}`);
  }

  out(
    classify,
    [...sponsor].sort((a, b) => a - b).slice(0, MAX_SPONSOR_ISSUES_PER_RUN),
    `lookback=${lookbackHours}h, `
  );
};
