/**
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
*/

import { test, expect } from '../fixtures/test-fixtures';

// The split view shows the result Table and Graph side by side and links them through the record id: selecting a row
// selects the graph element with the same @rid, and selecting a graph element highlights its row.
test.describe('ArcadeDB Studio split view', () => {
  test('links the table rows and the graph elements through the record id', async ({ graphReady }) => {
    const { helper } = graphReady;
    const page = helper.page;

    const toggle = page.locator('#split-view-toggle');
    await expect(toggle).toBeVisible();
    await toggle.click();

    // Both panes are on screen at once
    await expect(page.locator('#queryResultPanes')).toHaveClass(/split-view-on/);
    await expect(page.locator('#graph')).toBeVisible();
    await expect(page.locator('#result tbody tr').first()).toBeVisible();

    const nodeCountBefore = await page.evaluate(() => globalThis.globalCy!.nodes().length);

    // A click on a row (outside the RID link) selects the node with that record id
    const rows = page.locator('#result tbody tr');
    const secondRid = (await rows.nth(1).locator('td').first().innerText()).trim();
    await rows.nth(1).locator('td').nth(1).click();
    await expect
      .poll(() => page.evaluate(() => globalThis.globalCy!.elements(':selected').map((e) => e.id())))
      .toEqual([secondRid]);
    await expect(page.locator('#result tbody tr.split-view-row')).toHaveCount(1);

    // Selecting another element in the graph highlights its row
    const fourthRid = (await rows.nth(3).locator('td').first().innerText()).trim();
    await page.evaluate((rid) => {
      const cy = globalThis.globalCy!;
      cy.$(':selected').unselect();
      cy.getElementById(rid).select();
    }, fourthRid);
    const highlighted = page.locator('#result tbody tr.split-view-row');
    await expect(highlighted).toHaveCount(1);
    await expect(highlighted.locator('td').first()).toHaveText(fourthRid);
    await expect(page.locator('#splitViewStatus')).toBeVisible();

    // Leaving the split view keeps the graph as it was
    await toggle.click();
    await expect(page.locator('#queryResultPanes')).not.toHaveClass(/split-view-on/);
    await expect(page.locator('#graph')).toBeVisible();
    expect(await page.evaluate(() => globalThis.globalCy!.nodes().length)).toBe(nodeCountBefore);
  });
});
