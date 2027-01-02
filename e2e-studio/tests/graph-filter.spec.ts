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

test.describe('ArcadeDB Studio Graph Filters', () => {
  test('hides and restores a vertex type without removing anything from the graph', async ({ authenticatedHelper }) => {
    const helper = authenticatedHelper;
    const page = helper.page;

    await helper.executeQuery('SELECT FROM Beer LIMIT 5');
    await helper.waitForGraphReady();

    const hiddenCount = () => page.evaluate(() => globalCy.elements('.graph-filtered-out').length);
    const total = await page.evaluate(() => globalCy.elements().length);
    expect(total).toBeGreaterThan(0);

    // The panel lists the vertex types that are on the canvas, with visible/loaded counts
    await page.locator('#graphFilterBtn').click();
    await expect(page.locator('#graphFilterPanel')).toBeVisible();
    const row = page.locator('#graphFilterVertexTypes .graph-filter-row').first();
    await expect(row).toBeVisible();

    // Turning the type off hides its elements; they stay in the graph
    await row.locator('input[type="checkbox"]').uncheck();
    expect(await hiddenCount()).toBeGreaterThan(0);
    expect(await page.evaluate(() => globalCy.elements().length)).toBe(total);
    await expect(row.locator('.graph-filter-count')).toHaveText(/^0\/\d+$/);

    // Show all is reachable even though nothing is visible, and restores everything
    await expect(page.locator('#graphFilterShowAll')).toBeVisible();
    await page.locator('#graphFilterShowAll').click();
    expect(await hiddenCount()).toBe(0);
    await expect(row.locator('input[type="checkbox"]')).toBeChecked();
  });
});
