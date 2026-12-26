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
import type { Page } from '@playwright/test';

test.describe('ArcadeDB Studio Add to graph', () => {
  const addButton = (page: Page) => page.locator('[data-testid="add-to-graph-button"]');
  const nodeCount = (page: Page) => page.evaluate(() => globalCy.nodes().length);
  const nodeIds = (page: Page) => page.evaluate(() => globalCy.nodes().map((n) => n.id()));
  const clearToasts = (page: Page) => page.evaluate(() => document.querySelectorAll('#toastContainer .studio-toast').forEach((t) => t.remove()));
  const setQuery = (page: Page, query: string) => page.evaluate((q) => (globalThis as unknown as { editor: { setValue(text: string): void } }).editor.setValue(q), query);

  test('should add the result of a second query to the graph without replacing it', async ({ authenticatedHelper }) => {
    const helper = authenticatedHelper;
    const page = helper.page;

    await helper.executeQuery('SELECT FROM Beer LIMIT 3');
    expect(await nodeCount(page)).toBe(3);
    const firstIds = await nodeIds(page);

    // The second query overlaps the first: its first three Beers are already on the canvas
    await expect(addButton(page)).toBeEnabled();
    await setQuery(page, 'SELECT FROM Beer LIMIT 6');
    await clearToasts(page);
    await addButton(page).click();

    await expect.poll(() => nodeCount(page), { timeout: 15000 }).toBe(6);
    const mergedIds = await nodeIds(page);
    expect(mergedIds).toEqual(expect.arrayContaining(firstIds));
    expect(new Set(mergedIds).size).toBe(6);
    await expect(page.locator('#toastContainer .studio-toast').filter({ hasText: 'Added 3 vertices' })).toBeVisible();
  });

  test('should say nothing was new when the result is already in the graph', async ({ authenticatedHelper }) => {
    const helper = authenticatedHelper;
    const page = helper.page;

    await helper.executeQuery('SELECT FROM Beer LIMIT 3');
    const before = await nodeIds(page);

    await clearToasts(page);
    await addButton(page).click();

    await expect(page.locator('#toastContainer .studio-toast').filter({ hasText: 'Nothing new' })).toBeVisible();
    expect(await nodeIds(page)).toEqual(before);
  });

  test('should keep Run as a replacement of the graph', async ({ authenticatedHelper }) => {
    const helper = authenticatedHelper;
    const page = helper.page;

    await helper.executeQuery('SELECT FROM Beer LIMIT 5');
    expect(await nodeCount(page)).toBe(5);

    await setQuery(page, 'SELECT FROM Beer LIMIT 2');
    await page.locator('[data-testid="execute-query-button"]').click();

    await expect.poll(() => nodeCount(page), { timeout: 15000 }).toBe(2);
  });

  test('should offer Add to graph only while the Graph tab shows a graph', async ({ authenticatedHelper }) => {
    const helper = authenticatedHelper;
    const page = helper.page;

    await helper.executeQuery('SELECT FROM Beer LIMIT 3');
    await expect(addButton(page)).toBeEnabled();

    // A table is not a graph to add to; the button says why instead of replacing anything
    await page.locator('#tab-table-sel').click();
    await expect(addButton(page)).toBeDisabled();
    await expect(addButton(page)).toHaveAttribute('title', /Graph tab/);

    await page.locator('#tab-graph-sel').click();
    await expect(addButton(page)).toBeEnabled();
  });
});
