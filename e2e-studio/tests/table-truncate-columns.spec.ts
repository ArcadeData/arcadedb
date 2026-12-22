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

// "Truncate columns" used to cut a long value at 30 characters and append "...", so dragging a column wider could not show
// more of it. The cell is now cut by its width, so a wider column shows more of the text.
test.describe('ArcadeDB Studio table: truncated columns', () => {
  const longName = 'Axiom Bank, National Association of Georgia';

  test('a resized column shows more of a long value', async ({ authenticatedHelper }) => {
    const page = authenticatedHelper.page;

    // Many wide columns so that each one is narrower than the long value
    const record: Record<string, string> = { name: longName };
    for (const c of ['d1', 'd2', 'd3', 'd4', 'd5', 'd6']) record[c] = `${c} `.repeat(12).trim();
    await page.evaluate((r) => {
      globalResultset = { records: [r], vertices: [], edges: [] };
      renderTable();
    }, record);

    const cell = page.locator('#result tbody tr td').nth(0);
    await expect(cell).toBeVisible();

    // Cut by the cell width, with the whole value in the tooltip, and not rewritten to a shorter text
    await expect(cell).toHaveText(longName);
    await expect(cell).toHaveAttribute('title', longName);
    const cut = await cell.evaluate((td) => td.scrollWidth > td.clientWidth);
    expect(cut).toBe(true);

    // Drag the resize handle of the column to the right by what the value is missing, so it fits on any viewport width
    const missing = await cell.evaluate((td) => td.scrollWidth - td.clientWidth);
    const handle = await page.locator('#result thead th', { hasText: 'name' }).locator('.col-resizer').boundingBox();
    expect(handle).not.toBeNull();
    await page.mouse.move(handle!.x + handle!.width / 2, handle!.y + handle!.height / 2);
    await page.mouse.down();
    await page.mouse.move(handle!.x + missing + 40, handle!.y + handle!.height / 2, { steps: 5 });
    await page.mouse.up();

    const stillCut = await cell.evaluate((td) => td.scrollWidth > td.clientWidth);
    expect(stillCut).toBe(false);
  });
});
