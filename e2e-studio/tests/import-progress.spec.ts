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

import { test, expect, type Page } from '@playwright/test';
import { ArcadeStudioTestHelper, getTestCredentials } from '../utils';

/** Enough datasets to make the list taller than the screens below. */
async function stubDatasets(page: Page): Promise<void> {
  const datasets = Array.from({ length: 16 }, (_, i) => ({
    name: `Sample${i}`,
    description: 'A sample dataset',
    format: 'orientdb',
    path: `orientdb/Sample${i}.gz`,
    vertices: 10,
    edges: 20,
  }));
  await page.route('**/arcadedb-datasets/main/datasets.json', route =>
    route.fulfill({ json: { datasets }, headers: { 'access-control-allow-origin': '*' } })
  );
}

/** Leaves the import running: the request never reaches the server and gets no answer. */
async function holdImports(page: Page): Promise<void> {
  await page.route('**/api/v1/server', async route => {
    if (!(route.request().postData() ?? '').includes('import database')) await route.fallback();
  });
}

/** WCAG contrast of the text over the background of the overlay, which must be opaque. */
async function contrast(page: Page, text: string, overlay: string): Promise<number> {
  return page.evaluate(
    ([textSelector, overlaySelector]) => {
      const channels = (color: string) => (color.match(/[\d.]+/g) ?? []).map(Number);
      const luminance = (color: string) => {
        const [r, g, b] = channels(color).map(c => (c / 255 <= 0.03928 ? c / 255 / 12.92 : ((c / 255 + 0.055) / 1.055) ** 2.4));
        return 0.2126 * r + 0.7152 * g + 0.0722 * b;
      };
      const background = getComputedStyle(document.querySelector(overlaySelector)!).backgroundColor;
      if ((channels(background)[3] ?? 1) !== 1) return 0;
      const a = luminance(getComputedStyle(document.querySelector(textSelector)!).color);
      const b = luminance(background);
      return (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05);
    },
    [text, overlay]
  );
}

for (const theme of ['light', 'dark'] as const) {
  test(`The progress of a sample import is readable in the ${theme} theme, wherever the dialog is scrolled`, async ({ page }) => {
    await page.setViewportSize({ width: 800, height: 500 });
    await page.addInitScript(value => localStorage.setItem('studio-theme', value), theme);
    await stubDatasets(page);
    await holdImports(page);
    await new ArcadeStudioTestHelper(page).login();

    await page.locator('#tab-database-sel').click();
    await page.locator('#tab-database button[data-on-click="showImportDatasetModal"]').click();
    const cards = page.locator('#importDatasetCards .quick-start-card');
    await expect(cards).toHaveCount(16);
    // The first card leaves the dialog scrolled to the top, the last one to the bottom.
    for (const card of [cards.first(), cards.last()]) {
      await card.getByRole('button').click();
      await expect(page.locator('#importProgressTitle')).toBeInViewport({ ratio: 1 });
      await expect(page.locator('#importProgressMsg')).toBeInViewport({ ratio: 1 });
      expect(await contrast(page, '#importProgressTitle', '#importDatasetOverlay')).toBeGreaterThan(4.5);
      expect(await contrast(page, '#importProgressMsg', '#importDatasetOverlay')).toBeGreaterThan(4.5);
      await page.evaluate(() => (document.getElementById('importDatasetOverlay')!.style.display = 'none'));
    }
  });
}

test('The progress of an import started from a scrolled quick start panel is on the screen', async ({ page }) => {
  await page.setViewportSize({ width: 800, height: 500 });
  await stubDatasets(page);
  await holdImports(page);
  // Studio opens the quick start panel when the server has no database.
  await page.route('**/api/v1/databases', async route => {
    const response = await route.fetch();
    await route.fulfill({ response, json: { ...(await response.json()), result: [] } });
  });
  const { username, password } = getTestCredentials();
  await page.goto('/');
  await page.fill('#inputUserName', username);
  await page.fill('#inputUserPassword', password);
  await page.click('.login-submit-btn');

  const cards = page.locator('#quickStartDatasets .quick-start-card');
  await expect(cards).toHaveCount(16);
  await cards.last().getByRole('button').click();
  await expect(page.locator('#importProgressTitle')).toBeInViewport({ ratio: 1 });
});
