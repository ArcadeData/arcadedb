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

import { test, expect } from '@playwright/test';

test('Studio follows the system theme until the user chooses a theme', async ({ page }) => {
  await page.emulateMedia({ colorScheme: 'dark' });
  await page.goto('/');
  const root = page.locator('html');
  const selected = page.locator('#themeOptionGroup .active');
  await expect(root).toHaveAttribute('data-theme', 'dark');
  await expect(selected).toHaveAttribute('data-theme-value', 'system');

  await page.emulateMedia({ colorScheme: 'light' });
  await expect(root).toHaveAttribute('data-theme', 'light');
  await expect(selected).toHaveAttribute('data-theme-value', 'system');
  expect(await page.evaluate(() => localStorage.getItem('studio-theme'))).toBeNull();
});

for (const choice of ['light', 'dark'] as const) {
  test(`Studio respects a saved ${choice} theme`, async ({ page }) => {
    const opposite = choice === 'light' ? 'dark' : 'light';
    await page.emulateMedia({ colorScheme: opposite });
    await page.addInitScript(theme => localStorage.setItem('studio-theme', theme), choice);
    await page.goto('/');
    await expect(page.locator('html')).toHaveAttribute('data-theme', choice);
    await expect(page.locator('#themeOptionGroup .active')).toHaveAttribute('data-theme-value', choice);
  });
}

test('returning to System in another tab keeps Settings in sync on an OS change', async ({ page, context }) => {
  await page.emulateMedia({ colorScheme: 'light' });
  await page.goto('/');
  const other = await context.newPage();
  await other.goto('/');
  await other.evaluate(() => localStorage.setItem('studio-theme', 'light'));
  await page.waitForFunction(() => localStorage.getItem('studio-theme') === 'light');
  await page.reload();
  const selected = page.locator('#themeOptionGroup .active');
  await expect(selected).toHaveAttribute('data-theme-value', 'light');

  await other.evaluate(() => localStorage.setItem('studio-theme', 'system'));
  await page.waitForFunction(() => localStorage.getItem('studio-theme') === 'system');
  await page.emulateMedia({ colorScheme: 'dark' });
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark');
  await expect(selected).toHaveAttribute('data-theme-value', 'system');
});
