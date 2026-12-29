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

for (const viewport of [{ width: 320, height: 568 }, { width: 932, height: 300 }]) {
  test(`Studio can scroll to Sign In at ${viewport.width}x${viewport.height}`, async ({ page }) => {
    await page.setViewportSize(viewport);
    await page.goto('/');
    await expect(page.locator('#inputUserName')).toBeVisible();

    // Playwright's click would scroll even an overflow-hidden container.
    // Use the same scrolling gesture a user has available instead.
    await page.mouse.move(160, 150);
    await page.mouse.wheel(0, 800);
    await expect(page.locator('.login-submit-btn')).toBeInViewport({ ratio: 1 });
  });
}

for (const viewport of [{ width: 932, height: 300 }, { width: 901, height: 420 }, { width: 1280, height: 800 }]) {
  test(`The footer of the branding panel stays below its content at ${viewport.width}x${viewport.height}`, async ({ page }) => {
    await page.setViewportSize(viewport);
    await page.goto('/');
    await expect(page.locator('.login-brand-footer')).toBeVisible();
    const gap = () =>
      page.evaluate(() => {
        const rect = (selector: string) => document.querySelector(selector)!.getBoundingClientRect();
        return rect('.login-brand-links').top - rect('.login-brand-stats').bottom;
      });
    await expect.poll(gap).toBeGreaterThanOrEqual(0);
  });
}
