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

/**
 * Regression test for issue #15364: on a narrow screen the query result pane was squeezed to almost nothing.
 * At 360 px the 290 px query tab lost 45 px to the icon rail, 210 px to the type panel and 24 px to the work area
 * padding, which left the result grid 11 px. Below 768 px the type panel now floats over the work area, starts
 * collapsed when no choice is saved, and the icon rail still opens it.
 */

import { test, expect, Page } from '@playwright/test';
import { ArcadeStudioTestHelper } from '../utils/test-utils';

async function width(page: Page, selector: string): Promise<number> {
  const box = await page.locator(selector).boundingBox();
  expect(box, `${selector} must be rendered`).not.toBeNull();
  return box!.width;
}

test.describe('Query tab on a narrow screen (#15364)', () => {
  test.use({ viewport: { width: 360, height: 740 } });

  test('the type panel starts collapsed and the result pane keeps a usable width', async ({ page }) => {
    const studioHelper = new ArcadeStudioTestHelper(page);
    await studioHelper.login('Beer');
    await studioHelper.executeQuery('SELECT FROM Beer LIMIT 5', false);
    await page.locator('a[href="#tab-table"]').click();
    await expect(page.locator('#result')).toBeVisible();

    await expect(page.locator('#querySidebar')).toHaveClass(/collapsed/);
    await expect(page.locator('#queryIconSidebar')).toBeVisible();
    // The grid had 11 px here before the panel floated; with the panel collapsed it has most of the 360 px.
    expect(await width(page, '#result_wrapper')).toBeGreaterThan(200);

    // The icon rail opens the panel over the work area: it appears, and the result pane does not shrink.
    const before = await width(page, '#queryWorkArea');
    await page.locator('#queryIconSidebar .icon-sidebar-btn.active').click();
    await expect(page.locator('#querySidebar')).not.toHaveClass(/collapsed/);
    // the panel opens with a 0.2 s width transition, so retry until it has its width
    await expect.poll(() => width(page, '#querySidebar')).toBeGreaterThan(100);
    expect(await width(page, '#queryWorkArea')).toBe(before);
  });
});

test.describe('Query tab on a wide screen (#15364)', () => {
  test.use({ viewport: { width: 1280, height: 800 } });

  test('the type panel starts open beside the work area', async ({ page }) => {
    const studioHelper = new ArcadeStudioTestHelper(page);
    await studioHelper.login('Beer');

    await expect(page.locator('#querySidebar')).not.toHaveClass(/collapsed/);
    expect(await width(page, '#querySidebar')).toBeGreaterThan(200);
  });
});
