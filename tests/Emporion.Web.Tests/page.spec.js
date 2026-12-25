import AxeBuilder from "@axe-core/playwright";
import { expect, test } from "@playwright/test";
import { FORMATS, book, metric, openPage, send } from "./support/market.js";

const status = page => page.locator("#status");

test.describe("Prices", () => {
    test("are exact and use the format that the engine sent", async ({ page }) => {
        await openPage(page);
        await send(page, book("EURUSD", 1));
        await expect(page.locator("#last")).toHaveText("1.0999");
        await expect(page.locator("#bid")).toHaveText("1.0999");
        await expect(page.locator("#ask")).toHaveText("1.1000");
        await expect(page.locator("#spread")).toHaveText("1 tick");
        await expect(page.locator("#mid")).toHaveText("1.09995");
        await expect(page.locator("#last span")).toHaveText("1.09"); // the last two digits are larger

        await send(page, book("BTCUSD", 1, { ask: 100_010 }));
        await page.getByRole("tab", { name: "BTC/USD" }).click();
        await expect(page.locator("#bid")).toHaveText("99,995");
        await expect(page.locator("#mid")).toHaveText("100,002.5");
        await expect(page.locator("#spread")).toHaveText("15 ticks");

        // An instrument this page has never heard of.
        await send(page, book("XAUUSD", 1, { bid: 7, priceFormat: { offset: -10, decimals: 3, minPrice: 1, maxPrice: 99 }, bids: [{ price: 7, quantity: 1 }] }));
        await page.getByRole("tab", { name: "XAU/USD" }).click();
        await expect(page.locator("#bid")).toHaveText("−0.003");
    });

    test("fill the book outwards from the middle with running totals", async ({ page }) => {
        await openPage(page);
        await send(page, book("USDJPY", 1));
        await expect(page.locator("#asks tr").last()).toHaveText(/125\.00\s*50\s*50/);
        await expect(page.locator("#asks tr").first()).toHaveText(/125\.09\s*500\s*2,750/);
        await expect(page.locator("#bids tr").first()).toHaveText(/124\.99\s*100\s*100/);
        await expect(page.locator("#bids tr").last()).toHaveText(/124\.90\s*1,000\s*5,500/);

        await send(page, book("USDJPY", 2, { bids: [{ price: 12_499, quantity: 3 }], asks: [] }));
        await expect(page.locator("#mid-note")).toHaveText("No sell orders");
        await expect(page.locator("#asks")).toHaveText(/^\s*$/);
        await expect(page.locator("#bids tr").nth(1)).toHaveText(/^\s*$/);
    });

    test("show depth bars of the right width", async ({ page }) => {
        await openPage(page);
        await send(page, book("EURUSD", 1));
        await expect(page.locator("#last")).toHaveText("1.0999");
        const bar = await page.locator("#bids tr").last().locator("td").first().evaluate(cell => {
            const style = getComputedStyle(cell, "::before");
            return { width: parseFloat(style.inlineSize), scale: new DOMMatrix(style.transform).a, table: cell.closest("table").clientWidth };
        });
        expect(bar.scale).toBe(1);
        expect(Math.abs(bar.width - bar.table)).toBeLessThan(2);
    });

    test("show the direction without relying on colour", async ({ page }) => {
        await openPage(page);
        await send(page, book("EURUSD", 1, { lastPrice: 99 }));
        await expect(page.locator("#last")).toHaveText("1.0999");
        await expect(page.locator("#arrow")).toHaveText("");
        await send(page, book("EURUSD", 2, { lastPrice: 100 }));
        await expect(page.getByRole("img", { name: "Up" })).toHaveText("▲");
        await send(page, book("EURUSD", 3, { lastPrice: 98 }));
        await expect(page.getByRole("img", { name: "Down" })).toHaveText("▼");
    });
});

test.describe("Order of messages", () => {
    test("an older or repeated book never replaces a newer one, and gaps are counted", async ({ page }) => {
        await openPage(page);
        await page.getByText("Diagnostics").click();
        await send(page, book("EURUSD", 5, { lastPrice: 105 }));
        await send(page, book("EURUSD", 4, { lastPrice: 104 }));
        await send(page, book("EURUSD", 5, { lastPrice: 103 }));
        await expect(page.locator("#last")).toHaveText("1.1005");
        await send(page, book("EURUSD", 9, { lastPrice: 109 }));
        await expect(page.locator("#last")).toHaveText("1.1009");
        await expect(metric(page, "Outdated or repeated books")).toHaveText("2");
        await expect(metric(page, "Books skipped on the way")).toHaveText("3");
    });

    test("a restarted engine is followed at once, the previous one is ignored", async ({ page }) => {
        await openPage(page);
        await send(page, book("EURUSD", 500, { epoch: 10, lastPrice: 101 }));
        await send(page, book("EURUSD", 1, { epoch: 11, lastPrice: 102 }));
        await expect(page.locator("#last")).toHaveText("1.1002");
        await send(page, book("EURUSD", 501, { epoch: 10, lastPrice: 103 }));
        await send(page, book("USDJPY", 1)); // arrives later, so the message above has been handled
        await expect(page.getByRole("tab", { name: "USD/JPY" })).toBeVisible();
        await expect(page.locator("#last")).toHaveText("1.1002");
    });
});

const level = (price, quantity = 1) => ({ price, quantity });
const damaged = {
    "null": null,
    "no price format": { priceFormat: null },
    "no sequence": { sequence: 0 },
    "a price between two ticks": { bids: [level(98.5)] },
    "a price outside the range": { asks: [level(200)] },
    "a negative quantity": { bids: [level(98, -1)] },
    "a quantity that is text": { bids: [level(98, "7")] },
    "a number too large to be exact": { bids: [level(98, 2 ** 53)] },
    "levels in the wrong order": { bids: [level(97), level(98)] },
    "the same price twice": { asks: [level(101), level(101)] },
    "markup as symbol": { symbol: "<img src=x>" }
};

test.describe("Damaged messages", () => {
    for (const [name, damage] of Object.entries(damaged))
        test(`${name}: rejected, the last good book stays`, async ({ page }) => {
            await openPage(page);
            await send(page, book("EURUSD", 1));
            await page.evaluate(message => window.hub.send(message), damage && { ...book("EURUSD", 2, { lastPrice: 150 }), timestamp: Date.now(), ...damage });
            await page.getByText("Diagnostics").click();
            await expect(metric(page, "Invalid messages")).toHaveText("1");
            await expect(page.locator("#last")).toHaveText("1.0999");
            await expect(page.getByRole("tab")).toHaveCount(1);
        });

    test("if none can be read, the page says what to do", async ({ page }) => {
        await openPage(page);
        await send(page, book("EURUSD", 1, { priceFormat: null }));
        await expect(page.getByRole("heading", { name: "Order books cannot be read" })).toBeVisible();
    });

    test("a crossed book is shown as such and does not reach the chart", async ({ page }) => {
        await openPage(page);
        await send(page, book("EURUSD", 1, { bid: 100, ask: 99 }));
        await expect(page.locator("#mid-note")).toHaveText("Bid is not below ask");
        await expect(page.locator("#mid")).toHaveText("");
        await expect(page.locator("#line")).toHaveAttribute("d", "");
    });
});

test.describe("Freshness", () => {
    test("every instrument grows old on its own", async ({ page }) => {
        await page.clock.install();
        await openPage(page);
        await send(page, book("EURUSD", 1));
        await send(page, book("USDJPY", 1));
        await page.clock.runFor(100);
        await expect(status(page)).toHaveText("Live");

        for (let i = 2; i < 7; i++) {
            await page.clock.runFor(1_000);
            await send(page, book("USDJPY", i));
        }
        await page.clock.runFor(100);
        await expect(status(page)).toHaveText("Connected, but prices are old");
        await expect(page.locator("#notice")).toContainText("Old prices from");
        await expect(page.getByRole("tab", { name: "EUR/USD" })).toContainText("(old)");

        await page.getByRole("tab", { name: "USD/JPY" }).click();
        await page.clock.runFor(100);
        await expect(status(page)).toHaveText("Live");
        await expect(page.locator("#notice")).toHaveText("");
    });

    test("a book that the Gateway stored long ago is not live", async ({ page }) => {
        await openPage(page);
        await expect(status(page)).toHaveText("Connected");
        await send(page, book("EURUSD", 1), 60_000);
        await expect(status(page)).toHaveText("Connected, but prices are old");
    });

    test("does not depend on the computer's own clock", async ({ page }) => {
        await page.addInitScript(() => {
            let hub;
            Object.defineProperty(window, "hub", { get: () => hub, set: value => { hub = value; hub.clockSkew = -3_600_000; } });
        });
        await openPage(page);
        await expect(status(page)).toHaveText("Connected");
        await send(page, book("EURUSD", 1), 40);
        await expect(status(page)).toHaveText("Live");
        // The book is 40 ms old when it is sent, and a busy machine takes its time to show it. With the
        // wrong clock the hour would make it 0 or millions.
        await expect(page.locator("#latency")).toHaveText(/Latency ([4-9]\d|\d{3}) ms/);
    });
});

test.describe("Connection", () => {
    test("comes back with growing, random pauses", async ({ page }) => {
        await page.clock.install();
        await openPage(page);
        await send(page, book("EURUSD", 1));
        await page.evaluate(() => { window.hub.startError = "offline"; window.hub.drop(); });
        await expect(status(page)).toHaveText("Disconnected, trying again");
        await page.clock.runFor(180_000);

        const starts = await page.evaluate(() => window.hub.starts.slice(1));
        const pauses = starts.slice(1).map((start, i) => start - starts[i]);
        expect(pauses.length).toBeGreaterThan(6);
        pauses.forEach((pause, i) => {
            const longest = Math.min(30_000, 500 * 2 ** (i + 1));
            expect(pause).toBeGreaterThanOrEqual(longest / 2 - 20);
            expect(pause).toBeLessThanOrEqual(longest + 20);
        });

        await page.evaluate(() => { window.hub.startError = null; });
        await page.clock.runFor(31_000);
        await send(page, book("EURUSD", 2));
        await page.clock.runFor(100);
        await expect(status(page)).toHaveText("Live");
    });

    test("prices are marked as old as soon as the connection is lost", async ({ page }) => {
        await openPage(page);
        await send(page, book("EURUSD", 1));
        await expect(status(page)).toHaveText("Live");
        await page.evaluate(() => { window.hub.startError = "offline"; window.hub.drop(); });
        await expect(page.locator("#notice")).toContainText("Old prices from");
    });

    test("ends while the page is in the browser's cache", async ({ page }) => {
        await openPage(page);
        await page.evaluate(() => dispatchEvent(new PageTransitionEvent("pagehide", { persisted: true })));
        expect(await page.evaluate(() => window.hub.isOpen)).toBe(false);
        await page.evaluate(() => dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true })));
        await expect.poll(() => page.evaluate(() => window.hub.isOpen)).toBe(true);
    });
});

test.describe("Session", () => {
    const refuse = page => page.addInitScript(() => {
        let hub;
        Object.defineProperty(window, "hub", { get: () => hub, set: value => { hub = value; hub.startError = "Status code '401'"; } });
    });

    test("the token goes to the Gateway once and is stored nowhere", async ({ page }) => {
        await refuse(page);
        await openPage(page);
        await expect(page.getByRole("dialog", { name: "Sign in to see prices" })).toBeVisible();
        const headers = [];
        await page.route("**/session", async route => {
            headers.push(route.request().headers().authorization);
            const isValid = headers.length > 1;
            await page.evaluate(ok => { if (ok) window.hub.startError = null; }, isValid);
            await route.fulfill(isValid ? { json: { expiresAt: Date.now() + 60_000 } } : { status: 401 });
        });

        await page.getByLabel("Access token").fill("wrong");
        await page.getByRole("dialog").getByRole("button", { name: "Sign in" }).click();
        await expect(page.getByRole("alert")).toHaveText("This token is not valid or has expired.");
        await page.getByLabel("Access token").fill("secret");
        await page.keyboard.press("Enter");
        await expect(page.getByRole("dialog")).toBeHidden();
        await expect(status(page)).toHaveText("Connected");
        expect(headers).toEqual(["Bearer wrong", "Bearer secret"]);
        const stored = await page.evaluate(() => JSON.stringify([{ ...localStorage }, { ...sessionStorage }, document.cookie, location.href]));
        expect(stored).not.toContain("secret");

        // It ends within two minutes, so the page offers to renew it without disconnecting.
        await page.getByRole("button", { name: "Renew sign-in" }).click();
        await page.getByLabel("Access token").fill("renewed");
        await page.keyboard.press("Enter");
        await expect.poll(() => page.evaluate(() => window.hub.refreshes)).toBe(1);
        expect(await page.evaluate(() => window.hub.stops)).toBe(0);
    });

    test("signing out ends the connection", async ({ page }) => {
        await page.addInitScript(() => localStorage.setItem("emporion_session_ends", Date.now() + 3_600_000));
        await openPage(page);
        await page.route("**/session", route => route.fulfill({ status: 204 }));
        await page.getByRole("button", { name: "Sign out" }).click();
        await expect(status(page)).toHaveText("Sign-in required");
        expect(await page.evaluate(() => [window.hub.isOpen, localStorage.emporion_session_ends])).toEqual([false, undefined]);
    });
});

test.describe("Use", () => {
    test("tabs work with the keyboard and survive a reload", async ({ page }) => {
        await openPage(page);
        for (const symbol of ["USDJPY", "EURUSD", "BTCUSD"]) await send(page, book(symbol, 1));
        const tabs = page.getByRole("tab");
        await expect(tabs).toHaveText([/BTC/, /EUR/, /USD\/JPY/]);
        await expect(page.getByRole("tab", { selected: true })).toContainText("USD/JPY");

        await page.getByRole("tab", { selected: true }).focus();
        await page.keyboard.press("ArrowRight");
        await expect(tabs.nth(0)).toBeFocused();
        await expect(page.getByRole("tabpanel", { name: "BTC/USD" })).toBeVisible();
        await page.keyboard.press("End");
        await expect(tabs.nth(2)).toBeFocused();
        await page.keyboard.press("ArrowLeft");
        await expect(tabs.nth(1)).toHaveAttribute("aria-selected", "true");
        await expect(page.locator("[role=tab][tabindex='0']")).toHaveCount(1);

        await page.reload();
        await page.waitForFunction(() => window.hub.isOpen);
        for (const symbol of ["USDJPY", "EURUSD", "BTCUSD"]) await send(page, book(symbol, 2));
        await expect(page.getByRole("tab", { selected: true })).toContainText("EUR/USD");
    });

    for (const colorScheme of ["dark", "light"])
        test(`has no accessibility violations in the ${colorScheme} theme`, async ({ page }) => {
            const check = async () => expect((await new AxeBuilder({ page })
                .withTags(["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa", "best-practice"]).analyze()).violations).toEqual([]);
            await page.emulateMedia({ colorScheme });
            await openPage(page);
            await check();
            await send(page, book("USDJPY", 1));
            await send(page, book("EURUSD", 1));
            await send(page, book("USDJPY", 2, { lastPrice: 12_500 }));
            await page.getByText("Diagnostics").click();
            await expect(page.locator("#arrow")).toHaveText("▲");
            await check();
            await page.evaluate(() => { window.hub.startError = "Status code '401'"; window.hub.drop(); });
            await expect(page.getByRole("dialog")).toBeVisible();
            await check(); // old prices behind the dialog
            await page.keyboard.press("Escape");
            await check();
        });

    for (const width of [320, 768, 1440])
        test(`fits a ${width} px wide window and does not move while prices change`, async ({ page }) => {
            await page.setViewportSize({ width, height: 900 });
            await openPage(page);
            await send(page, book("BTCUSD", 1));
            await expect(page.locator("#last")).toHaveText("99,995");
            expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(width);

            const positions = () => page.evaluate(() => ["last", "bid", "spread", "middle", "bids", "chart-title", "book-title"]
                .map(id => { const box = document.getElementById(id).getBoundingClientRect(); return [id, box.x, box.y]; }));
            const before = await positions();
            await send(page, book("BTCUSD", 2, { bid: 149_000, ask: 149_900, asks: [level(149_900, 1_234_567)] }));
            await expect(page.locator("#last")).toHaveText("149,000");
            expect(await positions()).toEqual(before);
        });
});

test.describe("Load", () => {
    test("10,000 messages a second cause at most one drawing per frame and lose no final state", async ({ page }) => {
        await openPage(page);
        const result = await page.evaluate(async template => {
            let drawings = 0, frames = 0, sequence = 0, isRunning = true;
            new MutationObserver(() => { drawings++; }).observe(document.getElementById("bids"), { childList: true, subtree: true, characterData: true });
            requestAnimationFrame(function count() { frames++; if (isRunning) requestAnimationFrame(count); });
            const start = performance.now();
            while (performance.now() - start < 1_000) {
                const due = (performance.now() - start) * 10;
                while (sequence < due) {
                    sequence++;
                    template.bids[0].quantity = sequence;
                    window.hub.send({ ...template, sequence, timestamp: Math.round(window.hub.now()), bids: template.bids.map(l => ({ ...l })) });
                }
                await new Promise(resolve => setTimeout(resolve));
            }
            await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
            isRunning = false;
            return { drawings, frames, sequence, shown: document.querySelector("#bids td + td").textContent };
        }, book("EURUSD", 0));
        expect(result.sequence).toBeGreaterThan(9_000);
        expect(result.drawings).toBeLessThanOrEqual(result.frames + 1);
        expect(result.shown).toBe(result.sequence.toLocaleString("en-US"));
    });

    test("the number of instruments is limited: old ones make room", async ({ page }) => {
        await page.clock.install();
        await openPage(page);
        const fill = (from, to) => page.evaluate(([template, from, to]) => {
            for (let i = from; i < to; i++) window.hub.send({ ...template, symbol: `S${i}`, timestamp: Math.round(window.hub.now()) });
        }, [book("EURUSD", 1), from, to]);
        await fill(0, 40);
        await expect(page.getByRole("tab")).toHaveCount(32);
        await page.clock.runFor(5_000);
        await fill(100, 110);
        await expect(page.getByRole("tab")).toHaveCount(32);
        await expect(page.getByRole("tab", { name: "S109" })).toBeAttached();
        await expect(page.getByRole("tab", { name: /^S0 / })).toBeAttached(); // selected, so it stays
    });

    test("the chart covers one minute at any message rate and shows interruptions", async ({ page }) => {
        await openPage(page);
        await page.evaluate(template => {
            const end = Math.round(window.hub.now());
            for (let i = 0; i <= 90_000; i += 10) {
                if (i > 60_000 && i < 70_000) continue;
                window.hub.send({ ...template, sequence: i + 1, timestamp: end - 90_000 + i });
            }
        }, book("EURUSD", 1));
        await expect(page.locator("#line")).toHaveAttribute("d", /L6000 500$/);
        const path = await page.locator("#line").getAttribute("d");
        expect(path.match(/M/g)).toHaveLength(2);
        expect(path.match(/[ML]/g).length).toBeLessThanOrEqual(601);
        expect(path).toMatch(/^M\d{1,2} /); // starts at the left edge
        await expect(page.locator("#chart-range")).toHaveText("Low 1.09995, high 1.09995");
    });
});

test("knows the formats of the engine's instruments only from its messages", async ({ page }) => {
    await openPage(page);
    const source = await page.content();
    for (const symbol of Object.keys(FORMATS)) expect(source).not.toContain(symbol);
});
