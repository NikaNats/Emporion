import { expect, test } from "@playwright/test";
import { openEngine } from "./support/engine.js";
import { book } from "./support/market.js";

// The real page, SignalR library, Gateway and Redis; only the engine is played by the test.

// Browsers are tested at the same time. A sequence made from the time makes their engines look like one.
let engine, timer;
const epoch = 1;

test.beforeAll(() => {
    engine = openEngine(process.env.REDIS);
    timer = setInterval(() => {
        const sequence = Math.floor(Date.now() / 100);
        for (const symbol of ["EURUSD", "BTCUSD"]) engine.publish(book(symbol, sequence, { epoch, lastPrice: symbol === "EURUSD" ? 99 : 99_995 }));
    }, 100);
});
test.afterAll(() => {
    clearInterval(timer);
    engine.close();
});

test("prices arrive from the engine under the strict script policy", async ({ page }) => {
    const errors = [];
    page.on("console", message => { if (message.type() === "error") errors.push(message.text()); });
    page.on("pageerror", error => errors.push(error.message));

    const response = await page.goto("/#EURUSD");
    const policy = response.headers()["content-security-policy"];
    expect(policy).toMatch(/script-src 'self' 'sha256-[^']+';/);
    expect(policy).not.toContain("unsafe-inline");

    await expect(page.locator("#status")).toHaveText("Live");
    await expect(page.locator("#last")).toHaveText("1.0999");
    await expect(page.locator("#asks tr").last()).toHaveText(/1\.1000\s*50\s*50/);
    await expect(page.locator("#latency")).toHaveText(/^Latency \d+ ms$/);
    expect(await page.locator("#market").evaluate(e => getComputedStyle(e).backgroundColor)).not.toBe("rgba(0, 0, 0, 0)");
    expect(errors).toEqual([]);

    const injected = await page.evaluate(() => {
        const script = document.createElement("script");
        try { script.textContent = "window.injected = true"; } catch { /* refused by Trusted Types */ }
        document.head.append(script);
        return window.injected ?? false;
    });
    expect(injected).toBe(false);
});

test("prices return after the network was away", async ({ page, context }) => {
    test.setTimeout(60_000);
    await page.goto("/");
    await expect(page.locator("#status")).toHaveText("Live");
    await page.evaluate(() => dispatchEvent(new PageTransitionEvent("pagehide", { persisted: true })));
    await expect(page.locator("#notice")).toContainText("Old prices");
    await context.setOffline(true);
    await page.evaluate(() => dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true })));
    await expect(page.locator("#status")).toHaveText(/Disconnected|Connecting/);
    await context.setOffline(false);
    await expect(page.locator("#status")).toHaveText("Live", { timeout: 15_000 });
});
