import { readFile } from "node:fs/promises";

const root = new URL("../../../src/Emporion.Gateway/wwwroot/", import.meta.url);

export const FORMATS = {
    EURUSD: { offset: 10_900, decimals: 4, minPrice: 1, maxPrice: 199 },
    USDJPY: { offset: 0, decimals: 2, minPrice: 10_000, maxPrice: 15_000 },
    BTCUSD: { offset: 0, decimals: 0, minPrice: 50_000, maxPrice: 150_000 }
};

/** Opens the real page with a hub that the test controls. */
export async function openPage(page, path = "/") {
    await page.route("**/*", async route => {
        const { pathname } = new URL(route.request().url());
        if (pathname === "/") return route.fulfill({ contentType: "text/html", body: await readFile(new URL("index.html", root)) });
        if (pathname.endsWith("signalr.min.js"))
            return route.fulfill({ contentType: "text/javascript", body: await readFile(new URL("fake-signalr.js", import.meta.url)) });
        return route.abort();
    });
    await page.goto(path);
    await page.waitForFunction(() => window.hub.isOpen || window.hub.startError);
}

/** A valid book with ten levels on both sides of `bid`. Anything can be overridden. */
export function book(symbol, sequence, overrides = {}) {
    const bid = overrides.bid ?? { EURUSD: 99, USDJPY: 12_499, BTCUSD: 99_995 }[symbol];
    const ask = overrides.ask ?? bid + 1;
    delete overrides.bid;
    delete overrides.ask;
    return {
        symbol, sequence, epoch: 1, lastPrice: bid,
        bids: Array.from({ length: 10 }, (_, i) => ({ price: bid - i, quantity: 100 * (i + 1) })),
        asks: Array.from({ length: 10 }, (_, i) => ({ price: ask + i, quantity: 50 * (i + 1) })),
        priceFormat: FORMATS[symbol],
        ...overrides
    };
}

/** Sends a book as the server would. Its timestamp is the server's time minus `age`. */
export const send = (page, message, age = 0) => page.evaluate(([message, age]) => {
    window.hub.send({ timestamp: Math.round(window.hub.now() - age), ...message });
}, [message, age]);

/** Reads one line of the diagnostics. They refresh once a second. */
export const metric = (page, label) => page.locator("#metrics div", { hasText: label }).locator("dd");
