import { defineConfig, devices } from "@playwright/test";

// page.spec.js replaces the network, so it needs nothing but a browser. gateway.spec.js runs against
// the real Gateway and is only included when REDIS names a Redis server, such as localhost:6379.
const redis = process.env.REDIS;
const url = "http://localhost:5224";

export default defineConfig({
    testDir: ".",
    testIgnore: redis ? [] : "gateway.spec.js",
    fullyParallel: true,
    forbidOnly: !!process.env.CI,
    reporter: "list",
    use: { baseURL: url },
    projects: [
        { name: "chromium", use: devices["Desktop Chrome"] },
        { name: "firefox", use: devices["Desktop Firefox"] },
        { name: "webkit", use: devices["Desktop Safari"] }
    ],
    webServer: redis && {
        command: "dotnet run --project ../../src/Emporion.Gateway -c Release --no-build --launch-profile http",
        env: { ConnectionStrings__redis: redis },
        url: `${url}/alive`,
        timeout: 60_000
    }
});
