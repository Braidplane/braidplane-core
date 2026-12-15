import { defineConfig } from "vitest/config";

export default defineConfig({
    server: { fs: { allow: [".", "../scripts/installation/settlement"] } },
    test: {
        environment: "jsdom",
        include: ["assets/js/tests/**/*.test.js", "../scripts/installation/settlement/tests/**/*.test.js"],
    },
});
