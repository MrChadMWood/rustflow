// Deterministic build: fixed file names (no content hashes), no inline
// scripts or styles (strict CSP), relative base so the app works from any
// export directory. The committed dist/ must be reproduced byte for byte
// by `npm ci && npm run build` (tools/check-dist.ts).
import { defineConfig } from "vite";

// MIT notices of the bundled runtime packages (see THIRD_PARTY_NOTICES.md),
// kept in the shipped files as legal comments.
const MIT = "Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the \"Software\"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions: The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software. THE SOFTWARE IS PROVIDED \"AS IS\", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.";
const notice = (parts: string[]) => `/*! RustFlow web app (rustflow.read/2). Bundles ${parts.join("; ")}. MIT License: ${MIT} */`;
const APP_BANNER = notice(["preact 10.29.8, Copyright (c) 2015-present Jason Miller"]);
const LAYOUT_BANNER = notice(["@dagrejs/dagre 3.1.5 and @dagrejs/graphlib 4.1.0, Copyright (c) 2012-2014 Chris Pettitt"]);

export default defineConfig({
  base: "./",
  esbuild: { jsx: "automatic", jsxImportSource: "preact", legalComments: "inline" },
  build: {
    outDir: "dist",
    emptyOutDir: true,
    target: "es2022",
    sourcemap: false,
    cssCodeSplit: false,
    assetsInlineLimit: 0,
    modulePreload: { polyfill: false },
    reportCompressedSize: false,
    rollupOptions: {
      input: "index.html",
      output: {
        entryFileNames: "app.js",
        chunkFileNames: "app-[name].js",
        assetFileNames: "app.[ext]",
        banner: APP_BANNER,
      },
    },
  },
  worker: {
    format: "es",
    rollupOptions: { output: { entryFileNames: "app-layout.js", chunkFileNames: "app-layout-[name].js", banner: LAYOUT_BANNER } },
  },
});
