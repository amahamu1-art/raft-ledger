// Puts the finished HTML into dist/index.html, so that the page can be read
// before any JavaScript has run.
import { readFile, rm, writeFile } from "node:fs/promises";

const { render } = await import("./dist-server/entry-server.js");
const file = new URL("dist/index.html", import.meta.url);
const html = await readFile(file, "utf8");
const marker = "<!--app-->";
if (!html.includes(marker)) throw new Error("dist/index.html has no place for the page");
await writeFile(file, html.replace(marker, () => render()));
await rm(new URL("dist-server/", import.meta.url), { recursive: true });
