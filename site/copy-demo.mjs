// Copies the demo that build-web.sh made. web/ stays the only original.
import { copyFile, mkdir } from "node:fs/promises";

await mkdir(new URL("public/", import.meta.url), { recursive: true });
for (const file of ["demo.wasm", "wasm_exec.js"]) {
  await copyFile(new URL(`../web/${file}`, import.meta.url), new URL(`public/${file}`, import.meta.url));
}
