// Records the moment that the hero shows. It runs the real demo.wasm, kills the
// leader, waits for a new one, and saves that snapshot.
//
//   node record-hero.mjs
import { readFile, writeFile } from "node:fs/promises";
import vm from "node:vm";

const web = new URL("../web/", import.meta.url);
vm.runInThisContext(await readFile(new URL("wasm_exec.js", web), "utf8"));
const go = new globalThis.Go();
const { instance } = await WebAssembly.instantiate(await readFile(new URL("demo.wasm", web)), go.importObject);
go.run(instance);

const demo = globalThis.raftDemo;
const snapshot = () => JSON.parse(demo.snapshot());
const advance = (ms) => {
  const problem = demo.advance(ms);
  if (problem) throw new Error(problem);
};

advance(8_000);
const killed = snapshot().leader;
const refused = demo.act(`/nodes/${killed}/kill`);
if (refused) throw new Error(refused);
advance(4_000);

const s = snapshot();
const leader = s.nodes.find((n) => n.id === s.leader);
if (s.leader === killed || !leader.up || s.total !== s.expected) throw new Error("no new leader yet, run it again");
delete s.rate; // the hero has no chart
await writeFile(new URL("src/recorded.json", import.meta.url), JSON.stringify(s, null, 2) + "\n");
console.log(s.events.map((e) => e.text).join("\n"), "\ntotal", s.total);
process.exit(0);
