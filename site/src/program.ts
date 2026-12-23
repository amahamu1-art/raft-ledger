// Runs demo.wasm, the real Go program, and lets React read its state.

import { useSyncExternalStore } from "react";
import type { Snapshot } from "./cluster";

type RaftDemo = {
  advance(ms: number): string;
  snapshot(): string;
  act(path: string): string;
};
type GoRuntime = { importObject: WebAssembly.Imports; run(instance: WebAssembly.Instance): Promise<void> };

declare global {
  // Set by wasm_exec.js and by demo.wasm.
  var Go: (new () => GoRuntime) | undefined;
  var raftDemo: RaftDemo | undefined;
}

export type DemoState = {
  phase: "idle" | "loading" | "running" | "ended" | "failed";
  snapshot: Snapshot | null;
  isPaused: boolean;
  /** Why the demo ended or failed, or why an action did not work. */
  message: string;
};

const tick = 100; // milliseconds

let state: DemoState = { phase: "idle", snapshot: null, isPaused: false, message: "" };
let isVisible = false;
let program: Promise<WebAssembly.Module> | undefined;
let timer: ReturnType<typeof setInterval> | undefined;
const listeners = new Set<() => void>();

function set(change: Partial<DemoState>) {
  state = { ...state, ...change };
  listeners.forEach((listener) => listener());
}

const subscribe = (listener: () => void) => {
  listeners.add(listener);
  return () => listeners.delete(listener);
};
const read = () => state;

export const useDemo = () => useSyncExternalStore(subscribe, read, read);

function loadScript(src: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const script = document.createElement("script");
    script.src = src;
    script.onload = () => resolve();
    script.onerror = () => {
      script.remove();
      reject(new Error(`${src} did not load`));
    };
    document.head.append(script);
  });
}

async function loadProgram(): Promise<WebAssembly.Module> {
  if (!globalThis.Go) await loadScript("/wasm_exec.js");
  const response = await fetch("/demo.wasm");
  if (!response.ok) throw new Error(`the server answered ${response.status}`);
  return WebAssembly.compile(await response.arrayBuffer());
}

/** Downloads the program if needed and starts a new cluster. */
export async function start() {
  if (state.phase === "loading" || state.phase === "running") return;
  set({ phase: "loading", message: "", snapshot: null, isPaused: false });
  try {
    program ??= loadProgram();
    const module = await program;
    if (!globalThis.Go) throw new Error("wasm_exec.js did not load");
    const go = new globalThis.Go();
    globalThis.raftDemo = undefined;
    const exited = go.run(await WebAssembly.instantiate(module, go.importObject)); // sets raftDemo, then waits
    exited.catch(() => {}); // the next call to raftDemo reports it
    if (!globalThis.raftDemo) throw new Error("the program did not start");
    set({ phase: "running" });
    step(tick);
    run();
  } catch (error) {
    program = undefined; // so that trying again downloads it again
    fail(error);
  }
}

function fail(error: unknown) {
  clearInterval(timer);
  set({ phase: "failed", message: error instanceof Error ? error.message : String(error) });
}

function readSnapshot() {
  const snapshot = JSON.parse(globalThis.raftDemo!.snapshot()) as Snapshot;
  if (snapshot.nodes) set({ snapshot });
}

function step(ms: number) {
  const reason = globalThis.raftDemo!.advance(ms);
  readSnapshot();
  if (reason) {
    clearInterval(timer);
    // The program stops by itself after 30,000 transfers. Any other reason is a
    // check that failed.
    if (reason.startsWith("The demo has ended")) set({ phase: "ended", message: "" });
    else set({ phase: "failed", message: reason });
  }
}

// Time only passes while someone can see the demo.
function run() {
  clearInterval(timer);
  if (state.phase !== "running" || state.isPaused || !isVisible) return;
  let before = performance.now();
  timer = setInterval(() => {
    const now = performance.now();
    const passed = Math.min(now - before, 250); // a slow device just runs slower
    before = now;
    try {
      step(passed);
    } catch (error) {
      fail(error);
    }
  }, tick);
}

export function setVisible(visible: boolean) {
  isVisible = visible;
  run();
}

export function setPaused(isPaused: boolean) {
  set({ isPaused });
  run();
}

/** Does what a POST to the same path does in cmd/cluster. */
export function act(path: string) {
  if (state.phase !== "running") return;
  try {
    const problem = globalThis.raftDemo!.act(path);
    readSnapshot();
    set({ message: problem });
    if (state.isPaused) setPaused(false); // so that the effect can be seen
  } catch (error) {
    fail(error);
  }
}
