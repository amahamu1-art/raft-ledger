import { Button } from "@astryxdesign/core/Button";
import { Theme } from "@astryxdesign/core/theme";
import { useEffect, useRef, useState } from "react";
import { Benchmarks } from "./Benchmarks";
import { Demo } from "./Demo";
import { Hero } from "./Hero";
import { spreadFrom, useReveals } from "./motion";
import { Notes } from "./Notes";
import { Payment } from "./Payment";
import { Bug, Proof } from "./Proof";
import { Run } from "./Run";
import { ledgerTheme } from "./theme/ledger.js";

type Mode = "light" | "dark";

/** The chosen mode. It is undefined until the visitor picks one. */
function useMode() {
  const [mode, setMode] = useState<Mode>();
  const [systemIsDark, setSystemIsDark] = useState(false);
  useEffect(() => {
    setMode(document.documentElement.dataset.mode as Mode | undefined);
    const query = matchMedia("(prefers-color-scheme: dark)");
    const update = () => setSystemIsDark(query.matches);
    update();
    query.addEventListener("change", update);
    return () => query.removeEventListener("change", update);
  }, []);
  const isDark = mode ? mode === "dark" : systemIsDark;
  const toggle = () => {
    // Ask the page, not this render: quick presses can come before the next one.
    const now = document.documentElement.dataset.mode ?? (systemIsDark ? "dark" : "light");
    const next = now === "dark" ? "light" : "dark";
    document.documentElement.dataset.mode = next;
    try {
      localStorage.setItem("mode", next);
    } catch {
      // Private windows may refuse. The choice then lasts until the page closes.
    }
    setMode(next);
  };
  return { mode, isDark, toggle };
}

export function App() {
  const { mode, isDark, toggle } = useMode();
  const switcher = useRef<HTMLDivElement>(null);
  useReveals();
  return (
    <Theme theme={ledgerTheme} mode={mode ?? "system"}>
      <a className="skip" href="#main">
        Skip to content
      </a>
      <header className="nav">
        <div className="container">
          <a className="nav__name" href="/" aria-label="raft-ledger, home">
            raft-ledger
          </a>
          <nav aria-label="Sections">
            <a href="#demo">Demo</a>
            <a href="#payment">How it works</a>
            <a href="#proof">Proof</a>
            <a href="#speed">Speed</a>
            <a href="#run">Run it</a>
          </nav>
          <div ref={switcher}>
            <Button
              size="sm"
              label={isDark ? "Light mode" : "Dark mode"}
              onClick={() => spreadFrom(switcher.current, toggle)}
            />
          </div>
        </div>
      </header>
      <main id="main">
        <Hero />
        <Demo />
        <Payment />
        <Proof />
        <Bug />
        <Benchmarks />
        <Notes />
      </main>
      <Run />
    </Theme>
  );
}
