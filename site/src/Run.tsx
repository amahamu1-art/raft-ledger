import { Button } from "@astryxdesign/core/Button";
import { Theme } from "@astryxdesign/core/theme";
import { useState } from "react";
import { ledgerTheme } from "./theme/ledger.js";

const commands = [
  ["go run ./cmd/cluster", "Five nodes and the dashboard, on 127.0.0.1:8080"],
  ["./demo.sh", "Five real processes, driven with curl"],
  ["go test -race ./...", "Every test"],
];

function Command({ text, use }: { text: string; use: string }) {
  const [label, setLabel] = useState("Copy");
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text);
      setLabel("Copied");
    } catch {
      setLabel("Not copied");
    }
    setTimeout(() => setLabel("Copy"), 2000);
  };
  return (
    <li>
      <div>
        <pre className="command" tabIndex={0}>
          <code>{text}</code>
        </pre>
        <p>{use}</p>
      </div>
      <Button size="sm" label={label} aria-label={`${label}: ${text}`} onClick={() => void copy()} />
    </li>
  );
}

export function Run() {
  return (
    <Theme theme={ledgerTheme} mode="dark">
      <section id="run" className="run desk" aria-labelledby="run-title">
        <div className="container">
          <div data-reveal="">
            <h2 id="run-title">Run it on your own machine</h2>
            <p className="lead">You need Go 1.27 or later. Start in the project folder.</p>
          </div>
          <ul data-reveal="">
            {commands.map(([text, use]) => (
              <Command key={text} text={text} use={use} />
            ))}
          </ul>
        </div>
      </section>
      <footer className="foot desk">
        <div className="container">
          <div>
            <p className="foot__name">raft-ledger</p>
            <p>
              Built by Aaryan Mahamuni.{" "}
              <a className="foot__code" href="https://github.com/amahamu1-art/raft-ledger">
                See the code on GitHub
              </a>
            </p>
          </div>
          <p>
            Go standard library only. Raft follows{" "}
            <a href="https://raft.github.io/raft.pdf">the paper by Ongaro and Ousterhout</a>.
          </p>
        </div>
      </footer>
    </Theme>
  );
}
