import type { CSSProperties } from "react";

// From the Benchmarks section of the README: 64 clients, fsync on.
const speeds = [
  { name: "1 node", value: 7509 },
  { name: "3 nodes", value: 1342 },
  { name: "5 nodes", value: 1106, isMain: true },
  { name: "5 nodes, one fsync per payment", value: 86 },
];
const fastest = Math.max(...speeds.map((s) => s.value));

export function Benchmarks() {
  return (
    <section id="speed" className="speed" aria-labelledby="speed-title">
      <div className="container">
        <div className="speed__head" data-reveal="">
          <h2 id="speed-title">1,106 transactions a second, on one laptop</h2>
          <p className="lead">
            All five nodes shared one Apple M4 and one disk, with no real network delay. Separate machines would give
            different numbers.
          </p>
        </div>
        <div className="speed__body">
          <figure data-reveal="">
            <figcaption>Transactions per second with 64 clients</figcaption>
            <dl className="bars">
              {speeds.map((s) => (
                <div key={s.name} className={s.isMain ? "bars__main" : undefined}>
                  <dt>{s.name}</dt>
                  <dd>
                    <span className="bars__bar" style={{ "--share": s.value / fastest } as CSSProperties} />
                    {s.value.toLocaleString("en")}
                  </dd>
                </div>
              ))}
            </dl>
          </figure>
          <div className="speed__pause" data-reveal="">
            <h3>When the leader is killed</h3>
            <p className="speed__figure">608 ms</p>
            <p>Median time until writes are back, over 30 kills. The longest took 914 ms.</p>
          </div>
        </div>
      </div>
    </section>
  );
}
