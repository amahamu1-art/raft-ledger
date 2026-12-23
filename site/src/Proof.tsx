const damage = [
  ["150,201", "crashes"],
  ["171,581", "network partitions"],
  ["550,367", "transfers"],
];

export function Proof() {
  return (
    <section id="proof" className="proof lime" aria-labelledby="proof-title">
      <div className="container">
        <h2 id="proof-title" data-reveal="">
          2,000 runs of sabotage, no violation
        </h2>
        <dl className="proof__damage" data-reveal="">
          {damage.map(([number, name]) => (
            <div key={name}>
              <dt>{name}</dt>
              <dd>{number}</dd>
            </div>
          ))}
        </dl>
        <p className="lead" data-reveal="">
          After every run the money still added up, all nodes had identical books, and every history was checked for
          linearizability.
        </p>
      </div>
    </section>
  );
}

export function Bug() {
  return (
    <section className="bug" aria-labelledby="bug-title">
      <div className="container">
        <div className="bug__page page page--down" data-reveal="">
          <p className="page__tab">Seed 144</p>
          <div className="page__sheet">
            <p className="page__state">Stale read</p>
            <p>An old leader could answer with an old balance.</p>
          </div>
        </div>
        <div className="bug__story" data-reveal="">
          <h2 id="bug-title">The worst bug hid in a polite refusal</h2>
          <ol>
            <li>A node refused an old message, but repeated its read number.</li>
            <li>The old leader restarted and was elected again.</li>
            <li>It took that refusal as proof that it still led, and trusted its old balance.</li>
          </ol>
          <p>The seed is now a regression test:</p>
          <pre className="command" tabIndex={0}>
            <code>go test ./internal/sim -run TestRegressions -v</code>
          </pre>
        </div>
      </div>
    </section>
  );
}
