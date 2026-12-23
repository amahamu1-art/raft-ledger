const decisions = [
  ["Save first, then speak", "A node saves every promise to disk before sending it, so a crash cannot undo it."],
  ["Reads ask a majority", "A replaced leader may not know it, so it checks before answering."],
  ["The client picks the ID", "After a timeout, sending the payment again never pays twice."],
  ["If fsync fails, stop", "A second try can report success after the data was dropped."],
  ["No locks in the core", "One goroutine calls it, so one seed can replay a whole run."],
];

const limits = [
  "Logs grow forever. There are no snapshots.",
  "The list of nodes is fixed at the start.",
  "There is no authentication or encryption.",
  "A cut-off leader takes requests for 3 seconds, but never confirms them.",
  "After a timeout, the first attempt could in theory succeed even if its retry was refused.",
  "A damaged last log record is removed, even if it was confirmed.",
  "After a failed fsync and a restart, a node may show data that never reached the disk.",
];

export function Notes() {
  return (
    <section id="decisions" className="notes" aria-labelledby="notes-title">
      <div className="container">
        <div>
          <h2 id="notes-title" data-reveal="">Why it is built this way</h2>
          <dl className="notes__decisions">
            {decisions.map(([title, text]) => (
              <div key={title} data-reveal="">
                <dt>{title}</dt>
                <dd>{text}</dd>
              </div>
            ))}
          </dl>
        </div>
        <div className="notes__limits page" data-reveal="">
          <h2>What it does not do</h2>
          <ul>
            {limits.map((limit) => (
              <li key={limit}>{limit}</li>
            ))}
          </ul>
        </div>
      </div>
    </section>
  );
}
