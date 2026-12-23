import { useRef } from "react";
import { useStepInView } from "./motion";

const steps = [
  { title: "The leader writes it down", text: "It adds the payment to its log and fsyncs. Payments that wait together share one fsync." },
  { title: "The followers save it too", text: "Each one fsyncs its own copy, then confirms." },
  { title: "A majority makes it final", text: "Once three of the five have it on disk, it is committed." },
  { title: "Every node applies it", text: "All in the same order. Overdrafts and repeated IDs are refused here, so every node agrees." },
  { title: "The client gets the answer", text: "Not before. A payment that was confirmed is already safe." },
];

/** What each node has done with the payment after each step. Node 1 leads. */
const progress = [
  ["Saved", "", "", "", ""],
  ["Saved", "Saved", "Saved", "", ""],
  ["Committed", "Committed", "Committed", "", ""],
  ["Applied", "Applied", "Applied", "Applied", "Applied"],
  ["Applied", "Applied", "Applied", "Applied", "Applied"],
];

const captions = ["On 1 of 5 disks", "On 3 of 5 disks", "Committed", "In all 5 books", "Paid"];

export function Payment() {
  const list = useRef<HTMLOListElement>(null);
  const step = useStepInView(list, steps.length);
  return (
    <section id="payment" className="payment" aria-labelledby="payment-title">
      <div className="container">
        <h2 id="payment-title" data-reveal="">
          One payment, written five times
        </h2>
        <div className="payment__body">
          <div className="payment__stage desk" data-step={step} aria-hidden="true">
            <p className="slip">
              <span>Alice pays Bob</span>
              <span className="slip__amount">300</span>
            </p>
            <p className="payment__caption" key={captions[step - 1]}>
              {captions[step - 1]}
            </p>
            <ul className="copies">
              {progress[step - 1].map((state, i) => (
                <li key={i} className={`copy${state ? " copy--has" : ""}${step >= 3 && state ? " copy--final" : ""}`}>
                  <span className="copy__tab">{i === 0 ? "Leader" : `Node ${i + 1}`}</span>
                  <span className="copy__sheet">
                    <span className="copy__entry">300</span>
                    <span className="copy__state">{state || "Waiting"}</span>
                  </span>
                </li>
              ))}
            </ul>
          </div>
          <ol className="payment__steps" ref={list}>
            {steps.map((s, i) => (
              <li key={s.title} data-now={i + 1 === step || undefined}>
                <h3>{s.title}</h3>
                <p>{s.text}</p>
              </li>
            ))}
          </ol>
        </div>
      </div>
    </section>
  );
}
