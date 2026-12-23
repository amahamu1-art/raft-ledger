import { Button } from "@astryxdesign/core/Button";
import { currentLeader, toRows, type Snapshot } from "./cluster";
import { Pages } from "./Pages";
import recorded from "./recorded.json";

const moment: Snapshot = recorded;
const killed = moment.nodes.find((n) => !n.up)!;
const leader = currentLeader(moment)!;

export function Hero() {
  return (
    <section className="hero">
      <div className="container">
        <h1>Five servers keep one set of books.</h1>
        <div className="hero__row">
          <p className="lead">Crash two and no money is lost, with Raft written from scratch.</p>
          <Button variant="primary" size="lg" label="Break the live cluster" href="#demo" />
        </div>
        <figure className="hero__visual" data-slot="hero" data-kind="product">
          <figcaption>
            From a recorded run: node {killed.id} was the leader until it crashed, then node {leader.id} took over.
          </figcaption>
          <Pages label="The five nodes after the leader crashed" rows={toRows(moment)} />
        </figure>
      </div>
    </section>
  );
}
