import { Banner } from "@astryxdesign/core/Banner";
import { Button } from "@astryxdesign/core/Button";
import { Theme } from "@astryxdesign/core/theme";
import { useEffect, useRef } from "react";
import { clock, count, currentLeader, emptyRows, none, toRows, totalStatus, writeStatus } from "./cluster";
import { Pages } from "./Pages";
import { act, setPaused, setVisible, start, useDemo } from "./program";
import { ledgerTheme } from "./theme/ledger.js";

/** Starts the download once the rest of the page has loaded. */
function useLoadAfterPage() {
  useEffect(() => {
    const connection = (navigator as { connection?: { saveData?: boolean } }).connection;
    if (connection?.saveData) return; // then the visitor decides
    const begin = () => void start();
    if (document.readyState === "complete") begin();
    else window.addEventListener("load", begin, { once: true });
    return () => window.removeEventListener("load", begin);
  }, []);
}

export function Demo() {
  const { phase, snapshot, isPaused, message } = useDemo();
  const section = useRef<HTMLElement>(null);
  useLoadAfterPage();
  useEffect(() => {
    const observer = new IntersectionObserver(([entry]) => setVisible(entry.isIntersecting), { rootMargin: "-1px" });
    observer.observe(section.current!);
    return () => observer.disconnect();
  }, []);

  const isRunning = phase === "running";
  const leader = snapshot ? currentLeader(snapshot) : undefined;
  const isCut = snapshot?.nodes.some((n) => n.cut_off) ?? false;
  const events = (snapshot?.events ?? []).toReversed();

  return (
    <section id="demo" className="demo desk" ref={section} tabIndex={-1} aria-labelledby="demo-title">
      <Theme theme={ledgerTheme} mode="dark">
        <div className="container">
          <div className="demo__head">
            <div className="demo__intro">
              <h2 id="demo-title">Kill the leader and check the total</h2>
              <p className="lead">The real Go code, running in your browser on a simulated network and disks.</p>
            </div>
            <dl className="demo__money">
              <dt>Money in all accounts</dt>
              <dd className="demo__total">{snapshot ? count(snapshot.total) : none}</dd>
              <dd>{snapshot ? totalStatus(snapshot) : phase === "loading" ? "Waiting for the cluster" : "Not running"}</dd>
            </dl>
          </div>

          <div className="demo__status">
            <p role="status">
              {phase === "idle" && "The demo is a 4.8 MB download."}
              {phase === "loading" && "Loading the Go program, 4.8 MB…"}
              {isRunning && (isPaused ? "Paused" : "Live")}
              {phase === "ended" && "This run stopped at 30,000 payments."}
              {phase === "failed" && "The demo is not running."}
            </p>
            {phase === "idle" && <Button size="sm" label="Load the demo" onClick={() => void start()} />}
            {phase === "ended" && <Button size="sm" label="Start again" onClick={() => void start()} />}
            {isRunning && (
              <Button size="sm" label={isPaused ? "Resume" : "Pause"} onClick={() => setPaused(!isPaused)} />
            )}
          </div>

          {phase === "failed" && (
            <Banner
              status="error"
              title="The demo could not run"
              description={`Reason: ${message}. The rest of this page works without it.`}
              endContent={<Button size="sm" label="Try again" onClick={() => void start()} />}
            />
          )}

          <ol className="demo__controls">
            <li>
              <Button
                variant="primary"
                width="100%"
                label="Kill the leader"
                isDisabled={!isRunning || !leader}
                onClick={() => leader && act(`/nodes/${leader.id}/kill`)}
              />
              <p>Another node takes over.</p>
            </li>
            <li>
              <Button
                width="100%"
                label="Cut off two nodes"
                isDisabled={!isRunning || !leader || isCut}
                onClick={() => act("/partition")}
              />
              <p>The leader and one follower lose the rest.</p>
            </li>
            <li>
              <Button
                width="100%"
                label="Heal the network"
                isDisabled={!isRunning || !isCut}
                onClick={() => act("/heal")}
              />
              <p>The old leader steps down.</p>
            </li>
          </ol>
          <p className="demo__problem" role="alert">
            {isRunning && message && `That did not work: ${message}.`}
          </p>

          <Pages
            label="The five nodes"
            rows={snapshot ? toRows(snapshot) : emptyRows}
            onRestart={isRunning ? (id) => act(`/nodes/${id}/restart`) : undefined}
          />

          <div className="demo__body">
            <div>
              <h3 id="log-title">What happened</h3>
              <ol className="demo__log" role="log" aria-labelledby="log-title" tabIndex={0}>
                {events.length === 0 && <li>Nothing yet</li>}
                {events.map((e) => (
                  <li key={`${e.at} ${e.text}`}>
                    <time dateTime={new Date(e.at).toISOString()}>{clock(e.at)}</time>
                    {e.text}
                  </li>
                ))}
              </ol>
            </div>
            <dl className="demo__figures">
              <div>
                <dt>Transfers per second</dt>
                <dd className="demo__figure">{snapshot ? count(snapshot.rate?.at(-1)?.v ?? 0) : none}</dd>
                <dd>{snapshot ? writeStatus(snapshot) : "Not running"}</dd>
              </div>
              <div>
                <dt>Transfers completed</dt>
                <dd className="demo__figure">{snapshot ? count(snapshot.transfers) : none}</dd>
                <dd>
                  {leader ? `Node ${leader.id} leads term ${leader.term}` : snapshot ? "No leader right now" : "Not running"}
                </dd>
              </div>
            </dl>
          </div>
        </div>
      </Theme>
    </section>
  );
}
