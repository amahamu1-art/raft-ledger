import { Button } from "@astryxdesign/core/Button";
import { StatusDot } from "@astryxdesign/core/StatusDot";
import type { Row } from "./cluster";

type Props = {
  label: string;
  rows: Row[];
  onRestart?: (id: number) => void;
};

/** The five nodes as five copies of one accounts book. */
export function Pages({ label, rows, onRestart }: Props) {
  return (
    <ul className="pages" aria-label={label}>
      {rows.map((row) => (
        <li key={row.id} className={`page page--${row.look}`}>
          <p className="page__tab">Node {row.id}</p>
          <div className="page__sheet">
            <p className="page__state">
              {!row.isDown && (
                <span aria-hidden="true">
                  <StatusDot variant={row.tone} label={row.state} />
                </span>
              )}
              {row.state}
            </p>
            {row.isDown ? (
              onRestart && (
                <Button
                  size="sm"
                  label="Restart"
                  aria-label={`Restart node ${row.id}`}
                  onClick={() => onRestart(row.id)}
                />
              )
            ) : (
              <>
                <p className="page__total">
                  <span className="visually-hidden">Total: </span>
                  {row.money}
                </p>
                <dl className="page__facts">
                  <div>
                    <dt>Entries</dt>
                    <dd>{row.committed}</dd>
                  </div>
                  <div>
                    <dt>Term</dt>
                    <dd>{row.term}</dd>
                  </div>
                </dl>
              </>
            )}
          </div>
        </li>
      ))}
    </ul>
  );
}
