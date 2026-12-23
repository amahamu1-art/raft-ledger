// The shape of raftDemo.snapshot(), and how the page reads it. The rules are the
// same as in internal/dashboard/index.html.

export type ClusterNode = {
  id: number;
  up: boolean;
  cut_off: boolean;
  role: string;
  term: number;
  leader: number;
  commit_index: number;
  applied: number;
  customer_total: number;
};

export type ClusterEvent = { at: number; kind: string; text: string };

export type Snapshot = {
  now: number;
  nodes: ClusterNode[];
  leader: number;
  total: number;
  expected: number;
  transfers: number;
  rate?: { at: number; v: number }[] | null;
  events: ClusterEvent[] | null;
};

export type Row = {
  id: number;
  state: string;
  tone: "accent" | "neutral" | "warning" | "error";
  look: "leader" | "follower" | "cut" | "down";
  term: string;
  committed: string;
  money: string;
  isDown: boolean;
};

/** Shown where there is no value. */
export const none = "–";

export const count = (n: number) => Math.round(n).toLocaleString("en");

export const clock = (ms: number) => new Date(ms).toLocaleTimeString("en-GB");

/** The running leader of the latest term, if there is one. */
export function currentLeader(s: Snapshot): ClusterNode | undefined {
  const leader = s.nodes.find((n) => n.id === s.leader);
  return leader?.up && leader.role === "leader" ? leader : undefined;
}

export function toRows(s: Snapshot): Row[] {
  const leader = currentLeader(s);
  const furthest = Math.max(...s.nodes.map((n) => (n.up ? n.applied : 0)));
  return s.nodes.map((n) => {
    if (!n.up) {
      return { id: n.id, state: "Down", tone: "error", look: "down", term: none, committed: none, money: none, isDown: true };
    }
    const role =
      n === leader ? "Leader" : n.role === "leader" ? "Old leader" : n.role === "candidate" ? "Candidate" : "Follower";
    const [state, tone]: [string, Row["tone"]] = n.cut_off
      ? [`${role}, cut off`, "warning"]
      : furthest - n.applied > 50
        ? [`${role}, catching up`, "warning"]
        : [role, n === leader ? "accent" : "neutral"];
    return {
      id: n.id,
      state,
      tone,
      look: n.cut_off ? "cut" : n === leader ? "leader" : "follower",
      term: count(n.term),
      committed: count(n.commit_index),
      money: count(n.customer_total),
      isDown: false,
    };
  });
}

/** Five rows without values, for the time before the demo has loaded. */
export const emptyRows: Row[] = [1, 2, 3, 4, 5].map((id) => ({
  id,
  state: "Not started",
  tone: "neutral",
  look: "follower",
  term: none,
  committed: none,
  money: none,
  isDown: false,
}));

export function writeStatus(s: Snapshot): string {
  const groups = [true, false].map((cut) => s.nodes.filter((n) => n.up && n.cut_off === cut).length);
  if (Math.max(...groups) <= s.nodes.length / 2) return "Paused: no majority";
  const rate = s.rate?.at(-1)?.v ?? 0;
  return !currentLeader(s) || rate === 0 ? "Paused: no leader yet" : "Accepting payments";
}

export function totalStatus(s: Snapshot): string {
  if (s.transfers === 0) return "Opening the accounts";
  return s.total === s.expected ? "Exactly what was deposited" : `Wrong: ${count(s.expected)} was deposited`;
}
