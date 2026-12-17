// Deterministic pump.fun paper-trading bot (agent-fun/replay/v2).
//
// Strategy: follow fresh buy-flow momentum on bonding curves that already
// have some real SOL reserve (so the 1%-of-reserve order cap still allows a
// meaningful ticket), take profits / cut losses quickly, and keep a relaxed
// "pace filler" mode so the 20-coin round-trip guardrail is met even in a
// quiet window. No randomness, no wall clock: every decision derives from
// the event stream, so two runs produce byte-identical replies.

import { createInterface } from "node:readline";

const SOL = 1_000_000_000;
const WINDOW_SEC = 6 * 3600; // final/dev window length
const MAX_POSITIONS = 5;
const MAX_ORDERS_PER_BATCH = 16;

type Trade = { slot: number; sol: number; buy: boolean; user: string };
type MintState = {
  mint: string;
  creator: string;
  createdSlot: number; // -1 if first seen via a trade
  firstSlot: number;
  lastSlot: number;
  price: number; // lamports per raw token unit (virtual reserves ratio)
  realSol: number; // lamports in the real reserve
  complete: boolean;
  creatorSoldSlot: number;
  trades: Trade[];
  priceHist: Array<[number, number]>; // [slot, price], thinned
  lastExitSlot: number;
  entries: number;
};
type PositionMeta = {
  entrySlot: number;
  peakRatio: number;
  filler: boolean;
};

const mints = new Map<string, MintState>();
const positionMeta = new Map<string, PositionMeta>();
const pendingBuy = new Map<string, string>(); // client_id -> mint
const pendingSell = new Map<string, string>(); // client_id -> mint
const pendingBuyMints = new Set<string>();
const pendingSellMints = new Set<string>();
const roundTripMints = new Set<string>(); // buy filled >= 0.01 SOL and later sold
const boughtMints = new Map<string, number>(); // mint -> filled buy lamports
let orderCounter = 0;
let startTs = -1; // first event timestamp (seconds)
let lastPruneSlot = 0;

function num(s: string | undefined): number {
  if (!s) return 0;
  const v = Number(s);
  return Number.isFinite(v) ? v : 0;
}

function stateFor(mint: string, slot: number): MintState {
  let st = mints.get(mint);
  if (!st) {
    st = {
      mint,
      creator: "",
      createdSlot: -1,
      firstSlot: slot,
      lastSlot: slot,
      price: 0,
      realSol: 0,
      complete: false,
      creatorSoldSlot: -1,
      trades: [],
      priceHist: [],
      lastExitSlot: -1_000_000,
      entries: 0,
    };
    mints.set(mint, st);
  }
  return st;
}

function notePrice(st: MintState, slot: number): void {
  if (st.price <= 0) return;
  const h = st.priceHist;
  if (h.length === 0 || slot - h[h.length - 1][0] >= 8) {
    h.push([slot, st.price]);
  } else {
    h[h.length - 1][1] = st.price;
  }
  while (h.length > 2 && slot - h[0][0] > 900) h.shift();
}

function priceAgo(st: MintState, slot: number, ago: number): number {
  const target = slot - ago;
  let best = 0;
  for (const [s, p] of st.priceHist) {
    if (s <= target) best = p;
    else break;
  }
  return best;
}

type Flow = {
  buySol: number;
  sellSol: number;
  net: number;
  trades: number;
  buyers: number;
  biggestBuy: number;
};

function flow(st: MintState, slot: number, span: number): Flow {
  const from = slot - span;
  let buySol = 0;
  let sellSol = 0;
  let trades = 0;
  let biggestBuy = 0;
  const buyers = new Set<string>();
  for (let i = st.trades.length - 1; i >= 0; i--) {
    const t = st.trades[i];
    if (t.slot < from) break;
    trades++;
    if (t.buy) {
      buySol += t.sol;
      if (t.sol > biggestBuy) biggestBuy = t.sol;
      buyers.add(t.user);
    } else {
      sellSol += t.sol;
    }
  }
  return { buySol, sellSol, net: buySol - sellSol, trades, buyers: buyers.size, biggestBuy };
}

function prune(slot: number): void {
  if (slot - lastPruneSlot < 500) return;
  lastPruneSlot = slot;
  for (const [mint, st] of mints) {
    if (
      slot - st.lastSlot > 4000 &&
      !positionMeta.has(mint) &&
      !pendingBuyMints.has(mint)
    ) {
      mints.delete(mint);
    }
  }
}

function onEvent(ev: any, touched: Set<string>): void {
  const slot = typeof ev.slot === "number" ? ev.slot : 0;
  if (startTs < 0) {
    const ts = num(ev.timestamp);
    if (ts > 0) startTs = ts;
  }
  if (ev.event === "CreateEvent") {
    const st = stateFor(ev.mint, slot);
    st.creator = ev.creator || "";
    st.createdSlot = slot;
    st.lastSlot = slot;
    const vt = num(ev.virtual_token_reserves);
    const vs = num(ev.virtual_quote_reserves) || num(ev.virtual_sol_reserves);
    if (vt > 0 && vs > 0) st.price = vs / vt;
    notePrice(st, slot);
    return;
  }
  if (ev.event === "CompleteEvent") {
    const st = stateFor(ev.mint, slot);
    st.complete = true;
    st.lastSlot = slot;
    touched.add(ev.mint);
    return;
  }
  if (ev.event !== "TradeEvent") return;
  const st = stateFor(ev.mint, slot);
  st.lastSlot = slot;
  if (!st.creator && ev.creator) st.creator = ev.creator;
  const vt = num(ev.virtual_token_reserves);
  const vs = num(ev.virtual_quote_reserves) || num(ev.virtual_sol_reserves);
  if (vt > 0 && vs > 0) st.price = vs / vt;
  st.realSol = num(ev.real_quote_reserves) || num(ev.real_sol_reserves);
  const sol = num(ev.quote_amount) || num(ev.sol_amount);
  const isBuy = ev.is_buy === true;
  st.trades.push({ slot, sol, buy: isBuy, user: ev.user || "" });
  if (st.trades.length > 400) st.trades.splice(0, st.trades.length - 400);
  if (!isBuy && st.creator && ev.user === st.creator) st.creatorSoldSlot = slot;
  notePrice(st, slot);
  touched.add(ev.mint);
}

function onFill(f: any): void {
  const cid: string = f.client_id || "";
  if (pendingBuy.has(cid)) {
    const mint = pendingBuy.get(cid) as string;
    pendingBuy.delete(cid);
    pendingBuyMints.delete(mint);
    if (f.status === "filled") {
      boughtMints.set(mint, (boughtMints.get(mint) || 0) + num(f.quote_lamports));
      if (!positionMeta.has(mint)) {
        positionMeta.set(mint, { entrySlot: f.slot || 0, peakRatio: 1, filler: false });
      }
    }
  } else if (pendingSell.has(cid)) {
    const mint = pendingSell.get(cid) as string;
    pendingSell.delete(cid);
    pendingSellMints.delete(mint);
    if (f.status === "filled") {
      if ((boughtMints.get(mint) || 0) >= 10_000_000) roundTripMints.add(mint);
      const st = mints.get(mint);
      if (st) st.lastExitSlot = f.slot || 0;
    }
  }
}

function decide(msg: any): any[] {
  const slot: number = msg.slot || 0;
  const touched = new Set<string>();
  for (const ev of msg.events || []) onEvent(ev, touched);
  for (const m of msg.marks || []) {
    const st = stateFor(m.mint, slot);
    const vt = num(m.virtual_token_reserves);
    const vs = num(m.virtual_quote_reserves);
    if (vt > 0 && vs > 0) st.price = vs / vt;
    st.realSol = num(m.real_quote_reserves);
    if (slot > st.lastSlot) st.lastSlot = slot;
  }
  for (const f of msg.fills || []) onFill(f);
  prune(slot);

  const account = msg.account || { cash_lamports: "0", positions: [] };
  const cash = num(account.cash_lamports);
  const positions: any[] = account.positions || [];
  const held = new Set<string>();
  for (const p of positions) {
    held.add(p.mint);
    if (!positionMeta.has(p.mint)) {
      positionMeta.set(p.mint, { entrySlot: slot, peakRatio: 1, filler: false });
    }
  }
  for (const mint of [...positionMeta.keys()]) {
    if (!held.has(mint) && !pendingBuyMints.has(mint)) positionMeta.delete(mint);
  }

  // Elapsed fraction of the 6h window from event timestamps.
  let elapsedFrac = 0;
  let nowTs = -1;
  const evs = msg.events || [];
  for (let i = evs.length - 1; i >= 0; i--) {
    const ts = num(evs[i].timestamp);
    if (ts > 0) {
      nowTs = ts;
      break;
    }
  }
  if (startTs > 0 && nowTs > startTs) {
    elapsedFrac = Math.min(1, (nowTs - startTs) / WINDOW_SEC);
  }
  const lateWindow = elapsedFrac > 0.965; // last ~12 minutes: flatten
  const noNewEntries = elapsedFrac > 0.93;

  const orders: any[] = [];
  const nextId = (prefix: string): string => `${prefix}-${++orderCounter}`;

  // ---- exits first ----
  for (const p of positions) {
    if (orders.length >= MAX_ORDERS_PER_BATCH) break;
    const mint: string = p.mint;
    if (pendingSellMints.has(mint)) continue;
    const st = mints.get(mint);
    const meta = positionMeta.get(mint);
    const tokens = num(p.token_amount);
    const cost = num(p.cost_lamports);
    if (tokens <= 0) continue;
    const markValue = st && st.price > 0 ? tokens * st.price : cost;
    const ratio = cost > 0 ? markValue / cost : 1;
    if (meta && ratio > meta.peakRatio) meta.peakRatio = ratio;
    const heldSlots = meta ? slot - meta.entrySlot : 0;

    let sell = false;
    if (lateWindow) sell = true;
    else if (st && st.complete) sell = true;
    else if (ratio >= 1.2) sell = true; // take profit
    else if (meta && meta.peakRatio >= 1.1 && ratio <= meta.peakRatio * 0.93) sell = true; // trailing
    else if (ratio <= 0.9) sell = true; // stop loss
    else if (meta && meta.filler && heldSlots > 160) sell = true; // filler round trip done
    else if (heldSlots > 1000 && ratio < 1.03) sell = true; // stale
    else if (heldSlots > 2200) sell = true; // hard time stop
    else if (st && heldSlots > 60) {
      const f = flow(st, slot, 75);
      if (f.sellSol > 0.8 * SOL && f.sellSol > f.buySol * 2 && ratio < 1.06) sell = true;
      if (st.creatorSoldSlot > 0 && slot - st.creatorSoldSlot < 75 && ratio < 1.02) sell = true;
    }

    if (sell) {
      const cid = nextId("s");
      orders.push({
        side: "sell",
        client_id: cid,
        mint,
        token_amount: String(p.token_amount),
        max_slippage_bps: 3000,
      });
      pendingSell.set(cid, mint);
      pendingSellMints.add(mint);
    }
  }

  // ---- entries ----
  const openCount = positions.length + pendingBuyMints.size;
  let slotsFree = MAX_POSITIONS - openCount;
  if (!noNewEntries && slotsFree > 0 && cash > 0.05 * SOL) {
    // Guardrail pacing: aim for >=24 distinct round trips by the end.
    const progress = roundTripMints.size + positions.length + pendingBuyMints.size;
    const paceTarget = Math.max(5, 26 * elapsedFrac);
    const behindPace = elapsedFrac > 0.04 && progress < paceTarget;
    const desperate = elapsedFrac > 0.8 && roundTripMints.size < 21;

    type Cand = { st: MintState; score: number; ticket: number; filler: boolean };
    const cands: Cand[] = [];
    for (const mint of touched) {
      const st = mints.get(mint);
      if (!st || st.complete || st.price <= 0) continue;
      if (held.has(mint) || pendingBuyMints.has(mint) || pendingSellMints.has(mint)) continue;
      if (slot - st.lastSlot > 30) continue;
      if (slot - st.lastExitSlot < 600) continue; // cooldown after an exit
      if (st.creatorSoldSlot > 0 && slot - st.creatorSoldSlot < 400) continue;
      const real = st.realSol;
      if (real < 1.5 * SOL || real > 78 * SOL) continue;
      // Order cap is 1% of real reserve; stay under it with headroom for
      // reserve movement during the 2-slot latency.
      const capTicket = Math.floor(real * 0.0085);
      if (capTicket < 13_000_000) continue; // must clear the 0.01 SOL bar

      const f = flow(st, slot, 125);
      let past = priceAgo(st, slot, 125);
      if (past <= 0 && st.priceHist.length > 0 && slot - st.priceHist[0][0] >= 25) {
        // Young coin: measure momentum from its earliest recorded price
        // instead of waiting for a full 125-slot history while it runs.
        past = st.priceHist[0][1];
      }
      const momentum = past > 0 ? st.price / past - 1 : 0;
      const buyShare = f.buySol + f.sellSol > 0 ? f.buySol / (f.buySol + f.sellSol) : 0;

      let filler = false;
      let ok = false;
      if (
        f.buySol >= 1.1 * SOL &&
        f.net >= 0.7 * SOL &&
        buyShare >= 0.62 &&
        f.buyers >= 4 &&
        f.trades >= 6 &&
        momentum >= 0.03 &&
        momentum <= 0.85 &&
        f.biggestBuy <= f.buySol * 0.65
      ) {
        ok = true;
      } else if (
        (behindPace || desperate) &&
        f.buySol >= (desperate ? 0.15 : 0.35) * SOL &&
        f.net > 0 &&
        buyShare >= 0.55 &&
        f.buyers >= 2 &&
        momentum >= -0.02 &&
        momentum <= 0.6
      ) {
        ok = true;
        filler = true;
      }
      if (!ok) continue;

      const want = filler ? 0.05 * SOL : 0.45 * SOL;
      const ticket = Math.floor(Math.min(capTicket, want, cash * 0.15));
      if (ticket < 13_000_000) continue;
      const score =
        (f.net / SOL) * Math.sqrt(f.buyers) * (1 + Math.min(momentum, 0.5)) *
        (roundTripMints.has(mint) || boughtMints.has(mint) ? 0.4 : 1);
      cands.push({ st, score, ticket, filler });
    }
    cands.sort((a, b) => b.score - a.score || (a.st.mint < b.st.mint ? -1 : 1));

    let buysThisBatch = 0;
    for (const c of cands) {
      if (slotsFree <= 0 || buysThisBatch >= 3) break;
      if (orders.length >= MAX_ORDERS_PER_BATCH) break;
      const cid = nextId("b");
      orders.push({
        side: "buy",
        client_id: cid,
        mint: c.st.mint,
        quote_lamports: String(c.ticket),
        max_slippage_bps: 2000,
      });
      pendingBuy.set(cid, c.st.mint);
      pendingBuyMints.add(c.st.mint);
      positionMeta.set(c.st.mint, { entrySlot: slot, peakRatio: 1, filler: c.filler });
      c.st.entries++;
      slotsFree--;
      buysThisBatch++;
    }
  }

  return orders;
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line: string) => {
  if (!line.trim()) return;
  let msg: any;
  try {
    msg = JSON.parse(line);
  } catch {
    return;
  }
  if (msg.type === "batch") {
    let orders: any[] = [];
    try {
      orders = decide(msg);
    } catch {
      orders = [];
    }
    process.stdout.write(JSON.stringify({ type: "reply", seq: msg.seq, orders }) + "\n");
  } else if (msg.type === "done") {
    rl.close();
  }
  // "hello" needs no reply.
});
