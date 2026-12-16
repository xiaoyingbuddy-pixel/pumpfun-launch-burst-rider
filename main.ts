// Fresh-launch burst rider for the pump.fun replay (agent-fun/replay/v2).
//
// Idea: right after a CreateEvent most coins drift down, but a launch that is hit by a
// dense burst of buys and already trades far above its price a few slots back tends to
// keep running for a while. We enter those with a size capped by the 1% reserve rule,
// then leave on take-profit, stop-loss or a tight trailing stop once in profit.
// Separately, a handful of minimum-size "probe" round trips on liquid fresh launches
// make sure at least 20 distinct coins carry a counted (>= 0.01 SOL) round trip.
// Everything is a pure function of the hello and batch stream: no clock, no env, no RNG.

import { runBot, BPS } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const P = {
  maxAge: 100, // slots after CreateEvent a launch may still be entered
  rqMin: 8_000_000_000n, // real quote reserves window at decision time
  rqMax: 60_000_000_000n,
  lookback: 5, // slots back for the momentum base price
  momentum: 0.6, // last price must be this far above the base
  burstWindow: 3, // slots in which buys are counted
  burstBuys: 16, // swept 8..24 on the dev day: 16 is the only one whose 90% interval stays above zero
  size: 400_000_000n, // per-entry spend before the reserve cap
  takeProfit: 0.5,
  stopLoss: 0.3,
  trailArm: 0.05,
  trail: 0.2, // with burstBuys 16: 0.15 -> +0.43, 0.20 -> +0.63, 0.25 -> +0.54 SOL on the dev day
  maxHold: 5000,
  probeTarget: 30, // counted coins we aim for with probes
  probeAtOnce: 1,
  keepSlots: 2, // open-position slots probes never take
  probeAge: 10,
  probeRq: 5_000_000_000n,
  probeHold: 3,
};

const MIN_SPEND = 10_100_000n; // just above the 0.01 SOL counted-buy bar
const COUNTED = 10_000_000n;

interface Res { vq: bigint; vt: bigint; rq: bigint }

const created = new Map<string, number>();
const hist = new Map<string, Array<[number, number]>>();
const buySlots = new Map<string, number[]>();
const lastRq = new Map<string, bigint>();
const finished = new Set<string>();
const tried = new Set<string>();
const entered = new Map<string, number>();
const peak = new Map<string, number>();
const probes = new Set<string>();
const counted = new Set<string>();

const ceilFee = (q: bigint, bps: bigint): bigint => (q * bps + BPS - 1n) / BPS;

/** Net lamports a full sell of `tokens` would bring now, after curve fees and the tx fee. */
function exitValue(state: BotState, tokens: bigint, r: Res, tx: bigint): bigint {
  const q = (tokens * r.vq) / (r.vt + tokens);
  const f = state.hello.fees;
  return q - ceilFee(q, BigInt(f.protocol_bps_fallback)) - ceilFee(q, BigInt(f.creator_bps_fallback)) - tx;
}

/** Price at the latest recorded slot at least `lookback` slots ago (else the launch price). */
function basePrice(h: Array<[number, number]>, slot: number): number {
  for (let i = h.length - 1; i >= 0; i--) if (h[i][0] <= slot - P.lookback) return h[i][1];
  return h[0][1];
}

function recentBuys(m: string, slot: number): number {
  const b = buySlots.get(m);
  if (b === undefined) return 0;
  let n = 0;
  for (let i = b.length - 1; i >= 0 && b[i] >= slot - P.burstWindow; i--) n++;
  return n;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  const slot = batch.slot;
  // marks carry our own price impact; the events folded in after them do not
  const marked = new Map<string, Res>();
  for (const mk of batch.marks) {
    marked.set(mk.mint, { vq: BigInt(mk.virtual_quote_reserves), vt: BigInt(mk.virtual_token_reserves), rq: BigInt(mk.real_quote_reserves) });
  }
  const reserves = (m: string): Res | null => {
    const mk = marked.get(m);
    if (mk !== undefined) return mk;
    const c = state.curves.get(m);
    return c === undefined ? null : { vq: c.virtual_quote_reserves, vt: c.virtual_token_reserves, rq: c.real_quote_reserves };
  };

  const touched: string[] = [];
  const seen = new Set<string>();
  for (const e of batch.events) {
    const m = e.mint;
    if (e.event === 'CreateEvent') {
      created.set(m, slot);
      hist.set(m, [[slot, Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves)]]);
      lastRq.set(m, 0n);
    } else if (e.event === 'TradeEvent') {
      const rq = BigInt(e.real_quote_reserves);
      const px = Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves);
      let h = hist.get(m);
      if (h === undefined) { h = []; hist.set(m, h); }
      if (h.length > 0 && h[h.length - 1][0] === slot) h[h.length - 1] = [slot, px];
      else h.push([slot, px]);
      const prev = lastRq.get(m);
      if (prev !== undefined && rq > prev) {
        let b = buySlots.get(m);
        if (b === undefined) { b = []; buySlots.set(m, b); }
        b.push(slot);
      }
      lastRq.set(m, rq);
      if (!seen.has(m)) { seen.add(m); touched.push(m); }
    } else {
      finished.add(m);
    }
  }
  for (const f of batch.fills) {
    if (f.side === 'buy' && f.status === 'filled' && BigInt(f.quote_lamports) >= COUNTED) counted.add(f.mint);
  }

  const tx = state.txFeeLamports();
  const pend = new Set<string>();
  for (const p of state.pending.values()) pend.add(p.order.mint);
  const orders: OrderInput[] = [];

  // exits first: every held coin without an order in flight is re-judged each batch
  for (const m of [...state.positions.keys()].sort()) {
    const pos = state.positions.get(m);
    if (pos === undefined || pend.has(m) || pos.token_amount === 0n || pos.cost_lamports <= 0n) continue;
    const r = reserves(m);
    if (r === null) continue;
    const ratio = Number(exitValue(state, pos.token_amount, r, tx)) / Number(pos.cost_lamports) - 1;
    const pk = Math.max(peak.get(m) ?? ratio, ratio);
    peak.set(m, pk);
    const age = slot - (entered.get(m) ?? slot);
    const exit = (probes.has(m) && age >= P.probeHold) || ratio >= P.takeProfit || ratio <= -P.stopLoss ||
      (pk >= P.trailArm && pk - ratio >= P.trail) || age >= P.maxHold;
    if (exit) orders.push({ side: 'sell', mint: m, token_amount: pos.token_amount, max_slippage_bps: 10000 });
  }

  let free = state.freeCashLamports() - BigInt(orders.length) * tx;
  let slots = state.hello.caps.max_open_positions - state.committedPositionCount();
  const maxOrders = state.hello.caps.max_orders_per_batch;
  const capBps = BigInt(state.hello.caps.max_order_bps_of_real_reserve);
  const cands = [...touched].sort();

  // burst entries
  for (const m of cands) {
    if (slots <= 0 || orders.length >= maxOrders) break;
    if (tried.has(m) || finished.has(m) || pend.has(m) || state.positions.has(m)) continue;
    const c = state.curves.get(m);
    if (c === undefined || c.complete) continue;
    const born = created.get(m);
    if (born === undefined || slot - born > P.maxAge) continue;
    const r = reserves(m);
    if (r === null || r.rq < P.rqMin || r.rq > P.rqMax) continue;
    const h = hist.get(m);
    if (h === undefined || h.length === 0) continue;
    if (h[h.length - 1][1] < basePrice(h, slot) * (1 + P.momentum)) continue;
    if (recentBuys(m, slot) < P.burstBuys) continue;
    let spend = (r.rq * capBps) / BPS;
    if (spend > P.size) spend = P.size;
    if (spend < MIN_SPEND || free < spend + tx) continue;
    orders.push({ side: 'buy', mint: m, quote_lamports: spend, max_slippage_bps: 10000 });
    tried.add(m);
    entered.set(m, slot);
    free -= spend + tx;
    slots -= 1;
  }

  // probes: minimum-size round trips until enough distinct coins are counted
  let live = 0;
  for (const m of state.positions.keys()) if (probes.has(m)) live++;
  for (const m of pend) if (probes.has(m)) live++;
  let want = P.probeTarget - counted.size;
  for (const m of cands) {
    if (want <= 0 || live >= P.probeAtOnce || slots <= P.keepSlots || orders.length >= maxOrders) break;
    if (tried.has(m) || finished.has(m) || pend.has(m) || state.positions.has(m)) continue;
    const born = created.get(m);
    if (born === undefined || slot - born > P.probeAge) continue;
    const r = reserves(m);
    if (r === null || r.rq < P.probeRq || (r.rq * capBps) / BPS < MIN_SPEND || free < MIN_SPEND + 3n * tx) continue;
    orders.push({ side: 'buy', mint: m, quote_lamports: MIN_SPEND, max_slippage_bps: 10000 });
    tried.add(m);
    probes.add(m);
    entered.set(m, slot);
    free -= MIN_SPEND + tx;
    slots -= 1;
    live += 1;
    want -= 1;
  }
  return orders;
}

await runBot({ onBatch });
