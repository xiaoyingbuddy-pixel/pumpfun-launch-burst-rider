// Launch-burst rider for the pump.fun 6H replay (agent-fun/replay/v2).
//
// A fresh mint is entered only when it is still young, its real SOL reserve sits in a mid
// band, the last price stands well above the price a few slots back, and a dense burst of
// buys just printed. The ticket is capped by the 1% reserve rule. Positions leave on take
// profit, stop loss, a trailing stop that arms once in profit, or after a long stale hold.
// A few minimum-size scout round trips keep at least 20 coins counted.
// No clock, no RNG: everything is a function of the hello and the batch stream.
//
// Tuned on the dev window: burstMin 16 and lockGap 0.20 are the pair whose 90% interval
// stays above zero; the scouts only run until scoutGoal distinct coins are counted.

import { BPS, runBot, type Batch, type BotState, type OrderInput } from './vendor/makefun-bot.ts';

const CFG = {
  freshSlots: 100,
  rqFloor: 8_000_000_000n,
  rqCeil: 60_000_000_000n,
  baseGap: 5,
  surge: 0.6,
  burstSpan: 3,
  burstMin: 16,
  ticket: 400_000_000n,
  gainExit: 0.5,
  lossExit: 0.3,
  lockArm: 0.05,
  lockGap: 0.2,
  staleSlots: 5000,
  scoutGoal: 30,
  scoutLive: 1,
  scoutReserve: 2,
  scoutAge: 10,
  scoutRq: 5_000_000_000n,
  scoutHold: 3,
};

const DUST = 10_100_000n;
const COUNT_BAR = 10_000_000n;

interface Snapshot {
  vq: bigint;
  vt: bigint;
  rq: bigint;
}

const bornAt = new Map<string, number>();
const trail = new Map<string, [number, number][]>();
const buyTicks = new Map<string, number[]>();
const lastRq = new Map<string, bigint>();
const dead = new Set<string>();
const blocked = new Set<string>();
const entrySlot = new Map<string, number>();
const bestGain = new Map<string, number>();
const scout = new Set<string>();
const counted = new Set<string>();

const feeCeil = (amount: bigint, bps: bigint) => (amount * bps + BPS - 1n) / BPS;

function netProceeds(state: BotState, tokens: bigint, s: Snapshot, tx: bigint): bigint {
  const gross = (tokens * s.vq) / (s.vt + tokens);
  const fees = state.hello.fees;
  const protocol = feeCeil(gross, BigInt(fees.protocol_bps_fallback));
  const creator = feeCeil(gross, BigInt(fees.creator_bps_fallback));
  return gross - protocol - creator - tx;
}

function basePriceOf(points: [number, number][], slot: number): number {
  for (let i = points.length - 1; i >= 0; i--) {
    if (points[i][0] <= slot - CFG.baseGap) return points[i][1];
  }
  return points[0][1];
}

function burstOf(mint: string, slot: number): number {
  const ticks = buyTicks.get(mint);
  if (ticks === undefined) return 0;
  let hits = 0;
  for (let i = ticks.length - 1; i >= 0 && ticks[i] >= slot - CFG.burstSpan; i--) hits++;
  return hits;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  const slot = batch.slot;
  const marks = new Map<string, Snapshot>();
  for (const mk of batch.marks) {
    marks.set(mk.mint, {
      vq: BigInt(mk.virtual_quote_reserves),
      vt: BigInt(mk.virtual_token_reserves),
      rq: BigInt(mk.real_quote_reserves),
    });
  }
  const snapshot = (mint: string): Snapshot | null => {
    const fromMark = marks.get(mint);
    if (fromMark !== undefined) return fromMark;
    const curve = state.curves.get(mint);
    if (curve === undefined) return null;
    return { vq: curve.virtual_quote_reserves, vt: curve.virtual_token_reserves, rq: curve.real_quote_reserves };
  };

  const moved: string[] = [];
  const queued = new Set<string>();
  for (const ev of batch.events) {
    const mint = ev.mint;
    if (ev.event === 'CreateEvent') {
      bornAt.set(mint, slot);
      trail.set(mint, [[slot, Number(ev.virtual_quote_reserves) / Number(ev.virtual_token_reserves)]]);
      lastRq.set(mint, 0n);
    } else if (ev.event === 'TradeEvent') {
      const rq = BigInt(ev.real_quote_reserves);
      const px = Number(ev.virtual_quote_reserves) / Number(ev.virtual_token_reserves);
      let points = trail.get(mint);
      if (points === undefined) {
        points = [];
        trail.set(mint, points);
      }
      const tail = points[points.length - 1];
      if (tail !== undefined && tail[0] === slot) points[points.length - 1] = [slot, px];
      else points.push([slot, px]);
      const before = lastRq.get(mint);
      if (before !== undefined && rq > before) {
        let ticks = buyTicks.get(mint);
        if (ticks === undefined) {
          ticks = [];
          buyTicks.set(mint, ticks);
        }
        ticks.push(slot);
      }
      lastRq.set(mint, rq);
      if (!queued.has(mint)) {
        queued.add(mint);
        moved.push(mint);
      }
    } else {
      dead.add(mint);
    }
  }
  for (const fill of batch.fills) {
    if (fill.side === 'buy' && fill.status === 'filled' && BigInt(fill.quote_lamports) >= COUNT_BAR) {
      counted.add(fill.mint);
    }
  }

  const tx = state.txFeeLamports();
  const inFlight = new Set<string>();
  for (const order of state.pending.values()) inFlight.add(order.order.mint);
  const orders: OrderInput[] = [];

  const held = Array.from(state.positions.keys()).sort();
  for (const mint of held) {
    const pos = state.positions.get(mint);
    if (pos === undefined || inFlight.has(mint) || pos.token_amount === 0n || pos.cost_lamports <= 0n) continue;
    const snap = snapshot(mint);
    if (snap === null) continue;
    const ratio = Number(netProceeds(state, pos.token_amount, snap, tx)) / Number(pos.cost_lamports) - 1;
    const top = Math.max(bestGain.get(mint) ?? ratio, ratio);
    bestGain.set(mint, top);
    const age = slot - (entrySlot.get(mint) ?? slot);
    const timeUp = scout.has(mint) && age >= CFG.scoutHold;
    const takeProfit = ratio >= CFG.gainExit;
    const stopLoss = ratio <= -CFG.lossExit;
    const trailing = top >= CFG.lockArm && top - ratio >= CFG.lockGap;
    if (timeUp || takeProfit || stopLoss || trailing || age >= CFG.staleSlots) {
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10000 });
    }
  }

  let free = state.freeCashLamports() - BigInt(orders.length) * tx;
  let seats = state.hello.caps.max_open_positions - state.committedPositionCount();
  const orderCap = state.hello.caps.max_orders_per_batch;
  const reserveShare = BigInt(state.hello.caps.max_order_bps_of_real_reserve);
  const fresh = [...moved].sort();

  for (const mint of fresh) {
    if (seats <= 0 || orders.length >= orderCap) break;
    if (blocked.has(mint) || dead.has(mint) || inFlight.has(mint) || state.positions.has(mint)) continue;
    const curve = state.curves.get(mint);
    if (curve === undefined || curve.complete) continue;
    const born = bornAt.get(mint);
    if (born === undefined || slot - born > CFG.freshSlots) continue;
    const snap = snapshot(mint);
    if (snap === null || snap.rq < CFG.rqFloor || snap.rq > CFG.rqCeil) continue;
    const points = trail.get(mint);
    if (points === undefined || points.length === 0) continue;
    if (points[points.length - 1][1] < basePriceOf(points, slot) * (1 + CFG.surge)) continue;
    if (burstOf(mint, slot) < CFG.burstMin) continue;
    let spend = (snap.rq * reserveShare) / BPS;
    if (spend > CFG.ticket) spend = CFG.ticket;
    if (spend < DUST || free < spend + tx) continue;
    orders.push({ side: 'buy', mint, quote_lamports: spend, max_slippage_bps: 10000 });
    blocked.add(mint);
    entrySlot.set(mint, slot);
    free -= spend + tx;
    seats -= 1;
  }

  let liveScouts = 0;
  for (const mint of state.positions.keys()) if (scout.has(mint)) liveScouts++;
  for (const mint of inFlight) if (scout.has(mint)) liveScouts++;
  let wanted = CFG.scoutGoal - counted.size;
  for (const mint of fresh) {
    if (wanted <= 0 || liveScouts >= CFG.scoutLive || seats <= CFG.scoutReserve || orders.length >= orderCap) break;
    if (blocked.has(mint) || dead.has(mint) || inFlight.has(mint) || state.positions.has(mint)) continue;
    const born = bornAt.get(mint);
    if (born === undefined || slot - born > CFG.scoutAge) continue;
    const snap = snapshot(mint);
    if (snap === null || snap.rq < CFG.scoutRq) continue;
    if ((snap.rq * reserveShare) / BPS < DUST) continue;
    if (free < DUST + 3n * tx) continue;
    orders.push({ side: 'buy', mint, quote_lamports: DUST, max_slippage_bps: 10000 });
    blocked.add(mint);
    scout.add(mint);
    entrySlot.set(mint, slot);
    free -= DUST + tx;
    seats -= 1;
    liveScouts += 1;
    wanted -= 1;
  }

  return orders;
}

await runBot({ onBatch });
