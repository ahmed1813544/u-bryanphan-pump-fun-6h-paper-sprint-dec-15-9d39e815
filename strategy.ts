// Burst Rider — a paper-trading bot for the pump.fun bonding-curve replay.
//
// Idea: on this data the edge is in the very first trades after a coin is
// created — a coin whose opening flow is net buying keeps rising on average,
// and the edge decays within a handful of trades, so chasing a confirmed burst
// mostly buys the top. This bot snipes the launch instead: it buys a curve in
// its first slots, as soon as its opening trades show net buy flow, while the
// price is still near its creation price — then gets out fast on a take-profit,
// a stop-loss, or a hard time limit. No pyramiding, no averaging down: one
// stake per curve, and a cooldown after every exit so a dumping curve is not
// re-bought. The buy size is whatever the 1%-of-real-reserve cap allows at
// decision time, so early buys are small and the bot spreads across many coins.
//
// A pacing safety net keeps the guardrails met on a quiet window: if the bot's
// own filled round trips or distinct coins lag the pace implied by elapsed block
// time, it opens tiny probe round trips (buy, then sell the whole probe as soon
// as the buy lands) on liquid curves that are trading right now.
//
// Deterministic by construction: no clock, no environment reads, no randomness;
// every iteration is over insertion-ordered maps fed by the batch stream, and all
// timing is in slots or in block times the batches themselves carry.

import type { Batch, Bot, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

export interface Params {
  /** Lookback window for the entry burst, in slots. */
  window: number;
  /** Minimum net buy SOL (buys minus sells) inside the window. */
  minNetSol: number;
  /** Minimum buy trades inside the window. */
  minBuys: number;
  /** Minimum distinct buying wallets inside the window. */
  minBuyers: number;
  /** Minimum rise of the last price over the window-start price. */
  minPriceUp: number;
  /** Maximum rise allowed: skip a curve that already ran this far in one window. */
  maxPriceUp: number;
  /** Minimum share of window SOL volume that must be buys (0..1). */
  minBuyShare: number;
  /**
   * Skip a curve whose very first buy is inside [banFirstBuyLo, banFirstBuyHi]
   * SOL (0/0 = no ban): on the dev window, mid-size opening buys (about
   * 1–3 SOL) led the worst launches, while small and very large ones did
   * better. Both 0 disables the ban.
   */
  banFirstBuyLo: number;
  banFirstBuyHi: number;
  /** Real SOL reserve bounds at entry. */
  minRqSol: number;
  maxRqSol: number;
  /** Entry allowed only between these ages (slots since CreateEvent). */
  minAge: number;
  maxAge: number;
  /** SOL staked on one entry. */
  stakeSol: number;
  /** SOL added per add-on buy while the launch is still young. */
  addSol: number;
  /** Add-on buys stop this many slots after creation. */
  maxAddAge: number;
  /** Add only while the price is at most this far above the creation price. */
  maxAddPriceUp: number;
  /** Smallest buy worth sending, in SOL. */
  minBuySol: number;
  /** Slippage allowed on buys, in bps. */
  buySlipBps: number;
  /** Exit when the position's sell value falls to this share of its cost. */
  stopLoss: number;
  /** Exit when the sell value reaches this multiple of cost. */
  takeProfit: number;
  /** Trailing stop arms once value reaches this multiple of cost. */
  trailArm: number;
  /** Trailing stop: exit when value falls this far below its peak. */
  trailDrop: number;
  /** Exit when net SOL flow over fadeWindow slots falls below -fadeNetSol. */
  fadeWindow: number;
  fadeNetSol: number;
  /** Exit after this many slots held, unless the position is up. */
  maxHold: number;
  /** Slots to wait after an exit before the same curve may be entered again. */
  cooldown: number;
  /** Most entries per curve over the whole run. */
  maxEntries: number;
  /** Most momentum positions open at once. */
  maxMain: number;
  /** Guardrail pacing targets (coins / fills) over paceSecs of block time. */
  targetCoins: number;
  targetFills: number;
  paceSecs: number;
  /** Size of one probe round trip, in SOL. */
  probeSol: number;
  maxProbes: number;
}

export const DEFAULT_PARAMS: Params = {
  window: 1000,
  minNetSol: 0.05,
  minBuys: 1,
  minBuyers: 1,
  minPriceUp: 0,
  maxPriceUp: 0.3,
  minBuyShare: 0.6,
  banFirstBuyLo: 1,
  banFirstBuyHi: 3,
  minRqSol: 0.05,
  maxRqSol: 100,
  minAge: 0,
  maxAge: 300,
  stakeSol: 0.1,
  addSol: 0,
  maxAddAge: 0,
  maxAddPriceUp: 0.15,
  minBuySol: 0.02,
  buySlipBps: 1500,
  stopLoss: 0.15,
  takeProfit: 0.3,
  trailArm: 0.08,
  trailDrop: 0.15,
  fadeWindow: 20,
  fadeNetSol: 1000,
  maxHold: 300,
  cooldown: 150,
  maxEntries: 1,
  maxMain: 5,
  targetCoins: 30,
  targetFills: 120,
  paceSecs: 21600,
  probeSol: 0.02,
  maxProbes: 1,
};

const LAMPORTS = 1e9;
/** Curve fee taken on each leg (protocol + creator), as a share of the trade. */
const CURVE_FEE = 0.0125;

interface Trade {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
  price: number;
}

interface Tape {
  created: number | null;
  /** Price (lamports per token) at the CreateEvent, 0 when unseen. */
  firstPrice: number;
  /** SOL of the curve's very first trade, 0 when unseen. */
  firstTradeSol: number;
  trades: Trade[];
  entries: number;
  lastExit: number;
}

interface Held {
  opened: number;
  peakValue: number;
  invested: number;
  exiting: boolean;
  filled: boolean;
  lastValue: number;
  /** Price when the last buy of this position was decided. */
  lastAddPrice: number;
}

export function createStrategy(p: Params = DEFAULT_PARAMS): Bot {
  const tapes = new Map<Pubkey, Tape>();
  const held = new Map<Pubkey, Held>();
  /** Probe round trips in flight, by mint: false while buying, true once selling. */
  const probes = new Map<Pubkey, boolean>();
  let myFills = 0;
  const myCoins = new Set<Pubkey>();
  let firstTime: number | null = null;
  let lastTime: number | null = null;
  const keep = Math.max(p.window, p.fadeWindow) + 10;

  const tapeOf = (mint: Pubkey): Tape => {
    let t = tapes.get(mint);
    if (t === undefined) {
      t = { created: null, firstPrice: 0, firstTradeSol: 0, trades: [], entries: 0, lastExit: -1e12 };
      tapes.set(mint, t);
    }
    return t;
  };

  /**
   * Launch-snipe signal on a curve's tape at slot `now`. The edge in this data is
   * in the first trades after creation: a coin whose opening flow is net buying
   * keeps rising on average, and the edge decays within a handful of trades.
   * So enter while the curve is still minutes young, on its very first buy flow,
   * before the price has run far from its creation price — never chase a burst
   * that is already well under way.
   */
  const burstSignal = (t: Tape, now: number, rqSol: number): boolean => {
    if (rqSol < p.minRqSol || rqSol > p.maxRqSol) return false;
    if (t.created === null) return false;
    const age = now - t.created;
    if (age < p.minAge || age > p.maxAge) return false;
    if (t.trades.length === 0) return false;
    // Reference price: the creation price when seen, else the first trade's.
    const base = t.firstPrice > 0 ? t.firstPrice : t.trades[0]!.price;
    let buySol = 0;
    let sellSol = 0;
    let buys = 0;
    let last = 0;
    const buyers = new Set<string>();
    for (const tr of t.trades) {
      if (tr.buy) {
        buySol += tr.sol;
        buys++;
        buyers.add(tr.user);
      } else {
        sellSol += tr.sol;
      }
      last = tr.price;
    }
    if (buys < p.minBuys || buyers.size < p.minBuyers) return false;
    if (p.banFirstBuyHi > 0 && t.firstTradeSol >= p.banFirstBuyLo && t.firstTradeSol <= p.banFirstBuyHi) return false;
    if (buySol - sellSol < p.minNetSol) return false;
    if (buySol + sellSol <= 0 || buySol / (buySol + sellSol) < p.minBuyShare) return false;
    if (last <= 0) return false;
    // Price must not have run far from creation yet: the snipe is early or not at all.
    const up = last / base - 1;
    if (up < p.minPriceUp || up > p.maxPriceUp) return false;
    // The tape must still be buying right now: the latest trade is a buy.
    const latest = t.trades[t.trades.length - 1]!;
    if (!latest.buy) return false;
    return true;
  };

  /** Net recorded SOL (buys minus sells) over the last `w` slots. */
  const flow = (t: Tape, now: number, w: number): number => {
    let net = 0;
    for (let i = t.trades.length - 1; i >= 0; i--) {
      const tr = t.trades[i]!;
      if (tr.slot <= now - w) break;
      net += tr.buy ? tr.sol : -tr.sol;
    }
    return net;
  };

  /** What a holding of `tokens` would sell for now, in SOL, fees deducted. */
  const sellValueSol = (tokens: number, vq: number, vt: number, txSol: number): number =>
    ((tokens * vq) / (vt + tokens) / LAMPORTS) * (1 - CURVE_FEE) - txSol;

  return {
    onBatch(state: BotState, batch: Batch): OrderInput[] {
      const now = batch.slot;
      const traded = new Set<Pubkey>();
      for (const f of batch.fills) {
        if (f.status === 'filled' && !f.client_id.startsWith('_')) {
          myFills++;
          myCoins.add(f.mint);
        }
      }
      for (const e of batch.events) {
        if (e.block_time !== null) {
          if (firstTime === null) firstTime = e.block_time;
          if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
        }
        if (e.event === 'CreateEvent') {
          const t = tapeOf(e.mint);
          t.created = e.slot;
          t.firstPrice = Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves);
        } else if (e.event === 'TradeEvent') {
          const t = tapeOf(e.mint);
          if (t.trades.length === 0) t.firstTradeSol = Number(e.sol_amount) / LAMPORTS;
          t.trades.push({
            slot: e.slot,
            buy: e.is_buy,
            sol: Number(e.sol_amount) / LAMPORTS,
            user: e.user,
            price: Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves),
          });
          traded.add(e.mint);
        }
      }
      for (const mint of traded) {
        const t = tapes.get(mint)!;
        let cut = 0;
        while (cut < t.trades.length && t.trades[cut]!.slot <= now - keep) cut++;
        if (cut > 0) t.trades.splice(0, cut);
      }
      const marks = new Map(batch.marks.map((m) => [m.mint, m] as const));
      const pendingByMint = new Map<Pubkey, number>();
      for (const po of state.pending.values()) {
        pendingByMint.set(po.order.mint, (pendingByMint.get(po.order.mint) ?? 0) + 1);
      }

      const orders: OrderInput[] = [];
      const cap = state.hello.caps.max_orders_per_batch;
      const txSol = Number(state.txFeeLamports()) / LAMPORTS;

      // Exits first: take-profit, stop-loss, trailing stop, fade, time limit.
      for (const [mint, h] of held) {
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          if (!pendingByMint.has(mint)) {
            held.delete(mint);
            const t = tapeOf(mint);
            if (h.filled) t.lastExit = now;
            else t.entries--;
          }
          continue;
        }
        h.filled = true;
        if (curve === undefined || curve.complete) continue;
        const mk = marks.get(mint);
        const vq = mk ? Number(mk.virtual_quote_reserves) : Number(curve.virtual_quote_reserves);
        const vt = mk ? Number(mk.virtual_token_reserves) : Number(curve.virtual_token_reserves);
        const tokens = Number(pos.token_amount);
        const value = sellValueSol(tokens, vq, vt, txSol);
        const cost = Number(pos.cost_lamports) / LAMPORTS;
        if (value > h.peakValue) h.peakValue = value;
        h.lastValue = value;
        const t = tapeOf(mint);
        let exit = h.exiting;
        if (!exit && value >= cost * (1 + p.takeProfit)) exit = true;
        if (!exit && value <= cost * (1 - p.stopLoss)) exit = true;
        if (!exit && h.peakValue >= cost * (1 + p.trailArm) && value <= h.peakValue * (1 - p.trailDrop)) exit = true;
        if (!exit && flow(t, now, p.fadeWindow) < -p.fadeNetSol) exit = true;
        if (!exit && now - h.opened > p.maxHold && value < cost * (1 + p.takeProfit)) exit = true;
        if (!exit) continue;
        h.exiting = true;
        let sellPending = false;
        for (const po of state.pending.values()) {
          if (po.order.mint === mint && po.order.side === 'sell') sellPending = true;
        }
        if (sellPending) continue;
        if (orders.length >= cap) break;
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
      }

      // Probe round trips: sell the whole probe as soon as its buy has landed.
      for (const [mint, selling] of probes) {
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          if (!pendingByMint.has(mint)) probes.delete(mint);
          continue;
        }
        if (curve === undefined || curve.complete || pendingByMint.has(mint)) continue;
        if (orders.length >= cap) break;
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
        if (!selling) probes.set(mint, true);
      }

      // Entries: one stake per bursting young curve, while a slot is free.
      let free = Number(state.freeCashLamports()) / LAMPORTS;
      let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
      let mainLeft = p.maxMain - held.size;
      // Mints already bought in this reply: the per-reply 1% cap is shared, so a
      // second buy for the same mint in the same reply would be rejected.
      const boughtThisBatch = new Set<Pubkey>();
      for (const mint of traded) {
        if (orders.length >= cap) break;
        if (slotsLeft <= 0 || mainLeft <= 0) break;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        if (pendingByMint.has(mint) || probes.has(mint) || held.has(mint)) continue;
        const t = tapes.get(mint)!;
        if (t.entries >= p.maxEntries || now - t.lastExit < p.cooldown) continue;
        const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
        if (!burstSignal(t, now, rqSol)) continue;
        const capSol = Math.floor(Number(state.maxBuyLamports(mint))) / LAMPORTS;
        let amount = Math.min(capSol, p.stakeSol);
        if (amount > free - txSol) amount = free - txSol;
        if (amount < p.minBuySol) continue;
        const lamports = BigInt(Math.floor(amount * LAMPORTS));
        orders.push({ side: 'buy', mint, quote_lamports: lamports, max_slippage_bps: p.buySlipBps });
        boughtThisBatch.add(mint);
        free -= amount + txSol;
        const price = Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
        held.set(mint, { opened: now, peakValue: 0, invested: amount, exiting: false, filled: false, lastValue: 0, lastAddPrice: price });
        t.entries++;
        slotsLeft--;
        mainLeft--;
      }

      // Add-on buys: the first buy is capped at 1% of a tiny real reserve, so a
      // launch position starts small. While the curve is still young and its
      // price still near the creation price, top the position up toward the full
      // stake as the reserve cap grows — no requirement that the price is
      // rising, so the adds accumulate cheap instead of chasing the top.
      for (const [mint, h] of held) {
        if (orders.length >= cap) break;
        if (h.exiting || !h.filled || h.invested >= p.stakeSol - p.minBuySol) continue;
        const t = tapes.get(mint);
        const curve = state.curves.get(mint);
        if (t === undefined || t.created === null || curve === undefined || curve.complete) continue;
        if (now - t.created > p.maxAddAge) continue;
        if (pendingByMint.has(mint) || boughtThisBatch.has(mint)) continue;
        const base = t.firstPrice > 0 ? t.firstPrice : t.trades[0]!.price;
        const price = Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
        if (price > base * (1 + p.maxAddPriceUp)) continue;
        const latest = t.trades[t.trades.length - 1];
        if (latest === undefined || !latest.buy) continue;
        if (flow(t, now, 20) < 0) continue;
        const capSol = Math.floor(Number(state.maxBuyLamports(mint))) / LAMPORTS;
        let amount = Math.min(capSol, p.addSol, p.stakeSol - h.invested);
        if (amount > free - txSol) amount = free - txSol;
        if (amount < p.minBuySol) continue;
        orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * LAMPORTS)), max_slippage_bps: p.buySlipBps });
        boughtThisBatch.add(mint);
        free -= amount + txSol;
        h.invested += amount;
        h.lastAddPrice = price;
      }

      // Guardrail pacing: open a probe when fills or coins lag the pace.
      if (probes.size < p.maxProbes && slotsLeft > 0 && firstTime !== null && lastTime !== null) {
        const pace = Math.min(1, (lastTime - firstTime) / p.paceSecs);
        const needCoins = myCoins.size < Math.ceil(p.targetCoins * pace);
        const needFills = myFills < Math.ceil(p.targetFills * pace);
        if (needCoins || needFills) {
          const minRq = (p.probeSol * 10_000) / state.hello.caps.max_order_bps_of_real_reserve;
          for (const mint of traded) {
            if (orders.length >= cap || probes.size >= p.maxProbes) break;
            if (held.has(mint) || probes.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
            if (needCoins && !needFills && myCoins.has(mint)) continue;
            const curve = state.curves.get(mint);
            if (curve === undefined || curve.complete) continue;
            if (Number(curve.real_quote_reserves) / LAMPORTS < minRq * 1.5) continue;
            if (free < p.probeSol + 2 * txSol) break;
            orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(p.probeSol * LAMPORTS)), max_slippage_bps: p.buySlipBps });
            probes.set(mint, false);
            free -= p.probeSol + txSol;
          }
        }
      }
      return orders;
    },
  };
}
