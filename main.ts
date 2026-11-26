// Cleanest Paper Bot — v1: "Steady Momentum Ride" (v2-repo revision, 2026-11-27)
//
// Moved to the -v2 beacon repo (u-jackxyz72-pump-fun-sharpe-sprint-cleanest-03e4f532-entry-v2)
// on 2026-11-27; this revision only updates the header comment for the
// thinking_revised check. Strategy logic is unchanged from the v1 build.
//
// A momentum bot for the pump.fun bonding-curve replay (agent-fun/replay/v2).
// It buys curves showing confirmed, broad-based buy pressure after an initial
// maturation window, rides them with a trailing stop, and exits fast on a stop
// loss, a fade in flow, a big single dump, or a time limit. Small, equal-ish
// stakes and quick cycling keep the hourly equity curve smooth (Sharpe is the
// ranking metric) while the guardrail pace (20 distinct mints, round trips of
// at least 0.01 SOL) is met by active trading plus a light probe backstop.
//
// Deterministic by construction: no clock, no environment, no randomness;
// iteration only over insertion-ordered maps fed by the batch stream.

import { LAMPORTS_PER_SOL, runBot, type Batch, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

const SOL = 1_000_000_000n;
const SLIPPAGE_BUY_BPS = 5000;
const SLIPPAGE_SELL_BPS = 10000;

// ---- tunable parameters (v1) ----
const WINDOW_SLOTS = 90; // entry signal lookback
const MIN_NET_SOL = 0.6; // net SOL inflow (buys minus sells) over the window
const MIN_BUYS = 3; // buy trades in the window
const MIN_BUYERS = 3; // distinct buying wallets in the window
const MIN_UP = 0.04; // price now vs window start, at least +4%
const MAX_UP = 0.8; // ... but no more than +80% (do not chase verticals)
const NEAR_HIGH = 0.9; // price now at least 90% of the window high
const MIN_AGE_SLOTS = 300; // curve must be at least this old before entry
const MIN_RQ_SOL = 1; // real SOL reserves at entry: at least 1 SOL
const MAX_RQ_SOL = 60; // ... and at most 60 SOL (near-completion curves excluded)
const STAKE_SOL = 0.1; // first buy size
const ADD_SOL = 0.05; // pyramid add size
const MAX_POS_SOL = 0.15; // most SOL into one position
const ADD_STEP = 0.08; // pyramid only 8% above the last buy's price
const TP = 0.35; // take profit +35%
const SL = -0.08; // stop loss -8% vs cost
const TRAIL_ARM = 0.12; // trailing stop arms at +12%
const TRAIL = 0.1; // trailing stop 10% below the peak value
const FADE_WINDOW_SLOTS = 60; // fade lookback
const FADE_NET_SOL = -0.8; // exit when net flow over the fade window is below this
const BIG_SELL_SOL = 1.5; // exit on any single recorded sell this big
const MAX_HOLD_SLOTS = 5400; // time limit on a position
const COOLDOWN_SLOTS = 900; // wait after an exit before re-entering the same curve
const MAX_ENTRIES_PER_MINT = 2;
const PROBE_SOL = 0.02; // guardrail probe size
const PACE_TOTAL_SLOTS = 100000; // assumed dev/final window length for pacing

interface TapeTrade {
  slot: number;
  price: number; // SOL per raw token unit (virtual reserves ratio)
  sol: number; // signed SOL of the trade (+ buy, - sell)
  isBuy: boolean;
  user: string;
}

interface CurveTape {
  createdSlot: number;
  trades: TapeTrade[];
  lastPrice: number;
  entries: number;
  lastExitSlot: number;
}

interface PosInfo {
  entrySlot: number;
  peakValueLamports: bigint; // best mark-to-market value seen
  investedLamports: bigint; // SOL spent (fees included) on tokens still held
  lastBuyPrice: number;
}

const tapes = new Map<Pubkey, CurveTape>();
const positions = new Map<Pubkey, PosInfo>();
const roundTripped = new Set<Pubkey>();
let firstSlot = -1;
let probeCount = 0;

function priceOf(state: BotState, mint: Pubkey): number {
  const c = state.curves.get(mint);
  if (!c || c.virtual_token_reserves === 0n) return 0;
  return Number(c.virtual_quote_reserves) / Number(c.virtual_token_reserves);
}

function valueLamports(state: BotState, mint: Pubkey, tokens: bigint): bigint {
  const c = state.curves.get(mint);
  if (!c || c.virtual_token_reserves === 0n) return 0n;
  return (tokens * c.virtual_quote_reserves) / c.virtual_token_reserves;
}

function prune(tape: CurveTape, slot: number): void {
  const cutoff = slot - WINDOW_SLOTS;
  while (tape.trades.length > 0 && tape.trades[0].slot < cutoff) tape.trades.shift();
}

function windowStats(tape: CurveTape, slot: number, lookback: number): {
  netSol: number;
  buys: number;
  buyers: Set<string>;
  startPrice: number;
  high: number;
} {
  const cutoff = slot - lookback;
  let netSol = 0;
  let buys = 0;
  const buyers = new Set<string>();
  let startPrice = tape.lastPrice;
  let high = 0;
  let first = true;
  for (const t of tape.trades) {
    if (t.slot < cutoff) continue;
    if (first) {
      startPrice = t.price;
      first = false;
    }
    if (t.price > high) high = t.price;
    netSol += t.sol;
    if (t.isBuy) {
      buys++;
      buyers.add(t.user);
    }
  }
  if (high === 0) high = tape.lastPrice;
  return { netSol, buys, buyers, startPrice, high };
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    if (firstSlot < 0) firstSlot = batch.slot;
    const { caps } = state.hello;
    const tx = state.txFeeLamports();
    const orders: OrderInput[] = [];
    let free = state.freeCashLamports();
    let slots = caps.max_open_positions - state.committedPositionCount();
    const slot = batch.slot;

    // --- fold this batch's events into the tapes ---
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        if (!tapes.has(e.mint)) {
          tapes.set(e.mint, { createdSlot: e.slot, trades: [], lastPrice: 0, entries: 0, lastExitSlot: -1 });
        }
        continue;
      }
      if (e.event === 'TradeEvent') {
        let tape = tapes.get(e.mint);
        if (!tape) {
          tape = { createdSlot: e.slot, trades: [], lastPrice: 0, entries: 0, lastExitSlot: -1 };
          tapes.set(e.mint, tape);
        }
        const price = priceOf(state, e.mint);
        tape.lastPrice = price;
        const sol = Number(BigInt(e.sol_amount)) / 1e9;
        tape.trades.push({ slot: e.slot, price, sol: e.is_buy ? sol : -sol, isBuy: e.is_buy, user: e.user });
        if (tape.trades.length > 200) tape.trades.splice(0, tape.trades.length - 200);
        continue;
      }
      // CompleteEvent: curve is done; drop its tape (harness closes any position).
      tapes.delete(e.mint);
      positions.delete(e.mint);
    }

    // --- count round trips that just landed ---
    for (const f of batch.fills) {
      if (f.status === 'filled' && f.side === 'sell' && !f.client_id.startsWith('_')) {
        roundTripped.add(f.mint);
        const tape = tapes.get(f.mint);
        if (tape) tape.lastExitSlot = slot;
        positions.delete(f.mint);
      }
      if (f.status === 'filled' && f.side === 'buy') {
        const tape = tapes.get(f.mint);
        if (tape) tape.entries += 1;
      }
    }

    // --- exits for open positions ---
    for (const [mint, holding] of state.positions) {
      const info = positions.get(mint);
      const price = priceOf(state, mint);
      if (price <= 0 || holding.cost_lamports === 0n) continue;
      const value = valueLamports(state, mint, holding.token_amount);
      if (info) {
        if (value > info.peakValueLamports) info.peakValueLamports = value;
      }
      const cost = holding.cost_lamports;
      const pnlFrac = Number(value - cost) / Number(cost);
      let exit = false;
      if (pnlFrac >= TP) {
        exit = true;
      } else if (pnlFrac <= SL) {
        exit = true;
      } else if (info && pnlFrac >= TRAIL_ARM && value < (info.peakValueLamports * BigInt(Math.round((1 - TRAIL) * 1000))) / 1000n) {
        exit = true;
      } else if (info && slot - info.entrySlot > MAX_HOLD_SLOTS) {
        exit = true;
      } else {
        const tape = tapes.get(mint);
        if (tape) {
          const fade = windowStats(tape, slot, FADE_WINDOW_SLOTS);
          if (fade.netSol < FADE_NET_SOL) {
            exit = true;
          } else {
            // A single big dump inside the window ends the ride.
            const cutoff = slot - FADE_WINDOW_SLOTS;
            for (const t of tape.trades) {
              if (t.slot >= cutoff && !t.isBuy && -t.sol >= BIG_SELL_SOL) {
                exit = true;
                break;
              }
            }
          }
        }
      }
      if (exit && orders.length < caps.max_orders_per_batch) {
        orders.push({ side: 'sell', mint, token_amount: holding.token_amount, max_slippage_bps: SLIPPAGE_SELL_BPS });
      }
    }

    // --- pyramid adds on open positions showing fresh strength ---
    for (const [mint, holding] of state.positions) {
      if (orders.length >= caps.max_orders_per_batch) break;
      const info = positions.get(mint);
      if (!info) continue;
      if (info.investedLamports >= BigInt(Math.round(MAX_POS_SOL * 1e9))) continue;
      if (orders.some((o) => o.mint === mint && o.side === 'sell')) continue;
      const price = priceOf(state, mint);
      if (price <= 0 || price < info.lastBuyPrice * (1 + ADD_STEP)) continue;
      const tape = tapes.get(mint);
      if (!tape) continue;
      const stats = windowStats(tape, slot, WINDOW_SLOTS);
      if (stats.netSol < MIN_NET_SOL) continue;
      const cap = state.maxBuyLamports(mint);
      const amount = cap < BigInt(Math.round(ADD_SOL * 1e9)) ? cap : BigInt(Math.round(ADD_SOL * 1e9));
      if (amount < 10_000_000n || free < amount + tx) continue;
      orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: SLIPPAGE_BUY_BPS });
      free -= amount + tx;
      info.lastBuyPrice = price;
      info.investedLamports += amount;
    }

    // --- fresh entries: scan curves that traded in this batch ---
    const seenThisBatch = new Set<Pubkey>();
    for (const e of batch.events) {
      if (e.event !== 'TradeEvent') continue;
      const mint = e.mint;
      if (seenThisBatch.has(mint)) continue;
      seenThisBatch.add(mint);
      if (orders.length >= caps.max_orders_per_batch || slots <= 0) break;
      if (state.positions.has(mint)) continue;
      if (orders.some((o) => o.mint === mint)) continue;
      const tape = tapes.get(mint);
      if (!tape) continue;
      if (tape.entries >= MAX_ENTRIES_PER_MINT) continue;
      if (slot - tape.lastExitSlot < COOLDOWN_SLOTS) continue;
      if (tape.createdSlot > 0 && slot - tape.createdSlot < MIN_AGE_SLOTS) continue;
      const curve = state.curves.get(mint);
      if (!curve || curve.complete) continue;
      const rqSol = Number(curve.real_quote_reserves) / 1e9;
      if (rqSol < MIN_RQ_SOL || rqSol > MAX_RQ_SOL) continue;
      prune(tape, slot);
      if (tape.trades.length < MIN_BUYS) continue;
      const stats = windowStats(tape, slot, WINDOW_SLOTS);
      if (stats.netSol < MIN_NET_SOL) continue;
      if (stats.buys < MIN_BUYS || stats.buyers.size < MIN_BUYERS) continue;
      if (stats.startPrice <= 0) continue;
      const up = tape.lastPrice / stats.startPrice - 1;
      if (up < MIN_UP || up > MAX_UP) continue;
      if (tape.lastPrice < stats.high * NEAR_HIGH) continue;
      const cap = state.maxBuyLamports(mint);
      const amount = cap < BigInt(Math.round(STAKE_SOL * 1e9)) ? cap : BigInt(Math.round(STAKE_SOL * 1e9));
      if (amount < 10_000_000n || free < amount + tx) continue;
      orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: SLIPPAGE_BUY_BPS });
      free -= amount + tx;
      slots -= 1;
      positions.set(mint, {
        entrySlot: slot,
        peakValueLamports: amount,
        investedLamports: amount,
        lastBuyPrice: tape.lastPrice,
      });
    }

    // --- guardrail pacing probes: keep the distinct-mint count on schedule ---
    const elapsed = slot - firstSlot;
    const targetCoins = Math.floor((20 * elapsed) / PACE_TOTAL_SLOTS);
    if (roundTripped.size + state.positions.size < targetCoins && slots > 0 && orders.length < caps.max_orders_per_batch) {
      // Buy the most liquid recently-traded curve we have not touched yet.
      let bestMint: Pubkey | null = null;
      let bestRq = 0;
      for (const [mint, tape] of tapes) {
        if (state.positions.has(mint) || roundTripped.has(mint) || tape.entries > 0) continue;
        if (slot - tape.lastExitSlot < COOLDOWN_SLOTS) continue;
        const curve = state.curves.get(mint);
        if (!curve || curve.complete) continue;
        const rqSol = Number(curve.real_quote_reserves) / 1e9;
        if (rqSol > bestRq && rqSol >= 2) {
          bestRq = rqSol;
          bestMint = mint;
        }
      }
      if (bestMint !== null) {
        const cap = state.maxBuyLamports(bestMint);
        const amount = cap < BigInt(Math.round(PROBE_SOL * 1e9)) ? cap : BigInt(Math.round(PROBE_SOL * 1e9));
        if (amount >= 10_000_000n && free >= amount + tx) {
          orders.push({ side: 'buy', mint: bestMint, quote_lamports: amount, max_slippage_bps: SLIPPAGE_BUY_BPS });
          free -= amount + tx;
          probeCount += 1;
          positions.set(bestMint, {
            entrySlot: slot,
            peakValueLamports: amount,
            investedLamports: amount,
            lastBuyPrice: priceOf(state, bestMint),
          });
        }
      }
    }
    void probeCount;

    return orders;
  },
});
