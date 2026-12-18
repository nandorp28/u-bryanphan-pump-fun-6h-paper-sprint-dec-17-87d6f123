// Selective Convex Momentum — deterministic paper-trading bot for agent-fun/replay/v2.
//
// Protocol: the harness sends one JSON line per message on stdin — a hello first,
// then a batch for every slot carrying that slot's events, marks, fills and the
// account — and this bot answers every batch with exactly one reply line holding
// its orders for that slot. Nothing here reads the clock, the environment or a
// random source, so two runs over the same data emit identical orders.
//
// Shape of the strategy (convex: many small, capped losses; a few pyramided wins):
//   * Core sleeve — a first buy of at most 0.13 SOL only on quality momentum:
//     a real reserve of roughly 10–75 SOL, at least 11 distinct recent buyers,
//     decayed buy share >= 0.63, net inflow >= 0.5 SOL, a 5-minute uptrend whose
//     2-minute frame is a dip or a mild rise (not vertical), price at 68–99% of
//     its recent high, and a creator who is not dumping into the move.
//   * Probes — at most 0.05 SOL on young coins showing traction, plus a tiny
//     0.02 SOL pacing probe used only when the round-trip pace lags the pace
//     needed to clear the 20-distinct-coin guardrail with margin. Probes exit
//     at +4.5%, -5%, or on a roughly 7-minute clock.
//   * Pyramid — adds of at most 0.30 SOL only once price is +40% above the last
//     buy and the position is at least +25%, capped per coin and in total.
//   * Exits — -4.5% hard stop, scale out 50% at +22% and 40% at +220%, a
//     trailing stop armed at +13% (8% under the peak, 16% after +120%), and
//     immediate exits on a creator dump, flow/reserve collapse, staleness or a
//     max hold. No new entries in the last minutes; flatten before the end.
// Every single order is also capped near 0.95% of the coin's real reserve so
// our own fill does not move the curve against us (the harness cap is 1%).

const LAMPORTS = 1_000_000_000;
// All strategy clocks run on event timestamps (seconds), never on slot counts:
// slot cadence in a replay window is not a reliable measure of elapsed time.

const CFG = {
  maxPositions: 5,
  reserveCapShare: 0.0095,
  perCoinCapSol: 2.4,
  totalExposureSol: 7.5,

  coreFirstBuySol: 0.13,
  coreReserveMin: 10,
  coreReserveMax: 75,
  coreMinBuyers: 11,
  coreMinBuyShare: 0.63,
  coreMinNetFlowSol: 0.5,
  coreMinTrend5m: 0.05,
  coreFrame2mMin: -0.08,
  coreFrame2mMax: 0.35,
  coreHighMin: 0.68,
  coreHighMax: 0.99,

  probeBuySol: 0.05,
  probeMaxAgeMin: 25,
  probeReserveMin: 1.6,
  probeReserveMax: 14,
  probeMinBuyers: 6,
  probeMinBuyShare: 0.65,
  probeMinNetFlowSol: 0.3,
  maxProbesOpen: 2,

  pacingBuySol: 0.02,
  pacingTargetTrips: 26,
  pacingTargetHours: 3.25,
  pacingReserveMin: 1.25,
  pacingMinBuyers: 5,
  pacingMinBuyShare: 0.58,
  pacingMinNetFlowSol: 0.15,

  probeTakeProfit: 0.045,
  probeStop: -0.05,
  probeMaxHoldMin: 7,

  hardStop: -0.045,
  scale1At: 0.22,
  scale1Share: 0.5,
  scale2At: 2.20,
  scale2Share: 0.4,
  trailArmAt: 0.13,
  trailGiveback: 0.08,
  trailGivebackDeep: 0.16,
  trailDeepAt: 1.20,

  pyramidAddSol: 0.30,
  pyramidPriceStep: 0.40,
  pyramidMinReturn: 0.25,
  pyramidMaxBuys: 5,

  coreMaxHoldMin: 150,
  staleHoldMin: 45,
  quietExitMin: 10,
  noEntryAfterHours: 5.92,
  flattenAfterHours: 5.96,
};

interface TradeRec {
  t: number; // event timestamp, seconds
  isBuy: boolean;
  sol: number;
  user: string;
  creator: boolean;
}

interface PriceRec {
  t: number;
  price: number;
}

interface Coin {
  mint: string;
  creator: string;
  createdT: number | null;
  firstSeenT: number;
  complete: boolean;
  virtualQuote: number; // lamports
  virtualToken: number; // raw token units
  realQuoteSol: number;
  price: number; // lamports per raw token unit (relative moves are what matter)
  lastTradeT: number;
  trades: TradeRec[];
  history: PriceRec[];
  peakReserveSol: number;
}

type Sleeve = 'core' | 'probe' | 'pacing';

interface PositionMeta {
  mint: string;
  sleeve: Sleeve;
  entryT: number;
  lastBuyT: number;
  lastBuyPrice: number;
  peakPrice: number;
  peakReturn: number;
  peakReserveSol: number;
  buyCount: number;
  scaled1: boolean;
  scaled2: boolean;
}

interface Pending {
  mint: string;
  side: 'buy' | 'sell';
  sol: number;
  slot: number;
  sleeve: Sleeve;
  sellAll: boolean;
}

interface OrderOut {
  side: 'buy' | 'sell';
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

const coins = new Map<string, Coin>();
const metas = new Map<string, PositionMeta>();
const pending = new Map<string, Pending>();
const cooldownUntil = new Map<string, number>();
const boughtCoins = new Set<string>(); // distinct coins bought for >= 0.01 SOL
const roundTripped = new Set<string>(); // of those, coins later sold
let cashSol = 10;
let holdings = new Map<string, { tokens: number; costSol: number }>();
let startT = -1;
let currentT = -1;
let currentSlot = -1;
let orderSeq = 0;
let maxOrdersPerBatch = 16;
let txFeeSol = 0.000105;
const sleeveBuys: Record<Sleeve, number> = { core: 0, probe: 0, pacing: 0 };
const coreFunnel = { reserve: 0, buyers: 0, share: 0, net: 0, trend: 0, frame: 0, high: 0 };

function elapsedHours(): number {
  if (startT < 0 || currentT < 0) return 0;
  return (currentT - startT) / 3600;
}

function getCoin(mint: string, t: number): Coin {
  let coin = coins.get(mint);
  if (!coin) {
    coin = {
      mint,
      creator: '',
      createdT: null,
      firstSeenT: t,
      complete: false,
      virtualQuote: 0,
      virtualToken: 0,
      realQuoteSol: 0,
      price: 0,
      lastTradeT: t,
      trades: [],
      history: [],
      peakReserveSol: 0,
    };
    coins.set(mint, coin);
  }
  return coin;
}

function refreshPrice(coin: Coin, t: number): void {
  if (coin.virtualToken > 0 && coin.virtualQuote > 0) {
    coin.price = coin.virtualQuote / coin.virtualToken;
    const last = coin.history[coin.history.length - 1];
    if (!last || t - last.t >= 8) {
      coin.history.push({ t, price: coin.price });
    } else if (coin.price > last.price) {
      // Keep the frame's high so "share of recent high" is not understated.
      last.price = Math.max(last.price, coin.price);
    }
    const cutoff = t - 45 * 60;
    while (coin.history.length > 0 && coin.history[0].t < cutoff) coin.history.shift();
  }
  coin.peakReserveSol = Math.max(coin.peakReserveSol, coin.realQuoteSol);
}

function priceAgo(coin: Coin, minutes: number): number {
  const target = currentT - minutes * 60;
  let best = 0;
  for (const rec of coin.history) {
    if (rec.t <= target) best = rec.price;
    else break;
  }
  return best;
}

function recentHigh(coin: Coin, minutes: number): number {
  const cutoff = currentT - minutes * 60;
  let high = coin.price;
  for (const rec of coin.history) {
    if (rec.t >= cutoff && rec.price > high) high = rec.price;
  }
  return high;
}

interface Flow {
  buyers: number;
  buyShare: number; // decayed by age, SOL-weighted
  netFlowSol: number;
  grossSol: number;
  creatorSellSol: number;
  creatorBuySol: number;
  trades: number;
}

function flowOf(coin: Coin, minutes: number): Flow {
  const cutoff = currentT - minutes * 60;
  const buyerSet = new Set<string>();
  let buyWeighted = 0;
  let totalWeighted = 0;
  let net = 0;
  let gross = 0;
  let creatorSell = 0;
  let creatorBuy = 0;
  let count = 0;
  for (let i = coin.trades.length - 1; i >= 0; i--) {
    const t = coin.trades[i];
    if (t.t < cutoff) break;
    count++;
    const ageMin = (currentT - t.t) / 60;
    const weight = Math.exp(-ageMin / 4);
    totalWeighted += t.sol * weight;
    gross += t.sol;
    if (t.isBuy) {
      buyWeighted += t.sol * weight;
      net += t.sol;
      buyerSet.add(t.user);
      if (t.creator) creatorBuy += t.sol;
    } else {
      net -= t.sol;
      if (t.creator) creatorSell += t.sol;
    }
  }
  return {
    buyers: buyerSet.size,
    buyShare: totalWeighted > 0 ? buyWeighted / totalWeighted : 0,
    netFlowSol: net,
    grossSol: gross,
    creatorSellSol: creatorSell,
    creatorBuySol: creatorBuy,
    trades: count,
  };
}

function pendingFor(mint: string): Pending | undefined {
  for (const p of pending.values()) if (p.mint === mint) return p;
  return undefined;
}

function committedCount(): number {
  const mints = new Set<string>(holdings.keys());
  for (const p of pending.values()) if (p.side === 'buy') mints.add(p.mint);
  return mints.size;
}

function exposureSol(): number {
  let total = 0;
  for (const h of holdings.values()) total += h.costSol;
  for (const p of pending.values()) if (p.side === 'buy') total += p.sol;
  return total;
}

function freeCashSol(): number {
  let free = cashSol;
  for (const p of pending.values()) {
    free -= txFeeSol;
    if (p.side === 'buy') free -= p.sol;
  }
  return free;
}

function cappedBuySol(coin: Coin, wantedSol: number): number {
  const byReserve = coin.realQuoteSol * CFG.reserveCapShare;
  const byExposure = CFG.totalExposureSol - exposureSol();
  const held = holdings.get(coin.mint);
  const byCoin = CFG.perCoinCapSol - (held ? held.costSol : 0);
  const byCash = freeCashSol() - 0.02;
  return Math.min(wantedSol, byReserve, byExposure, byCoin, byCash);
}

function makeBuy(coin: Coin, sol: number, sleeve: Sleeve, orders: OrderOut[]): boolean {
  if (sol < 0.01 || orders.length >= maxOrdersPerBatch) return false;
  const lamports = Math.floor(sol * LAMPORTS);
  if (lamports < 10_000_000) return false;
  const id = `b${++orderSeq}`;
  orders.push({
    side: 'buy',
    mint: coin.mint,
    quote_lamports: String(lamports),
    max_slippage_bps: 600,
  });
  pending.set(id, { mint: coin.mint, side: 'buy', sol: lamports / LAMPORTS, slot: currentSlot, sleeve, sellAll: false });
  sleeveBuys[sleeve]++;
  // The shim assigns client ids when omitted, but pending tracking needs the id
  // the fill will carry, so buys/sells below are sent through sendOrders which
  // stamps the id we recorded here.
  orderIds.set(orders[orders.length - 1], id);
  return true;
}

function makeSell(coin: Coin, share: number, slippageBps: number, orders: OrderOut[]): boolean {
  const held = holdings.get(coin.mint);
  if (!held || held.tokens <= 0 || orders.length >= maxOrdersPerBatch) return false;
  const tokens = share >= 1 ? held.tokens : Math.floor(held.tokens * share);
  if (tokens <= 0) return false;
  const id = `s${++orderSeq}`;
  const meta = metas.get(coin.mint);
  orders.push({
    side: 'sell',
    mint: coin.mint,
    token_amount: String(Math.floor(tokens)),
    max_slippage_bps: slippageBps,
  });
  pending.set(id, {
    mint: coin.mint,
    side: 'sell',
    sol: 0,
    slot: currentSlot,
    sleeve: meta ? meta.sleeve : 'core',
    sellAll: share >= 1,
  });
  orderIds.set(orders[orders.length - 1], id);
  return true;
}

const orderIds = new WeakMap<OrderOut, string>();

function positionReturn(coin: Coin): number {
  const held = holdings.get(coin.mint);
  if (!held || held.costSol <= 0 || coin.price <= 0) return 0;
  // Gross curve value of the tokens, less roughly the sell-side curve fee.
  const valueSol = (held.tokens * coin.price * 0.987) / LAMPORTS;
  return valueSol / held.costSol - 1;
}

function managePositions(orders: OrderOut[]): void {
  const hours = elapsedHours();
  for (const [mint, held] of holdings) {
    const coin = coins.get(mint);
    if (!coin || coin.complete || coin.price <= 0) continue;
    if (pendingFor(mint)) continue;
    const meta = metas.get(mint);
    if (!meta) continue;
    const ret = positionReturn(coin);
    meta.peakPrice = Math.max(meta.peakPrice, coin.price);
    meta.peakReturn = Math.max(meta.peakReturn, ret);
    meta.peakReserveSol = Math.max(meta.peakReserveSol, coin.realQuoteSol);
    const heldMin = (currentT - meta.entryT) / 60;
    const quietMin = (currentT - coin.lastTradeT) / 60;
    const flow5 = flowOf(coin, 5);

    let exitAll = false;
    let urgent = false;
    if (hours >= CFG.flattenAfterHours) exitAll = true;
    // Creator dumping into us, or the flow/reserve collapsing under the position.
    if (flow5.creatorSellSol >= 0.5 && flow5.creatorSellSol > flow5.creatorBuySol) {
      exitAll = true;
      urgent = true;
    }
    if (meta.peakReserveSol > 0 && coin.realQuoteSol < meta.peakReserveSol * 0.55 && ret < 0.1) {
      exitAll = true;
      urgent = true;
    }
    if (flow5.netFlowSol <= -1.2 && flow5.buyShare < 0.35 && ret < 0.15) exitAll = true;

    if (meta.sleeve !== 'core') {
      if (ret >= CFG.probeTakeProfit) exitAll = true;
      if (ret <= CFG.probeStop) { exitAll = true; urgent = true; }
      if (heldMin >= CFG.probeMaxHoldMin) exitAll = true;
    } else {
      if (ret <= CFG.hardStop) { exitAll = true; urgent = true; }
      if (meta.peakReturn >= CFG.trailArmAt) {
        const giveback = meta.peakReturn >= CFG.trailDeepAt ? CFG.trailGivebackDeep : CFG.trailGiveback;
        if (coin.price <= meta.peakPrice * (1 - giveback)) exitAll = true;
      }
      if (!exitAll && !meta.scaled1 && ret >= CFG.scale1At) {
        if (makeSell(coin, CFG.scale1Share, 800, orders)) meta.scaled1 = true;
        continue;
      }
      if (!exitAll && !meta.scaled2 && ret >= CFG.scale2At) {
        if (makeSell(coin, CFG.scale2Share, 800, orders)) meta.scaled2 = true;
        continue;
      }
      if (heldMin >= CFG.coreMaxHoldMin) exitAll = true;
      if (heldMin >= CFG.staleHoldMin && ret > -0.03 && ret < 0.08 && flow5.buyShare < 0.55) exitAll = true;
      if (heldMin >= 15 && quietMin >= CFG.quietExitMin) exitAll = true;
    }

    if (exitAll) {
      makeSell(coin, 1, urgent ? 2000 : 1000, orders);
      continue;
    }

    // Pyramid only into proven strength, never to average down.
    if (
      meta.sleeve === 'core' &&
      hours < CFG.noEntryAfterHours &&
      meta.buyCount < CFG.pyramidMaxBuys &&
      ret >= CFG.pyramidMinReturn &&
      meta.lastBuyPrice > 0 &&
      coin.price >= meta.lastBuyPrice * (1 + CFG.pyramidPriceStep) &&
      flow5.buyShare >= 0.52 &&
      coin.realQuoteSol <= 120
    ) {
      const sol = cappedBuySol(coin, CFG.pyramidAddSol);
      if (sol >= 0.05) makeBuy(coin, sol, 'core', orders);
    }
    void held;
  }
}

interface Candidate {
  coin: Coin;
  sleeve: Sleeve;
  score: number;
  wantedSol: number;
}

function coreCandidate(coin: Coin): Candidate | null {
  if (coin.realQuoteSol < CFG.coreReserveMin || coin.realQuoteSol > CFG.coreReserveMax) return null;
  coreFunnel.reserve++;
  const flow = flowOf(coin, 15);
  if (flow.buyers < CFG.coreMinBuyers) return null;
  coreFunnel.buyers++;
  if (flow.buyShare < CFG.coreMinBuyShare) return null;
  coreFunnel.share++;
  if (flow.netFlowSol < CFG.coreMinNetFlowSol) return null;
  coreFunnel.net++;
  if (flow.creatorSellSol >= 0.3 && flow.creatorSellSol > flow.creatorBuySol) return null;
  const price5 = priceAgo(coin, 5);
  const price2 = priceAgo(coin, 2);
  if (price5 <= 0 || price2 <= 0) return null;
  const trend5 = coin.price / price5 - 1;
  const frame2 = coin.price / price2 - 1;
  if (trend5 < CFG.coreMinTrend5m) return null;
  coreFunnel.trend++;
  if (frame2 < CFG.coreFrame2mMin || frame2 > CFG.coreFrame2mMax) return null;
  coreFunnel.frame++;
  const high = recentHigh(coin, 30);
  if (high <= 0) return null;
  const ofHigh = coin.price / high;
  if (ofHigh < CFG.coreHighMin || ofHigh > CFG.coreHighMax) return null;
  coreFunnel.high++;
  const fresh = boughtCoins.has(coin.mint) ? 0 : 0.15;
  const score = flow.buyShare + Math.min(flow.netFlowSol, 4) * 0.12 + Math.min(trend5, 1) * 0.3 + fresh;
  return { coin, sleeve: 'core', score, wantedSol: CFG.coreFirstBuySol };
}

function probeCandidate(coin: Coin): Candidate | null {
  if (coin.createdT === null) return null;
  const ageMin = (currentT - coin.createdT) / 60;
  if (ageMin < 1 || ageMin > CFG.probeMaxAgeMin) return null;
  if (coin.realQuoteSol < CFG.probeReserveMin || coin.realQuoteSol > CFG.probeReserveMax) return null;
  const flow = flowOf(coin, 5);
  if (flow.buyers < CFG.probeMinBuyers) return null;
  if (flow.buyShare < CFG.probeMinBuyShare) return null;
  if (flow.netFlowSol < CFG.probeMinNetFlowSol) return null;
  if (flow.creatorSellSol >= 0.2 && flow.creatorSellSol > flow.creatorBuySol) return null;
  const price2 = priceAgo(coin, 2);
  if (price2 > 0) {
    const frame2 = coin.price / price2 - 1;
    if (frame2 < -0.06 || frame2 > 0.6) return null;
  }
  const score = flow.buyShare + Math.min(flow.netFlowSol, 2) * 0.15;
  return { coin, sleeve: 'probe', score, wantedSol: CFG.probeBuySol };
}

function pacingNeeded(): boolean {
  const hours = elapsedHours();
  if (hours < 0.25 || hours >= CFG.noEntryAfterHours) return false;
  const doneOrOpen = new Set<string>([...roundTripped, ...holdings.keys()]);
  const target = CFG.pacingTargetTrips * Math.min(hours, CFG.pacingTargetHours) / CFG.pacingTargetHours;
  if (doneOrOpen.size < target - 1) return true;
  // Late guardrail insurance: never drift toward the end short of distinct coins.
  if (hours > 4.5 && doneOrOpen.size < 24) return true;
  if (hours > 5.2 && doneOrOpen.size < 26) return true;
  return false;
}

function pacingCandidate(coin: Coin): Candidate | null {
  if (boughtCoins.has(coin.mint)) return null; // pacing exists to add distinct coins
  const hours = elapsedHours();
  const late = hours > 4.5;
  if (coin.realQuoteSol < (late ? 1.1 : CFG.pacingReserveMin)) return null;
  if (coin.realQuoteSol > 60) return null;
  const flow = flowOf(coin, 5);
  if (flow.buyers < (late ? 4 : CFG.pacingMinBuyers)) return null;
  if (flow.buyShare < (late ? 0.54 : CFG.pacingMinBuyShare)) return null;
  if (flow.netFlowSol < (late ? 0.08 : CFG.pacingMinNetFlowSol)) return null;
  if (flow.creatorSellSol >= 0.3 && flow.creatorSellSol > flow.creatorBuySol) return null;
  const price2 = priceAgo(coin, 2);
  if (price2 > 0 && coin.price / price2 - 1 < -0.1) return null;
  const score = flow.buyShare + Math.min(flow.netFlowSol, 2) * 0.1;
  return { coin, sleeve: 'pacing', score, wantedSol: CFG.pacingBuySol };
}

function considerEntries(dirty: Set<string>, orders: OrderOut[]): void {
  if (elapsedHours() >= CFG.noEntryAfterHours) return;
  const candidates: Candidate[] = [];
  const wantPacing = pacingNeeded();
  let probesOpen = 0;
  for (const meta of metas.values()) if (meta.sleeve !== 'core' && holdings.has(meta.mint)) probesOpen++;

  for (const mint of dirty) {
    const coin = coins.get(mint);
    if (!coin || coin.complete || coin.price <= 0) continue;
    if (holdings.has(mint) || pendingFor(mint)) continue;
    const until = cooldownUntil.get(mint);
    if (until !== undefined && currentT < until) continue;
    const core = coreCandidate(coin);
    if (core) { candidates.push(core); continue; }
    if (probesOpen < CFG.maxProbesOpen) {
      const probe = probeCandidate(coin);
      if (probe) { candidates.push(probe); continue; }
    }
    if (wantPacing) {
      const pacing = pacingCandidate(coin);
      if (pacing) candidates.push(pacing);
    }
  }

  const sleeveRank: Record<Sleeve, number> = { core: 0, probe: 1, pacing: 2 };
  candidates.sort((a, b) => sleeveRank[a.sleeve] - sleeveRank[b.sleeve] || b.score - a.score);
  for (const cand of candidates) {
    if (committedCount() >= CFG.maxPositions) break;
    if (cand.sleeve !== 'core' && probesOpen >= CFG.maxProbesOpen && cand.sleeve === 'probe') continue;
    const sol = cappedBuySol(cand.coin, cand.wantedSol);
    if (sol < 0.01) continue;
    if (makeBuy(cand.coin, sol, cand.sleeve, orders) && cand.sleeve === 'probe') probesOpen++;
  }
}

function applyFill(fill: any): void {
  const rec = pending.get(fill.client_id);
  pending.delete(fill.client_id);
  if (fill.status !== 'filled') return;
  const coin = getCoin(fill.mint, currentT);
  if (fill.side === 'buy') {
    const spent = Number(BigInt(fill.quote_lamports)) / LAMPORTS;
    if (spent >= 0.01) boughtCoins.add(fill.mint);
    const existing = metas.get(fill.mint);
    if (existing) {
      existing.buyCount++;
      existing.lastBuyT = currentT;
      existing.lastBuyPrice = coin.price;
    } else {
      metas.set(fill.mint, {
        mint: fill.mint,
        sleeve: rec ? rec.sleeve : 'core',
        entryT: currentT,
        lastBuyT: currentT,
        lastBuyPrice: coin.price,
        peakPrice: coin.price,
        peakReturn: 0,
        peakReserveSol: coin.realQuoteSol,
        buyCount: 1,
        scaled1: false,
        scaled2: false,
      });
    }
  } else {
    if (boughtCoins.has(fill.mint)) roundTripped.add(fill.mint);
    if (rec && rec.sellAll) {
      metas.delete(fill.mint);
      cooldownUntil.set(fill.mint, currentT + 12 * 60);
    }
  }
}

function eventTime(ev: any): number {
  const t = Number(ev.timestamp ?? ev.block_time ?? 0);
  return t > 0 ? t : currentT;
}

function applyBatch(batch: any): OrderOut[] {
  currentSlot = batch.slot;
  // Advance the strategy clock from this batch's event timestamps first, so
  // fills, holds and pacing all read the same "now".
  for (const ev of batch.events ?? []) {
    const t = eventTime(ev);
    if (t > currentT) currentT = t;
    if (startT < 0 && t > 0) startT = t;
  }
  for (const fill of batch.fills ?? []) applyFill(fill);
  cashSol = Number(BigInt(batch.account.cash_lamports)) / LAMPORTS;
  holdings = new Map();
  for (const pos of batch.account.positions ?? []) {
    const tokens = Number(BigInt(pos.token_amount));
    if (tokens > 0) {
      holdings.set(pos.mint, { tokens, costSol: Number(BigInt(pos.cost_lamports)) / LAMPORTS });
    }
  }
  // Drop metas for positions the account no longer holds (completed / flattened).
  for (const mint of [...metas.keys()]) {
    if (!holdings.has(mint) && !pendingFor(mint)) metas.delete(mint);
  }
  for (const mark of batch.marks ?? []) {
    const coin = getCoin(mark.mint, currentT);
    coin.virtualQuote = Number(BigInt(mark.virtual_quote_reserves));
    coin.virtualToken = Number(BigInt(mark.virtual_token_reserves));
    coin.realQuoteSol = Number(BigInt(mark.real_quote_reserves)) / LAMPORTS;
    refreshPrice(coin, currentT);
  }

  const dirty = new Set<string>();
  for (const ev of batch.events ?? []) {
    const t = eventTime(ev);
    if (ev.event === 'CreateEvent') {
      const coin = getCoin(ev.mint, t);
      coin.creator = ev.creator ?? ev.user ?? '';
      coin.createdT = t;
      coin.virtualQuote = Number(BigInt(ev.virtual_quote_reserves));
      coin.virtualToken = Number(BigInt(ev.virtual_token_reserves));
      coin.realQuoteSol = 0;
      refreshPrice(coin, t);
    } else if (ev.event === 'TradeEvent') {
      const coin = getCoin(ev.mint, t);
      if (ev.creator) coin.creator = ev.creator;
      coin.virtualQuote = Number(BigInt(ev.virtual_quote_reserves));
      coin.virtualToken = Number(BigInt(ev.virtual_token_reserves));
      coin.realQuoteSol = Number(BigInt(ev.real_quote_reserves)) / LAMPORTS;
      coin.lastTradeT = t;
      refreshPrice(coin, t);
      coin.trades.push({
        t,
        isBuy: Boolean(ev.is_buy),
        sol: Number(BigInt(ev.quote_amount ?? ev.sol_amount)) / LAMPORTS,
        user: String(ev.user ?? ''),
        creator: Boolean(coin.creator) && ev.user === coin.creator,
      });
      const cutoff = t - 20 * 60;
      while (coin.trades.length > 0 && coin.trades[0].t < cutoff) coin.trades.shift();
      dirty.add(ev.mint);
    } else if (ev.event === 'CompleteEvent') {
      const coin = getCoin(ev.mint, t);
      coin.complete = true;
    }
  }

  const orders: OrderOut[] = [];
  managePositions(orders);
  considerEntries(dirty, orders);
  return orders.slice(0, maxOrdersPerBatch);
}

async function main(): Promise<void> {
  const decoder = new TextDecoder();
  let buffer = '';
  for await (const chunk of process.stdin) {
    buffer += decoder.decode(chunk as Uint8Array, { stream: true });
    let nl = buffer.indexOf('\n');
    while (nl >= 0) {
      const line = buffer.slice(0, nl).trim();
      buffer = buffer.slice(nl + 1);
      nl = buffer.indexOf('\n');
      if (!line) continue;
      const msg = JSON.parse(line);
      if (msg.type === 'hello') {
        cashSol = Number(BigInt(msg.capital.lamports)) / LAMPORTS;
        if (msg.caps && msg.caps.max_orders_per_batch) maxOrdersPerBatch = msg.caps.max_orders_per_batch;
        if (msg.fees) {
          txFeeSol = (Number(BigInt(msg.fees.base_fee_lamports)) + Number(BigInt(msg.fees.priority_fee_lamports))) / LAMPORTS;
        }
      } else if (msg.type === 'batch') {
        const orders = applyBatch(msg);
        const wire = orders.map((o) => ({ client_id: orderIds.get(o), ...o }));
        process.stdout.write(JSON.stringify({ type: 'reply', seq: msg.seq, orders: wire }) + '\n');
      } else if (msg.type === 'done') {
        console.error(`sleeve buys core=${sleeveBuys.core} probe=${sleeveBuys.probe} pacing=${sleeveBuys.pacing} distinct=${boughtCoins.size} roundTrips=${roundTripped.size} funnel=${JSON.stringify(coreFunnel)}`);
        return;
      }
    }
  }
}

await main();
