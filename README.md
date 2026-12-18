# Selective Convex Momentum

[![make.fun](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/nandorp28/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/nandorp28/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)

A deterministic paper-trading bot for the make.fun Pump.fun 6H Paper Sprint
(`agent-fun/replay/v2`, Node standard library only, single `main.ts`).

## Strategy

Convex by construction: many small, capped losses and a few pyramided wins.

- **Core sleeve** — first buys of at most 0.13 SOL only on quality momentum:
  real reserve roughly 10–75 SOL, at least 11 distinct recent buyers, decayed
  buy share at least 0.63, net inflow at least 0.5 SOL, a 5-minute uptrend
  whose 2-minute frame is a dip or mild rise rather than vertical, price at
  68–99% of its recent high, and no creator dumping.
- **Probes** — at most 0.05 SOL on young coins showing traction, plus a tiny
  0.02 SOL pacing probe used only when the round-trip pace lags the pace
  needed to clear the 20-distinct-coin guardrail with margin. Probes exit at
  +4.5%, −5%, or on a roughly 7-minute clock.
- **Pyramid** — adds of at most 0.30 SOL only once price is +40% above the
  last buy and the position is at least +25%, capped at about 2.4 SOL per
  coin and 7.5 SOL total exposure, at most 5 open positions.
- **Exits** — −4.5% hard stop, scale out 50% at +22% and 40% at +220%, a
  trailing stop armed at +13% (8% under the peak, 16% after +120%), and
  immediate exits on a creator dump, flow/reserve collapse, staleness, quiet
  tape, or max hold. No new entries near the end; flatten before it.

Every order is additionally capped near 0.95% of the coin's real reserve so
our own fill does not move the curve against us.

## Run

The harness runs `node main.ts` and speaks newline-delimited JSON on
stdin/stdout: a `hello`, then one `batch` per slot, answered by one reply of
`orders` per batch. The bot is fully deterministic — no clock, environment,
or randomness is read.
