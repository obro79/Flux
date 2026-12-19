# Flux

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

People checking a public crypto market feed and investigating how trades became candles. A second audience is a recruiter opening a résumé link without credentials or a local development environment.

## Product purpose

Follow trades across exchanges and take a short sequence into replay. Inspect a difference down to a trade ID, a UTC timestamp and a decision. Open a file without sending private trades to a server.

## Capabilities and constraints

The public terminal is read-only. Markets and the Kafka pipeline use the same 12 assets against USD, in this order — BTC, ETH, SOL, XRP, DOGE, ADA, LINK, AVAX, LTC, SUI, XLM and DOT. Four venues give 48 configured markets. Visitors can page through the watchlist or filter assets in the market picker. A visitor's browser subscribes to public feeds. Cached market history is distinct from trades observed in the session.

Router compares a simulated purchase or sale across all four public books. Visitors can freeze the books, set exchange volume tiers or custom rates, inspect allocations and measure how a locked route performs after simulated delays. Latency aware compares a split’s quoted savings with adverse movements over recent history. Visitors can switch to Quote only and compare both decisions on later books. No order is sent.

Benchmarks separates each recorded run from the live terminal. Compare two recordings across 12 markets, open a single simulation or test the effect of changing the risk weight. Keep unmatched orders visible and distinguish the result across all scenarios from a filtered market or period. The separate BTC study compares delays and fees using the same recorded orders. System tests lets visitors compare the cost of computing each quote from scratch with reusing prior results. Keep those local measurements separate from exchange delays.

Replays use a single dialog with a path back through the fee editor, repricing and the original trial. On compact screens the tier menu opens at the bottom. Saved files stay on the visitor’s device. Only the two public examples support sharing settings by link.

[Pipeline](https://flux-markets.vercel.app/pipeline.html) opens with a dated recording. **Start live run** starts or joins a separate [on-demand session](docs/OBSERVATORY.md) in Vercel Sandbox. Visitors share three minutes of public exchange data flowing through a single Kafka broker and three consumer groups. Show the remaining time, daily limit messages and the difference between live results and recorded experiments.

Keep the offline report usable on its own. The synthetic exercise, live data and local benchmark results must be visibly identifiable. No trading, investment advice, sign-in, paid integrations or data-entry requirement.

## Evidence on hand

Recorded runs and machine details live in docs/results. The exercises in examples/check model specific cutoff cases. There is no verified user count.

## Product principles

- Give the visitor a working market before asking for input.
- Explain a disconnect and the age of the data.
- Keep captures local, time zones explicit and exports reusable.
- Make the pointer path available to the keyboard wherever possible.
