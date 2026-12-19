---
name: Flux
description: A dark trading workstation for market data, simulated routing and execution research.
colors:
  bg: "#0b0c0e"
  border: "#26282d"
  chrome: "#101216"
  rule: "#1d1f23"
  hover: "#17191d"
  selected: "#101e3a"
  rail-selected: "#121b2c"
  ink: "#f2f4f7"
  soft: "#bcc1cb"
  muted: "#9299a6"
  line: "#6496ff"
  trace: "#578bff"
  up: "#20bb8a"
  down: "#f3546c"
  pressed: "#111d34"
  capture: "#215beb"
  capture-hover: "#3065ed"
  save: "#1d2025"
  lab-primary: "#3370ff"
  lab-link: "#7fa8ff"
  white: "#ffffff"
typography:
  symbol:
    fontFamily: "Geist, system-ui, sans-serif"
    fontSize: "20px"
    fontWeight: 640
    lineHeight: 1.24
    letterSpacing: "-0.035em"
  quote:
    fontFamily: "Geist, system-ui, sans-serif"
    fontSize: "23px"
    fontWeight: 585
    lineHeight: 1.25
    letterSpacing: "-0.02em"
  section:
    fontFamily: "Geist, system-ui, sans-serif"
    fontSize: "14px"
    fontWeight: 545
  body:
    fontFamily: "Geist, system-ui, sans-serif"
    fontSize: "14px"
    lineHeight: 1.4
  field-label:
    fontFamily: "Geist, system-ui, sans-serif"
    fontSize: "13px"
  subheading:
    fontFamily: "Geist, system-ui, sans-serif"
    fontSize: "18px"
    fontWeight: 550
  rail:
    fontFamily: "Geist, system-ui, sans-serif"
    fontSize: "11.5px"
    fontWeight: 460
  book:
    fontFamily: "Desk, ui-monospace, monospace"
    fontSize: "clamp(11px, 4.25cqi, 12px)"
    fontWeight: 450
    lineHeight: 1
  print:
    fontFamily: "Desk, ui-monospace, monospace"
    fontSize: "11.5px"
    letterSpacing: "-0.015em"
  lab-quote:
    fontSize: "clamp(23px, 2vw, 30px)"
    letterSpacing: "-0.035em"
rounded:
  square: "0px"
spacing:
  rail: "82px"
  pad: "16px"
  book-pad: "14px"
  lab-pad: "20px"
  pipeline-inset: "clamp(18px, 2vw, 36px)"
  icon-gap: "6px"
components:
  rail-item:
    textColor: "{colors.soft}"
    width: "81px"
    height: "62px"
    typography: "{typography.rail}"
  rail-item-current:
    backgroundColor: "{colors.rail-selected}"
    textColor: "{colors.line}"
  chart-tabs:
    height: "42px"
    typography: "{typography.section}"
    padding: "0 16px"
  interval:
    textColor: "{colors.soft}"
    height: "29px"
    padding: "0 7px"
  interval-selected:
    backgroundColor: "{colors.pressed}"
    textColor: "{colors.line}"
  range-stats:
    textColor: "{colors.soft}"
    padding: "0 6px"
    height: "32px"
    rounded: "{rounded.square}"
  book-group:
    backgroundColor: "{colors.bg}"
    textColor: "{colors.ink}"
    height: "25px"
    padding: "0 22px 0 8px"
    rounded: "{rounded.square}"
  book-level:
    typography: "{typography.book}"
    padding: "0 14px"
  book-spread:
    height: "34px"
    backgroundColor: "{colors.bg}"
  depth-chart:
    backgroundColor: "{colors.bg}"
    textColor: "{colors.muted}"
  trade-print:
    height: "23px"
    typography: "{typography.print}"
  capture-button:
    height: "35px"
    backgroundColor: "{colors.capture}"
    textColor: "{colors.white}"
  capture-button-hover:
    backgroundColor: "{colors.capture-hover}"
  save-button:
    width: "38px"
    height: "35px"
    backgroundColor: "{colors.save}"
  lab-primary:
    backgroundColor: "{colors.lab-primary}"
    textColor: "{colors.white}"
  capture-notice:
    textColor: "{colors.trace}"
    padding: "7px 20px"
  policy-select:
    backgroundColor: "{colors.selected}"
    textColor: "{colors.line}"
    padding: "0 9px"
  market-row:
    textColor: "{colors.ink}"
    rounded: "{rounded.square}"
  fee-tier:
    backgroundColor: "{colors.chrome}"
    textColor: "{colors.ink}"
    rounded: "{rounded.square}"
---

# Design System: Flux

<!-- impeccable:design-map -->

See [components](.impeccable/design-full.md) and [product scope](PRODUCT.md).

## The exchange terminal

- Keep markets, orders and trades on one #0b0c0e surface. Use 1px rules and square corners.
- Use #6496ff for selection and focus, #20bb8a for bids and gains, #f3546c for asks and losses. Preserve signs and labels.
- Set controls in Geist and book levels in Desk. Use tabular figures, a 23px wide-screen quote and 11–12px levels.
- Reserve 82px for the rail from 1100px. Use 16px panel insets and 14px in the ladder.
- Keep related bars on a shared scale. Separate quoted savings from the chosen route and its result at arrival.

## Component map

| Surface | Source |
| --- | --- |
| Chart | [Shell](web/market.css) · [Tools](web/chart-controls.css) · [Studies](web/chart-indicator-panel.css) · [Replay](web/chart-replay.css) · [Range stats](web/chart-range.css) |
| Spread, cumulative levels and side selection | [Order book](web/book.css) |
| Route decision and arrival test | [Router](web/router.css) · [Latency](web/router-latency.css) |
| Fee tiers and saved decisions | [Fees](web/router-fees.css) · [Replay](web/study-replay.css) |
| Recorded results | [Routing](web/policy.css) · [Risk test](web/policy-risk.css) · [BTC execution](web/study.css) |
| Replay and telemetry | [Hosted lab](web/lab.css) · [Pipeline](web/pipeline.css) |

The [reference capture](web/preview.png) shows a public session. Component examples, motion and color ramps live in the [design sidecar](.impeccable/design.json).
