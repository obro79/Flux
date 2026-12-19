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

## Overview

**Creative North Star: "The exchange terminal"**

One near-black surface connects the selected market, its order book and the trade tape. Read the quote, scan the spread, then follow an order through the router without losing the pair.

Keep the distinction between a live book, a frozen quote and a recording visible beside the numbers. A visitor can follow a comparison to one decision, inspect the prices and take the evidence away.

**Key Characteristics:**

- Square panels meet at single-pixel rules.
- Prices share a baseline. Columns hold still as digits change.
- Selection, direction and freshness each have a text or shape cue.

## Colors

A quiet neutral scale leaves blue for interaction and two market colors for direction.

### Primary

- **Exchange blue** (#6496ff) marks focus, links and selected tabs. **Action blue** (#215beb) carries white labels on primary actions.

### Secondary

- **Bid green** (#20bb8a) marks bids, rising prices and gains. **Ask red** (#f3546c) marks asks, falling prices and losses. Pair them with signs, labels or position.

### Neutral

- **Terminal black** (#0b0c0e) spans the plot and panels. **Graphite** (#26282d) separates tools. Use #1d1f23 between records.
- **Ink** (#f2f4f7) carries values, #bcc1cb supports controls and #9299a6 labels ticks and time.

### Named Rules

**The Shared Scale Rule.** Scale both sides of the book to the larger cumulative total. Give bars in the same comparison a common zero and scale.

## Typography

Local Geist carries navigation, headings and quotes. Desk sets quantities, timestamps and fine plot labels. Fall back to system-ui and ui-monospace respectively. Use tabular figures.

### Hierarchy

- **Quote** reaches 23px at weight 585 on wide screens. The symbol beside it reaches 20px at 640.
- **Body** uses 14px/1.4. **Section** uses 14px at 545. Keep units close to column headings.
- **Level** uses 11–12px Desk at 450. Keep prices right aligned and retain precision for close comparisons.

## Layout

From 1100px, an 82px rail anchors the market workspace. At narrower widths navigation moves above it. Keep the chart prominent and preserve the order book and tape as separate views on phones. Use 16px panel insets, 14px in the ladder and 6px between icon and label. Let filters wrap before values clip.

At 929px and below, give the selected benchmark market a separate view and return focus to its row on Back. On compact screens turn horizontal tables into metric rows, keeping strategy values aligned. Preserve chart and order selections through rotation. Keep the main action in view when a phone keyboard appears.

## Elevation & Depth

Shared panels stay flat. Use a 1px edge around menus and dialogs. Reserve the 0 12px 28px #0009 shadow for overlays above the plot. Chart tools fade in over 140ms and rise 4px over 160ms. Skip travel with reduced motion. Animate pipeline flow only during a live session.

## Shapes

Use 0px corners on panels, fields and buttons. Keep the silhouettes of exchange and asset marks intact.

## Components

- **Navigation** keeps an icon over a short label in each 81 × 62px rail link. Use #121b2c for the current destination, #17191d on hover and a 2px blue outline for keyboard focus.
- **Tabs** share a 42px strip with a 2px underline for the selected view. Segmented controls use a dark blue pressed state and a brighter label.
- **Controls** use flat fills, compact padding and labels that name the action. Brighten on hover, keep focus visible and dim unavailable actions. Explain invalid inputs beside the field and suppress affected results.
- **Price chart** keeps the candle inspector, drawings and price markers in market coordinates. Keep percentage change relative to the first visible raw close. Use a separate lower scale for RSI, MACD, ATR or venue spreads. Floating menus follow the visual viewport and the compact toolbar retains candle actions under the three dots.
- **Range stats** describes the visible raw candles. Trace drawdown downward from the running closing high. Break the trace over missing buckets, mark the peak and trough, and provide exact dates and prices beneath it. Keep the replay action next to those observations.
- **Bar replay** uses a blue play control, square scrubber and a UTC playhead. Keep the replay status visible as the adjacent order book updates. Hide future annotations, the live timer and the live dot. Place the price chart above the tape on phones.
- **Book and tape** keep the raw best bid and ask beside the 34px spread row. Group displayed levels independently. Let a single side fill the ladder. Keep execution time in UTC.
- **Router** pairs the chosen allocation with the best complete single venue. Name the fee assumption, flag partial fills and preserve snapshot time while frozen.
- **Fees and venues** puts the exchange name, rolling volume tier and editable rate on the same row. Below 611px the name sits above a two-column pair. Give the rate a visible bps suffix. The menu aligns volume on the left and taker rate on the right. Use a blue check beside the current tier. Anchor it to the field on desktop and to the bottom of the viewport on touchscreens. Allow 44px per touch option. Keep the custom value visible below the scrolling tiers. Escape closes only the top layer. Type a tier prefix to move focus. The previous custom rate for each venue is available until the sheet closes. A blank rate has no checked tier.
- **Benchmarks** distinguish recording-wide results from scenario filters. Label the baseline, UTC recording, units, delay and complete sample count. Use a dash for missing values and a number for a measured zero. Switching the recording preserves filters and starts the order inspector at the first result.
- **System tests** pair the two computing times on the same scale. Keep the units and both values beside the bars. A selected row explains the workload and its limits. The timing covers local computation only. Show reuse on public order books in its own disclosure. Plot unchanged depth and opposite-side changes on one labeled zero-based axis. Keep the counts available on small screens.
- **Risk test** uses a shared 0× to 2× axis for the change in mean savings and the counts of missed gains and avoided losses. Keep the selected counts and per-pair effects beside the chart. Mark the recorded 1× policy separately from the cursor. The largest changes link to original orders. The market and time-block checks use a shared zero line and a reference tick for the full sample.
- **Replay** follows a selected trade or saved trial through its evidence. Local imports stay on the device. The standalone report carries its own styles. Preserve square corners and the blue action color even without hosted fonts.
- **Routing replay** leads with the outcome at the selected delay and shows which venues the quote used. Keep recorded fees separate from edits. Copying a public example includes the selected delay, active venues and any changed rates. Local files offer only local exports.

## Do's and Don'ts

### Do:

- **Do** label measured, recorded and simulated data where they appear.
- **Do** provide a keyboard path for chart and table inspection.
- **Do** separate a change in outcome from the quoted advantage.

### Don't:

- **Don't** add rounded cards, orange accents or decorative gradients.
- **Don't** flash whole panels on every incoming quote.
- **Don't** imply that a simulation placed an order.

## Reference capture

`web/preview.png` records BTC/USD on Coinbase with four public feeds at 1440 × 960 on 18 December 2026. Recreate it with `FLUX_SCREENSHOTS` in `tests/browser/terminal.cjs` and check quote coverage before replacing it.
