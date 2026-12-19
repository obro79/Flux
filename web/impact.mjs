const positive = (value) => Number.isFinite(value) && value > 0;

export function validSide(rows, ascending) {
  if (!Array.isArray(rows) || !rows.length || rows.length > 25) return false;
  let previous = ascending ? 0 : Infinity;
  for (const row of rows) {
    if (!Array.isArray(row) || row.length !== 2) return false;
    const [price, size] = row;
    if (!positive(price) || !positive(size)) return false;
    if (ascending ? price <= previous : price >= previous) return false;
    previous = price;
  }
  return true;
}

// Use the decimal digits supplied by the feed so 0.1 + 0.2 fills exactly
// 0.3 without a tolerance that could erase a genuinely tiny order.
function decimal(value) {
  const [digits, exponent] = value.toExponential().split("e");
  const coefficient = digits.replace(".", "");
  return { coefficient: BigInt(coefficient), power: Number(exponent) - coefficient.length + 1 };
}

// Use the same integer grid for live fills and for repricing close decisions.
export function decimalUnits(values) {
  const parsed = values.map(decimal);
  const power = parsed.reduce((min, value) => Math.min(min, value.power), Infinity);
  const integers = parsed.map((value) => value.coefficient * 10n ** BigInt(value.power - power));
  return { power, integers };
}

// Divide before converting to Number. Keep guard digits even for tiny ratios.
export function ratio(numerator, denominator, power) {
  const shift = Math.max(0, 20 + String(denominator).length - String(numerator).length);
  const quotient = (numerator * 10n ** BigInt(shift)) / denominator;
  return Number(`${quotient}e${power - shift}`);
}

export function validBook(book) {
  return validSide(book?.asks, true) && validSide(book?.bids, false) && book.bids[0][0] < book.asks[0][0];
}

// All candidate prices and sizes share integer units. Each fee-adjusted
// price carries six extra decimal places. One hundredth of a bp is one ppm.
export function prepareSweep(rows, quantity, buy) {
  const { power: tick, integers: prices } = decimalUnits(rows.map((row) => row.price));
  const { power: scale, integers: sizes } = decimalUnits([...rows.map((row) => row.available), quantity]);
  const amount = (value) => Number(`${value}e${scale}`);
  const cost = (value) => Number(`${value}e${scale + tick}`);
  const netTick = tick - 6;
  const usd = scale + netTick;
  const dollars = (value) => Number(`${value}e${usd}`);
  const requested = sizes.pop();
  const candidates = rows.map((row, i) => {
    const priceUnits = prices[i];
    const feeUnits = priceUnits * BigInt(Math.round((row.bps ?? 0) * 100));
    const netUnits = priceUnits * 1_000_000n + (buy ? feeUnits : -feeUnits);
    return { ...row, priceUnits, feeUnits, netUnits, size: sizes[i] };
  });

  function sweep(ordered, best = ordered[0]) {
    let filled = 0n;
    let total = 0n;
    let fees = 0n;
    let net = 0n;
    const levels = [];
    const allocations = {};
    for (const row of ordered) {
      const { price, available, size, venue, level } = row;
      const left = requested - filled;
      const taken = size < left ? size : left;
      const value = row.priceUnits * taken;
      const subtotal = cost(value);
      if (!positive(subtotal)) return null;
      filled += taken;
      total += value;
      const fill = { price, available, taken: amount(taken), cumulative: amount(filled), subtotal };
      if (venue) {
        const charge = row.feeUnits * taken;
        const proceeds = row.netUnits * taken;
        if (!positive(dollars(proceeds))) return null;
        fees += charge;
        net += proceeds;
        allocations[venue] = (allocations[venue] ?? 0n) + taken;
        Object.assign(fill, { venue, level, fee: dollars(charge), net: dollars(proceeds) });
      }
      levels.push(fill);
      if (filled === requested) break;
    }

    const baseline = best.priceUnits * filled;
    const difference = total >= baseline ? total - baseline : baseline - total;
    const impactBps = ratio(difference, baseline, 4);
    const notional = cost(total);
    const vwap = ratio(total, filled, tick);
    if (!positive(notional) || !positive(vwap) || !Number.isFinite(impactBps)) return null;
    const summary = {
      best: best.price,
      filled: amount(filled),
      remaining: amount(requested - filled),
      notional,
      vwap,
      impactBps,
      complete: filled === requested,
      levels,
    };
    if (best.venue) {
      const netVwap = ratio(net, filled, netTick);
      if (!positive(dollars(net)) || !positive(netVwap)) return null;
      Object.assign(summary, { fee: dollars(fees), net: dollars(net), netVwap });
      for (const venue of Object.keys(allocations)) allocations[venue] = amount(allocations[venue]);
    }
    return { summary, net, allocations };
  }
  return { candidates, sweep, dollars, amount, requested, scale, tick, usd };
}

function singleSide(rows, quantity, buy) {
  const { candidates, sweep } = prepareSweep(
    rows.map(([price, available]) => ({ price, available })),
    quantity,
    buy,
  );
  return sweep(candidates)?.summary;
}

// Compare equal base quantities against the two ungrouped visible sides.
export function marketImpact(book, quantity) {
  if (!positive(quantity) || !validBook(book)) return null;
  const buy = singleSide(book.asks, quantity, true);
  const sell = singleSide(book.bids, quantity, false);
  return buy && sell ? { buy, sell } : null;
}
