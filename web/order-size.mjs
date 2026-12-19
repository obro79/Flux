const baseSize = {
  BTC: 1,
  ETH: 10,
  SOL: 100,
  XRP: 1000,
  DOGE: 10000,
  ADA: 10000,
  LINK: 100,
  AVAX: 100,
  LTC: 100,
  SUI: 1000,
  XLM: 10000,
  DOT: 1000,
};
export const sizes = new Intl.NumberFormat("en-US", {
  maximumFractionDigits: 8,
  maximumSignificantDigits: 10,
  roundingPriority: "lessPrecision",
});
export const units = (v) => (v > 0 && v < 1e-8 ? "<0.00000001" : sizes.format(v));
const inputs = new Intl.NumberFormat("en-US", { useGrouping: false, maximumFractionDigits: 8 });
export const bps = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });

function parseSize(text) {
  if (!/^(?:\d{1,10}(?:\.\d{0,8})?|\.\d{1,8})$/.test(text)) return null;
  const value = Number(text);
  if (!(value > 0 && value <= 1e9)) return null;
  // Refuse quantities that would round to a different decimal in the link or CSV.
  const [whole, fraction = ""] = text.split(".");
  const tail = fraction.replace(/0+$/, "");
  const canonical = String(Number(whole)) + (tail ? "." + tail : "");
  return inputs.format(value) === canonical ? value : null;
}

const $ = (id) => document.getElementById(id);

// Both simulations use the same base quantity. Only an asset switch changes
// its units, so selecting a different exchange preserves a custom size.
export class OrderSize {
  constructor(initial, onChange) {
    this.initial = initial === null ? null : (parseSize(initial) ?? "");
    this.onChange = onChange;
    this.fields = [$("impactSize"), $("routeSize")];
    for (const input of this.fields) input.oninput = () => this.update(input.value);
  }

  setAsset(asset) {
    if (asset === this.asset) return;
    this.asset = asset;
    $("impactUnit").textContent = $("routeUnit").textContent = asset;
    const unit = baseSize[asset] ?? 1;
    $("impactPresets").replaceChildren(
      ...[unit / 10, unit, unit * 10].map((quantity) => {
        const button = document.createElement("button");
        button.textContent = sizes.format(quantity);
        button.value = quantity;
        button.setAttribute("aria-label", button.textContent + " " + asset);
        button.onclick = () => this.pick(quantity);
        return button;
      }),
    );
    this.update(this.initial === "" ? "" : inputs.format(this.initial ?? unit), false);
    this.initial = null;
  }

  pick(quantity) {
    this.update(inputs.format(Math.max(1e-8, Math.min(1e9, quantity))));
  }

  update(text, notify = true) {
    this.quantity = parseSize(text);
    this.size = this.quantity ? inputs.format(this.quantity) : null;
    for (const input of this.fields) {
      if (input.value !== text) input.value = text;
      input.setAttribute("aria-invalid", !this.quantity);
    }
    for (const button of $("impactPresets").children)
      button.setAttribute("aria-pressed", Number(button.value) === this.quantity);
    if (notify) this.onChange();
  }
}
