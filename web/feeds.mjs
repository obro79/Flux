// These are public spot markets only. Never substitute USD stablecoin pairs.
import { symbols, bitfinexSymbol } from "./catalog.mjs";

function markets(format) {
  return new Map(symbols.map((asset) => [format(asset), asset]));
}
const coinbase = markets((a) => a + "-USD");
const kraken = markets((a) => a + "/USD");
const bitstamp = markets((a) => "live_trades_" + a.toLowerCase() + "usd");
const bitfinex = markets(bitfinexSymbol);

const tickerRequest = {
  method: "subscribe",
  req_id: 2401,
  params: { channel: "ticker", event_trigger: "trades", snapshot: true, symbol: [...kraken.keys()] },
};

function isTickerFrame(frame) {
  return (
    frame.req_id === tickerRequest.req_id ||
    frame.channel === "ticker" ||
    frame.result?.channel === "ticker" ||
    frame.params?.channel === "ticker"
  );
}

function krakenTicker(row, received) {
  const asset = kraken.get(row?.symbol);
  if (!asset) return;
  const { last, change } = row;
  if (!Number.isFinite(last) || last <= 0 || !Number.isFinite(change)) return;
  const open = last - change;
  if (!Number.isFinite(open) || open <= 0) return;
  const stamp = row.timestamp;
  if (
    typeof stamp !== "string" ||
    !/^\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/.test(stamp)
  )
    return;
  const time = Date.parse(stamp);
  if (!Number.isSafeInteger(time) || time < 1e12 || time >= 1e13) return;
  // Date.parse silently rolls impossible dates such as February 30 into March.
  const date = stamp.slice(0, 10);
  if (new Date(date).toISOString().slice(0, 10) !== date) return;
  return { venue: "kraken", asset, last, change, time, received };
}

const feeds = {
  coinbase: {
    url: "wss://advanced-trade-ws.coinbase.com",
    requests: [
      { type: "subscribe", channel: "market_trades", product_ids: [...coinbase.keys()] },
      { type: "subscribe", channel: "heartbeats" },
    ],
    read(frame, emit) {
      if (frame.type === "error") return false;
      if (frame.channel !== "market_trades" || !Array.isArray(frame.events)) return;
      for (const event of frame.events) {
        if (event?.type !== "update" || !Array.isArray(event.trades)) continue;
        for (const row of event.trades) {
          const asset = coinbase.get(row?.product_id);
          if (!asset) continue;
          // Coinbase reports the maker. This UI consistently shows the taker.
          const side = direction(row.side);
          if (side)
            emit(
              asset,
              row.trade_id,
              timestamp(row.time),
              row.price,
              row.size,
              side === "BUY" ? "SELL" : "BUY",
            );
        }
      }
    },
  },
  kraken: {
    url: "wss://ws.kraken.com/v2",
    requests: [
      {
        method: "subscribe",
        params: { channel: "trade", snapshot: false, symbol: [...kraken.keys()] },
      },
    ],
    read(frame, emit) {
      if (frame.success === false) return false;
      if (frame.channel !== "trade" || frame.type !== "update" || !Array.isArray(frame.data)) return;
      for (const row of frame.data) {
        const asset = kraken.get(row?.symbol);
        if (asset)
          emit(asset, row.trade_id, timestamp(row.timestamp), row.price, row.qty, direction(row.side));
      }
    },
  },
  bitstamp: {
    url: "wss://ws.bitstamp.net",
    requests: [...bitstamp.keys()].map((channel) => ({ event: "bts:subscribe", data: { channel } })),
    // The browser doesn't expose transport ping/pong. Allow for quiet markets.
    idleMs: 180_000,
    read(frame, emit) {
      if (["bts:error", "bts:request_reconnect", "bts:unsubscription_succeeded"].includes(frame.event))
        return false;
      if (frame.event !== "trade") return;
      const asset = bitstamp.get(frame.channel);
      const row = frame.data;
      if (!asset || !row || (row.type !== 0 && row.type !== 1)) return;
      const micros = row.microtimestamp;
      if (typeof micros !== "string" && !Number.isSafeInteger(micros)) return;
      if (!/^\d{16}$/.test(micros)) return;
      emit(
        asset,
        row.id,
        Math.floor(Number(micros) / 1000),
        row.price,
        row.amount,
        row.type === 0 ? "BUY" : "SELL",
      );
    },
  },
  bitfinex: {
    url: "wss://api-pub.bitfinex.com/ws/2",
    requests: [...bitfinex.keys()].map((symbol) => ({ event: "subscribe", channel: "trades", symbol })),
    read(frame, emit, channels) {
      if (frame.event === "error" || frame.event === "unsubscribed") return false;
      if (frame.event === "info") {
        if ([20051, 20060, 20061].includes(frame.code) || frame.platform?.status === 0) return false;
        return;
      }
      if (frame.event === "subscribed" && frame.channel === "trades") {
        const asset = bitfinex.get(frame.symbol);
        if (asset && Number.isSafeInteger(frame.chanId)) {
          // Only the latest channel for each asset can deliver trades.
          for (const [id, prior] of channels) {
            if (prior === asset) channels.delete(id);
          }
          channels.set(frame.chanId, asset);
        }
        return;
      }
      // Skip snapshots and the "tu" follow-up for the same execution.
      if (!Array.isArray(frame) || frame[1] !== "te" || !Array.isArray(frame[2])) return;
      const asset = channels.get(frame[0]);
      const [id, time, amount, price] = frame[2];
      if (asset && Number.isFinite(amount))
        emit(asset, id, time, price, Math.abs(amount), amount > 0 ? "BUY" : "SELL");
    },
  },
};

export const WSS_ORIGINS = Object.freeze(Object.values(feeds).map((feed) => new URL(feed.url).origin));

function direction(value) {
  const side = typeof value === "string" && value.toUpperCase();
  return side === "BUY" || side === "SELL" ? side : null;
}

function timestamp(value) {
  return typeof value === "string" && /T.*(Z|[+-]\d\d:\d\d)$/.test(value) ? Date.parse(value) : NaN;
}

function positive(value) {
  if (typeof value === "string" && /^\d+(?:\.\d+)?(?:e[+-]?\d+)?$/i.test(value)) value = Number(value);
  return Number.isFinite(value) && value > 0 ? value : null;
}

function validId(id) {
  if (typeof id === "string") return /^\d+$/.test(id) && /[1-9]/.test(id);
  return Number.isSafeInteger(id) && id > 0;
}

// Subscription failures scoped to one product must not tear down healthy siblings.
function rejectedAsset(venue, frame, channels) {
  if (venue === "bitstamp" && frame.event === "bts:request_reconnect") return;
  if (venue === "bitfinex") {
    if (frame.event === "info") return;
    if (channels.has(frame.chanId)) {
      const asset = channels.get(frame.chanId);
      channels.delete(frame.chanId);
      return asset;
    }
  }
  const names = { coinbase, kraken, bitstamp, bitfinex }[venue];
  const product =
    frame.product_id ??
    frame.symbol ??
    frame.result?.symbol ??
    frame.params?.symbol ??
    frame.data?.channel ??
    frame.channel;
  if (names.has(product)) return names.get(product);
  // Some venues identify the failed market only in their error text.
  const message = frame.error ?? frame.message ?? frame.msg ?? frame.data?.message;
  if (typeof message === "string") {
    for (const token of message.split(/[^a-zA-Z0-9_:/-]+/)) {
      if (names.has(token)) return names.get(token);
    }
  }
}

function subscribe(venue, feed, onTrade, onStatus, onSubscriptionError, onTicker) {
  const withTicker = venue === "kraken" && typeof onTicker === "function";
  let socket, timer, openedAt;
  let stopped = false;
  let attempts = 0;

  function disconnect() {
    clearTimeout(timer);
    if (!socket) return;
    const previous = socket;
    socket = null;
    previous.onopen = previous.onmessage = previous.onerror = previous.onclose = null;
    previous.close();
  }

  function retry() {
    disconnect();
    if (stopped) return;
    if (globalThis.navigator?.onLine === false) {
      onStatus(venue, "offline");
      return;
    }
    // A rejected subscription can open the transport briefly. Only a stable
    // session earns a fresh retry budget.
    if (openedAt !== null && Date.now() - openedAt >= 30_000) attempts = 0;
    const cap = Math.min(60_000, 2000 * 2 ** attempts++);
    timer = setTimeout(connect, cap * (0.5 + Math.random() / 2));
    onStatus(venue, "retrying");
  }

  function connect() {
    if (stopped || socket) return;
    clearTimeout(timer);
    if (globalThis.navigator?.onLine === false) {
      onStatus(venue, "offline");
      return;
    }
    openedAt = null;
    onStatus(venue, "connecting");
    if (stopped) return;
    try {
      socket = new WebSocket(feed.url);
    } catch {
      retry();
      return;
    }
    const current = socket;
    const rejected = new Set();
    let heard = false;
    const channels = new Map(); // Bitfinex IDs belong to this connection only.
    const fail = () => {
      if (current === socket) retry();
    };
    function watchdog(timeout) {
      clearTimeout(timer);
      timer = setTimeout(fail, timeout);
    }
    watchdog(15_000);
    current.onclose = current.onerror = fail;
    current.onopen = () => {
      if (current !== socket) return;
      try {
        for (const request of feed.requests) current.send(JSON.stringify(request));
        if (withTicker) current.send(JSON.stringify(tickerRequest));
      } catch {
        fail();
        return;
      }
      openedAt = Date.now();
      watchdog(feed.idleMs ?? 45_000);
    };
    current.onmessage = ({ data }) => {
      if (current !== socket || typeof data !== "string") return;
      const received = Date.now();
      let frame;
      try {
        frame = JSON.parse(data);
      } catch {
        return;
      }
      if (!frame || typeof frame !== "object") return;
      watchdog(feed.idleMs ?? 45_000);
      // An open socket that never answers is not a working feed. Every venue
      // confirms a subscription, so a quiet market still counts.
      if (!heard) {
        heard = true;
        onStatus(venue, "open");
        if (current !== socket) return;
      }
      // Ticker acknowledgments and errors must never reject a trade subscription.
      if (withTicker && isTickerFrame(frame)) {
        if (frame.channel !== "ticker" || frame.success === false || !Array.isArray(frame.data)) return;
        if (frame.type !== "snapshot" && frame.type !== "update") return;
        for (const row of frame.data) {
          if (current !== socket) return;
          const ticker = krakenTicker(row, received);
          if (ticker) onTicker(ticker);
        }
        return;
      }
      function emit(asset, id, time, rawPrice, rawSize, side) {
        if (current !== socket || !side || !Number.isSafeInteger(time) || time < 1e12 || time >= 1e13) return;
        if (!validId(id)) return;
        const price = positive(rawPrice);
        const size = positive(rawSize);
        if (!price || !size) return;
        rejected.delete(asset);
        onTrade({ venue, asset, id: String(id), time, received, price, size, side });
      }
      if (feed.read(frame, emit, channels) === false) {
        const asset = rejectedAsset(venue, frame, channels);
        if (!asset) return fail();
        if (rejected.has(asset)) return;
        rejected.add(asset);
        onSubscriptionError(venue, asset);
        if (rejected.size === symbols.length) fail();
      }
    };
  }

  function offline() {
    if (stopped) return;
    disconnect();
    onStatus(venue, "offline");
  }

  globalThis.addEventListener?.("online", connect);
  globalThis.addEventListener?.("offline", offline);
  connect();
  return () => {
    stopped = true;
    globalThis.removeEventListener?.("online", connect);
    globalThis.removeEventListener?.("offline", offline);
    disconnect();
  };
}

export function subscribeTrades({
  onTrade,
  onTicker,
  onStatus = () => {},
  onSubscriptionError = (venue, asset) => console.warn("Trade subscription rejected", venue, asset),
}) {
  const stops = Object.entries(feeds).map(([venue, feed]) =>
    subscribe(venue, feed, onTrade, onStatus, onSubscriptionError, onTicker),
  );
  return () => stops.forEach((stop) => stop());
}
