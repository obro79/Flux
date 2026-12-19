import { symbols, bitfinexSymbol } from "./catalog.mjs";

// Read-only spot level 2. Each connection starts with empty state and requires
// its own snapshot. A malformed delta invalidates the entire session.
const MAX_LEVELS = 100_000; // Coinbase sends the full resting book.
// A reader returns "depth", "heartbeat", or false for an unrelated frame.
const venues = {
  coinbase: {
    url: "wss://advanced-trade-ws.coinbase.com",
    subscribe: (a) => [{ type: "subscribe", channel: "level2", product_ids: [a + "-USD"] }],
    read(book, frame, asset) {
      if (frame.type === "error") throw new Error("Subscription rejected");
      // Subscription acknowledgments consume sequence numbers too.
      book.advance(frame.sequence_num);
      if (frame.channel !== "l2_data") return false;
      if (!Array.isArray(frame.events) || !frame.events.length) throw new Error("Missing events");
      for (const event of frame.events) {
        if (event.product_id !== asset + "-USD") throw new Error("Unexpected market");
        book.begin(event.type);
        for (const row of event.updates) {
          const side = row.side === "bid" ? "bids" : row.side === "offer" ? "asks" : null;
          book.set(side, row.price_level, row.new_quantity);
        }
        book.finish();
      }
      return "depth";
    },
  },
  kraken: {
    url: "wss://ws.kraken.com/v2",
    subscribe: (a) => [
      {
        method: "subscribe",
        params: { channel: "book", symbol: [a + "/USD"], depth: 25, snapshot: true },
      },
    ],
    read(book, frame, asset) {
      if (frame.success === false) throw new Error("Subscription rejected");
      if (frame.channel !== "book") return false;
      if (!Array.isArray(frame.data) || !frame.data.length) throw new Error("Missing book");
      for (const data of frame.data) {
        if (data.symbol !== asset + "/USD") throw new Error("Unexpected market");
        book.begin(frame.type);
        for (const side of ["bids", "asks"]) {
          for (const row of data[side])
            book.set(side, row.price, row.qty, digits(row.price) + digits(row.qty));
        }
        book.finish(25);
        if (checksum(book) !== data.checksum) throw new Error("Kraken checksum mismatch");
      }
      return "depth";
    },
  },
  bitstamp: {
    url: "wss://ws.bitstamp.net",
    subscribe: (a) => [
      { event: "bts:subscribe", data: { channel: "order_book_" + a.toLowerCase() + "usd" } },
    ],
    read(book, frame, asset) {
      if (["bts:error", "bts:request_reconnect", "bts:unsubscription_succeeded"].includes(frame.event))
        throw new Error("Subscription lost");
      if (frame.event !== "data" || frame.channel !== "order_book_" + asset.toLowerCase() + "usd")
        return false;
      // order_book replaces both sides on every frame. It is not diff_order_book.
      const stamp = number(frame.data.microtimestamp);
      if (!Number.isSafeInteger(stamp) || stamp <= 0) throw new Error("Invalid snapshot time");
      if (stamp <= book.stamp) return false;
      book.stamp = stamp;
      book.begin("snapshot");
      for (const side of ["bids", "asks"]) {
        for (const level of frame.data[side]) {
          if (!Array.isArray(level)) throw new Error("Malformed level");
          book.set(side, level[0], level[1]);
        }
      }
      book.finish(25);
      return "depth";
    },
  },
  bitfinex: {
    url: "wss://api-pub.bitfinex.com/ws/2",
    subscribe: (a) => [
      { event: "conf", flags: 65536 }, // SEQ_ALL includes heartbeats.
      {
        event: "subscribe",
        channel: "book",
        symbol: bitfinexSymbol(a),
        prec: "P0",
        freq: "F0",
        len: "25",
      },
    ],
    read(book, frame, asset) {
      if (
        frame.event === "error" ||
        frame.event === "unsubscribed" ||
        frame.platform?.status === 0 ||
        [20051, 20060, 20061].includes(frame.code)
      )
        throw new Error("Book unavailable");
      if (
        frame.event === "subscribed" &&
        frame.channel === "book" &&
        frame.symbol === bitfinexSymbol(asset)
      ) {
        if (!Number.isSafeInteger(frame.chanId)) throw new Error("Missing channel ID");
        book.channel = frame.chanId;
      }
      if (!Array.isArray(frame) || frame[0] !== book.channel) return false;
      const [, data, sequence] = frame;
      book.advance(sequence);
      // A heartbeat counts only after the initial snapshot and sequence check.
      if (data === "hb") return book.ready ? "heartbeat" : false;
      const snapshot = Array.isArray(data[0]);
      book.begin(snapshot ? "snapshot" : "update");
      for (const [price, count, amount] of snapshot ? data : [data]) {
        if (!Number.isInteger(count) || count < 0 || !Number.isFinite(amount) || amount === 0)
          throw new Error("Invalid book entry");
        book.set(amount > 0 ? "bids" : "asks", price, count === 0 ? 0 : Math.abs(amount));
      }
      book.finish();
      return "depth";
    },
  },
};

// Kraken checks the first ten asks followed by ten bids, including trailing zeros.
const crcTable = Uint32Array.from({ length: 256 }, (_, n) => {
  for (let i = 0; i < 8; i++) n = (n >>> 1) ^ (n & 1 ? 0xedb88320 : 0);
  return n;
});
function digits(value) {
  return String(value).replace(".", "").replace(/^0+/, "");
}
function checksum(book) {
  let crc = 0xffffffff;
  for (const levels of [book.asks, book.bids]) {
    for (const [, , digits] of levels.slice(0, 10)) {
      for (const char of digits) crc = (crc >>> 8) ^ crcTable[(crc ^ char.charCodeAt(0)) & 255];
    }
  }
  return (crc ^ 0xffffffff) >>> 0;
}

function number(value) {
  if (typeof value === "string" && /^\d+(?:\.\d+)?$/.test(value)) value = Number(value);
  if (!Number.isFinite(value) || value < 0) throw new Error("Invalid level");
  return value;
}

class Book {
  bids = [];
  asks = [];
  stamp = 0;
  ready = false;

  advance(sequence) {
    if (
      !Number.isSafeInteger(sequence) ||
      sequence < 0 ||
      (this.next !== undefined && this.next !== sequence)
    )
      throw new Error("Sequence gap");
    this.next = sequence + 1;
  }

  begin(type) {
    if (type === "snapshot") {
      this.bids = [];
      this.asks = [];
      this.ready = false;
    } else if (type !== "update" || !this.ready) throw new Error("Missing snapshot");
  }

  set(side, rawPrice, rawSize, digest) {
    const levels = this[side];
    const price = number(rawPrice);
    const size = number(rawSize);
    if (!levels || !price) throw new Error("Invalid side or price");
    if (levels.length >= MAX_LEVELS && size) throw new Error("Book exceeds memory limit");
    const level = digest ? [price, size, digest] : [price, size];
    if (!this.ready) {
      if (size) levels.push(level);
      return;
    }
    // Preserve the sorted snapshot. Only the changed level needs a lookup.
    let lo = 0,
      hi = levels.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (side === "bids" ? levels[mid][0] > price : levels[mid][0] < price) lo = mid + 1;
      else hi = mid;
    }
    const found = levels[lo]?.[0] === price;
    if (size) levels.splice(lo, found ? 1 : 0, level);
    else if (found) levels.splice(lo, 1);
  }

  finish(limit = MAX_LEVELS) {
    for (const side of ["bids", "asks"]) {
      const levels = this[side];
      if (!levels.length) throw new Error("Invalid book depth");
      if (!this.ready) {
        levels.sort((a, b) => (side === "bids" ? b[0] - a[0] : a[0] - b[0]));
        if (levels.some(([p], i) => i > 0 && levels[i - 1][0] === p)) throw new Error("Duplicate level");
      }
      if (levels.length > limit) levels.length = limit;
    }
    if (this.bids[0][0] >= this.asks[0][0]) throw new Error("Crossed book");
    this.ready = true;
  }
}

const VISIBLE_LEVELS = 25;
function sameTop(levels, previous) {
  if (previous.length !== Math.min(levels.length, VISIBLE_LEVELS)) return false;
  for (let i = 0; i < previous.length; i++) {
    if (levels[i][0] !== previous[i][0] || levels[i][1] !== previous[i][1]) return false;
  }
  return true;
}

function publicLevel([price, size]) {
  return [price, size];
}

export function subscribeDepth({ venue, asset, onBook, onStatus = () => {}, onSample, onUpdate }) {
  if (!Object.hasOwn(venues, venue) || !symbols.includes(asset)) {
    onStatus("unavailable");
    return () => {};
  }
  const feed = venues[venue];
  let socket, timer, delivery;
  let stopped = false,
    attempts = 0;

  function clear() {
    clearTimeout(timer);
    clearTimeout(delivery);
    delivery = undefined;
    if (!socket) return;
    const old = socket;
    socket = null;
    old.onmessage = old.onerror = old.onclose = old.onopen = null;
    old.close();
  }

  function offline() {
    clear();
    if (!stopped) onStatus("offline");
  }

  function retry() {
    clear();
    if (stopped) return;
    if (globalThis.navigator?.onLine === false) return offline();
    timer = setTimeout(connect, Math.min(30_000, 2000 * 2 ** attempts++) * (0.5 + Math.random() / 2));
    onStatus("retrying");
  }

  function connect() {
    if (stopped || socket) return;
    if (globalThis.navigator?.onLine === false) return offline();
    clearTimeout(timer);
    onStatus("connecting");
    if (stopped) return;
    try {
      socket = new WebSocket(feed.url);
    } catch {
      return retry();
    }
    const current = socket;
    const book = new Book();
    let received, opened, sampled;
    let bids = [],
      asks = [];
    function fail() {
      if (current === socket) retry();
    }
    function watchdog(ms) {
      clearTimeout(timer);
      timer = setTimeout(fail, ms);
    }
    // One lazy reader per connection. No extra levels are copied for a chart-only session.
    function readTop() {
      if (current !== socket || !book.ready) return null;
      return {
        bids: book.bids.slice(0, VISIBLE_LEVELS).map(publicLevel),
        asks: book.asks.slice(0, VISIBLE_LEVELS).map(publicLevel),
        received,
      };
    }
    function deliver() {
      if (current !== socket) return;
      delivery = undefined;
      sampled = Date.now();
      // A validated update outside the visible levels still confirms the feed is current.
      onSample?.(received);
      if (sameTop(book.bids, bids) && sameTop(book.asks, asks)) return;
      // Book.set replaces rows, so private shallow slices survive later deltas and callback edits.
      bids = book.bids.slice(0, VISIBLE_LEVELS);
      asks = book.asks.slice(0, VISIBLE_LEVELS);
      onBook({ bids: bids.map(publicLevel), asks: asks.map(publicLevel), received });
    }
    watchdog(15_000);
    current.onclose = current.onerror = fail;
    current.onopen = () => {
      if (current !== socket) return;
      try {
        for (const request of feed.subscribe(asset)) current.send(JSON.stringify(request));
      } catch {
        fail();
      }
    };
    current.onmessage = ({ data }) => {
      if (current !== socket) return;
      const now = Date.now();
      try {
        if (typeof data !== "string" || data.length > 16_000_000) throw new Error("Unexpected frame");
        // Preserve Kraken decimal scale before JSON.parse converts numbers.
        if (venue === "kraken") data = data.replace(/("(?:price|qty)"\s*:\s*)(\d+(?:\.\d+)?)/g, '$1"$2"');
        const kind = feed.read(book, JSON.parse(data), asset);
        if (!kind) return;
        if (!book.ready) throw new Error("Waiting for snapshot");
        watchdog(45_000);
        // Transport liveness cannot refresh a quote or enter the router's history.
        if (kind === "heartbeat") return;
      } catch {
        fail();
        return;
      }
      received = now;
      const first = opened === undefined;
      if (first) {
        opened = now;
        onStatus("open");
      }
      if (current !== socket) return;
      onUpdate?.(readTop);
      if (current !== socket) return;
      if (first) deliver();
      else {
        if (now - opened > 30_000) attempts = 0;
        if (delivery === undefined) delivery = setTimeout(deliver, Math.max(0, 200 - (now - sampled)));
      }
    };
  }

  globalThis.addEventListener?.("offline", offline);
  globalThis.addEventListener?.("online", connect);
  connect();
  return () => {
    stopped = true;
    globalThis.removeEventListener?.("offline", offline);
    globalThis.removeEventListener?.("online", connect);
    clear();
  };
}
