import { icon } from "./marks.mjs";

const speeds = [0.5, 1, 2, 5];

// LiveStore returns chronological OHLCV rows with scalar fields. Copy once
// on entry so even a subsequent update to the last candle cannot leak in.
export function barTimeline({ bars, otherBars = {}, venue, asset, minutes }) {
  const copy = (rows) => rows.map((bar) => Object.freeze({ ...bar }));
  const primary = copy(bars);
  const comparisons = Object.entries(otherBars).map(([id, rows]) => [id, copy(rows)]);
  return {
    length: primary.length,
    indexOfTime: (time) => primary.findIndex((bar) => bar.time === time),
    through(count) {
      if (!Number.isInteger(count) || count < 1 || count > primary.length)
        throw new RangeError("Invalid candle");
      const end = primary[count - 1].time;
      const aligned = comparisons.map(([id, rows]) => [
        id,
        Object.freeze(rows.filter((bar) => bar.time <= end)),
      ]);
      return Object.freeze({
        bars: Object.freeze(primary.slice(0, count)),
        otherBars: Object.freeze(Object.fromEntries(aligned)),
        venue,
        asset,
        minutes,
      });
    },
  };
}

export function attachBarReplay({ root, trigger, onChange, message, getSnapshot }) {
  const page = root.ownerDocument;
  let timeline = null;
  let frame = null;
  let count = 0;
  let speed = 1;
  let timer = null;

  trigger.setAttribute("aria-controls", root.id);
  trigger.setAttribute("aria-pressed", "false");
  root.hidden = true;
  root.setAttribute("role", "group");
  root.setAttribute("aria-label", "Candle replay");
  root.innerHTML = `
    <div class="replay-controls">
      <div class="replay-steps">
        <button type="button" id="replayPrev" aria-label="Previous candle" title="Previous candle (←)">${icon("left")}</button>
        <button type="button" id="replayPlay">${icon("play")}</button>
        <button type="button" id="replayNext" aria-label="Next candle" title="Next candle (→)">${icon("right")}</button>
      </div>
      <span id="replayCount" aria-hidden="true"></span>
      <input id="replayRange" type="range" min="1" step="1" aria-label="Replay candle" aria-describedby="replayKeys">
      <time id="replayTime"></time>
      <button type="button" id="replaySpeed"></button>
      <button type="button" id="replayExit" title="Return to live chart (Esc)">Exit replay</button>
    </div>
    <span id="replayKeys" class="sr">Left and right step one candle. Home and End seek. Space plays or pauses. Escape returns to live.</span>`;
  const find = (id) => root.querySelector("#replay" + id);
  const prev = find("Prev"),
    play = find("Play"),
    next = find("Next");
  const range = find("Range"),
    time = find("Time"),
    rate = find("Speed"),
    position = find("Count");

  function render() {
    const end = count === timeline.length;
    if (frame?.bars.length !== count) frame = timeline.through(count);
    const stamp = new Date(frame.bars.at(-1).time).toISOString();
    time.dateTime = stamp;
    time.textContent = stamp.slice(5, 16).replace("T", " ") + " UTC";
    time.title = stamp.slice(0, 16).replace("T", " ") + " UTC";
    position.textContent = count + " / " + timeline.length;
    range.value = count;
    range.style.setProperty("--played", (100 * (count - 1)) / (timeline.length - 1) + "%");
    range.setAttribute("aria-valuetext", `Candle ${count} of ${timeline.length}, ${time.title}`);
    prev.setAttribute("aria-disabled", count === 1);
    next.setAttribute("aria-disabled", end);
    const action = timer != null ? "Pause" : end ? "Restart" : "Play";
    if (play.title !== action) {
      play.title = action;
      play.setAttribute("aria-label", action + " replay");
      play.innerHTML = icon(timer != null ? "pause" : end ? "rewind" : "play");
    }
    rate.textContent = speeds[speed] + "×";
    rate.title = `Change replay speed (${speeds[speed]} candles per second)`;
    rate.setAttribute("aria-label", rate.title);
    onChange();
  }

  function stop() {
    clearInterval(timer);
    timer = null;
  }

  function pause() {
    if (timer == null) return;
    stop();
    render();
  }

  function seek(value) {
    stop();
    count = Math.max(1, Math.min(value, timeline.length));
    render();
  }

  function start() {
    if (page.hidden) return;
    stop();
    if (count === timeline.length) count = 1;
    // Advance one observed candle per tick. Never catch up by skipping
    // candles after a stall, or start automatically when the tab returns.
    timer = setInterval(() => {
      if (page.hidden) return pause();
      count++;
      if (count === timeline.length) stop();
      render();
    }, 1000 / speeds[speed]);
    render();
  }

  function close() {
    if (!timeline) return;
    stop();
    timeline = frame = null;
    const restore = root.contains(page.activeElement);
    root.hidden = true;
    trigger.setAttribute("aria-pressed", "false");
    if (restore) trigger.focus({ preventScroll: true });
    onChange();
  }

  function enter(time, exact, captured) {
    const snapshot = timeline ? null : (captured ?? getSnapshot());
    if (!timeline && !(snapshot?.bars?.length >= 2)) return message("Replay needs at least two candles.");
    const source = timeline ?? barTimeline(snapshot);
    // A panned chart may point to a candle that has since left the store.
    // Only the toolbar may fall back to the default position in that case.
    const index = source.indexOfTime(exact ? time : snapshot.startTime);
    if (exact && index < 0) return message("That candle is unavailable for replay.");
    timeline = source;
    range.max = timeline.length;
    root.hidden = false;
    trigger.setAttribute("aria-pressed", "true");
    seek(index < 0 ? Math.floor(timeline.length * 0.7) : index + 1);
    play.focus({ preventScroll: true });
  }

  function toggle() {
    if (timeline) close();
    else enter();
  }

  trigger.onclick = toggle;
  find("Exit").onclick = close;
  prev.onclick = () => {
    if (count > 1) seek(count - 1);
  };
  next.onclick = () => {
    if (count < timeline.length) seek(count + 1);
  };
  play.onclick = () => (timer == null ? start() : pause());
  rate.onclick = () => {
    speed = (speed + 1) % speeds.length;
    if (timer != null) start();
    else render();
  };
  range.onpointerdown = pause;
  range.oninput = () => seek(range.valueAsNumber);
  root.onkeydown = (event) => {
    if (event.altKey || event.metaKey || event.ctrlKey || event.shiftKey) return;
    const key = event.key;
    if (key === "Escape") close();
    else if (key === "ArrowLeft") seek(count - 1);
    else if (key === "ArrowRight") seek(count + 1);
    else if (key === "Home") seek(1);
    else if (key === "End") seek(timeline.length);
    else if (key === " " && event.target === range) {
      if (!event.repeat) play.click();
    } else return;
    event.preventDefault();
    event.stopPropagation();
  };
  page.addEventListener("visibilitychange", () => {
    if (page.hidden) pause();
  });

  return {
    get active() {
      return timeline != null;
    },
    get playing() {
      return timer != null;
    },
    current: () => frame,
    fromTime: (time, captured) => enter(time, true, captured),
    close,
    pause,
    toggle,
  };
}
