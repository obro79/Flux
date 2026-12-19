// On phones an on-screen keyboard may shrink only the visual viewport.
// During pinch zoom leave placement and panning entirely to the browser.
export function fitSheetToKeyboard(sheet) {
  const viewport = window.visualViewport;
  if (!viewport || !sheet.querySelector("input, #latencyPanel")) return;
  const controller = new AbortController();
  const { signal } = controller;
  let frame = 0;

  function fit() {
    frame = 0;
    const keyboard = sheet.open && viewport.scale === 1 && innerHeight - viewport.height > 80;
    sheet.toggleAttribute("data-keyboard", keyboard);
    sheet.toggleAttribute("data-short", keyboard && viewport.height < 300);
    sheet.style.top = keyboard ? viewport.offsetTop + "px" : "";
    sheet.style.maxHeight = keyboard ? viewport.height + "px" : "";
    const input = document.activeElement;
    if (keyboard && sheet.contains(input) && input.matches('input:not([type="checkbox"])')) {
      const target = input.closest(".rate-entry, .delay-entry, .market-search") ?? input;
      target.scrollIntoView({ block: "nearest", inline: "nearest", behavior: "instant" });
    }
  }

  function queueFit() {
    if (!frame) frame = requestAnimationFrame(fit);
  }
  for (const event of ["resize", "scroll"]) viewport.addEventListener(event, queueFit, { signal });
  sheet.addEventListener("focusin", queueFit, { signal });
  sheet.addEventListener("close", () => {
    controller.abort();
    cancelAnimationFrame(frame);
    fit();
  }, { once: true });
  fit();
}
