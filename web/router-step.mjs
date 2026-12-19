import { icon } from "./marks.mjs";

const $ = (id) => document.getElementById(id);

// Test → replay → fee editor share a single dialog. Park each parent view
// with its listeners and selection intact. Only the visible Back button
// handles Escape, including when the nested rate picker has just closed.
export function openStep({ id, opener, label, description }, show) {
  const sheet = $("sheet");
  const body = $("sheetBody");
  const title = $("sheetTitle");
  const previous = {
    content: [...body.childNodes],
    back: sheet.querySelector(".sheet-back"),
    title: title.textContent,
    description: sheet.getAttribute("aria-describedby"),
    scroll: sheet.scrollTop,
  };
  const controller = new AbortController();
  const back = document.createElement("button");

  function dispose() {
    controller.abort();
    back.remove();
    if (sheet.open || !previous.back) {
      if (previous.description) sheet.setAttribute("aria-describedby", previous.description);
      else sheet.removeAttribute("aria-describedby");
    }
  }

  function restore(event) {
    if (!back.isConnected) return;
    event?.preventDefault();
    dispose();
    if (previous.back) title.before(previous.back);
    title.textContent = previous.title;
    body.replaceChildren(...previous.content);
    sheet.scrollTop = previous.scroll;
    opener.focus({ preventScroll: true });
  }

  back.id = id;
  back.className = "sheet-back";
  back.innerHTML = `<i>${icon("left")}</i>Back`;
  back.setAttribute("aria-label", label);
  back.onclick = restore;
  previous.back?.remove();
  title.before(back);
  sheet.addEventListener("cancel", restore, { signal: controller.signal });
  sheet.addEventListener("close", dispose, { signal: controller.signal });
  sheet.setAttribute("aria-describedby", description);
  body.replaceChildren();
  try {
    show(restore);
    sheet.scrollTop = 0;
    back.focus({ preventScroll: true });
  } catch (error) {
    restore();
    throw error;
  }
}
