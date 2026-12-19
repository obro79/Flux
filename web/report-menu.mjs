// Keep the same links and reading order when the reports move into the phone header.
export function attachReportMenu(label) {
  const links = document.querySelector(".report-bar .report-links");
  const compact = matchMedia("(max-width: 655px)");
  const button = document.createElement("button");
  button.className = "report-picker";
  button.textContent = label;
  button.setAttribute("aria-label", label + " · Switch benchmark report");
  links.id = "reportLinks";
  button.setAttribute("aria-controls", links.id);

  const isOpen = () => button.getAttribute("aria-expanded") === "true";
  const toggle = (open) => button.setAttribute("aria-expanded", open);
  const inside = (node) => button.contains(node) || links.contains(node);
  function layout() {
    const focused = inside(document.activeElement);
    toggle(false);
    if (compact.matches) {
      links.before(button);
      if (focused) button.focus({ preventScroll: true });
    } else {
      if (button === document.activeElement) links.querySelector("[aria-current]").focus();
      button.remove();
    }
  }

  button.onclick = () => toggle(!isOpen());
  button.onkeydown = (event) => {
    if (event.key !== "ArrowDown") return;
    event.preventDefault();
    toggle(true);
    links.querySelector("a").focus();
  };
  document.addEventListener("keydown", (event) => {
    if (event.key !== "Escape" || !isOpen()) return;
    toggle(false);
    button.focus({ preventScroll: true });
  });
  const dismiss = ({ target }) => {
    if (isOpen() && !inside(target)) toggle(false);
  };
  document.addEventListener("pointerdown", dismiss);
  document.addEventListener("focusin", dismiss);
  compact.addEventListener("change", layout);
  layout();
}
