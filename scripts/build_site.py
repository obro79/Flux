"""Assemble a standalone Flux site from public assets and the synthetic replay."""

import argparse
import re
from pathlib import Path

from scripts.replay_report import report

WEB = Path(__file__).resolve().parents[1] / "web"
GENERATOR = '<meta name="generator" content="Flux site builder">'


def hosted_lab(web: Path) -> bytes:
    page = report()
    policy = "default-src 'none';"
    if policy not in page or "</style>" not in page or "</body>" not in page:
        raise ValueError("Unexpected replay template")
    page = page.replace(policy, policy + " font-src 'self';", 1)
    page = page.replace("<style>", GENERATOR + "\n<style>", 1)
    js = web / "lab.js"
    for css in (web / "lab.css", web / "report-bar.css"):
        if css.is_file():
            page = page.replace("</style>", "\n" + css.read_text(encoding="utf-8") + "\n</style>", 1)
    if js.is_file():
        # Keep hosted destinations usable before the standalone report loads.
        # Its original sections remain available via their local fragment URLs.
        for name, destination in (("pipeline", "/pipeline.html"), ("results", "/policy.html")):
            page = re.sub(
                rf'<button data-page="{name}">(.*?)</button>',
                rf'<a data-page="{name}" href="{destination}">\1</a>',
                page,
                count=1,
            )
        start, _, end = page.rpartition("</body>")
        page = start + "<script>\n" + js.read_text(encoding="utf-8") + "\n</script>\n</body>" + end
    return page.encode("utf-8")


def public_assets(web: Path) -> dict[Path, bytes]:
    files = {Path("index.html"), Path("vercel.json"), Path("api/history.mjs"), Path("api/quotes.mjs")}
    files.update({Path("api/pipeline.mjs"), Path("package.json"), Path("package-lock.json")})
    # An incomplete pair would leave the report or its order inspector unusable.
    if (web / "policy.html").is_file():
        files.update(map(Path, ("policy-data.mjs", "policy-study.csv.gz", "policy-repeat.mjs", "policy-repeat.csv.gz")))
    for item in web.iterdir():
        if item.name.startswith(".") or not item.is_file():
            continue
        if item.suffix in {".mjs", ".css", ".html", ".svg"} or item.name in {
            "robots.txt",
            "preview.png",
            "router-study.csv.gz",
            "policy-study.csv.gz",
            "policy-repeat.csv.gz",
            "router-example.json",
            "router-decision-example.json",
        }:
            files.add(Path(item.name))
    fonts = web / "fonts"
    if fonts.is_dir():
        for item in fonts.iterdir():
            if item.name.startswith(".") or not item.is_file():
                continue
            if item.suffix == ".woff2" or (
                item.suffix == ".txt" and re.search(r"(^|[_.-])(ofl|licen[cs]e)([_.-]|$)", item.stem, re.I)
            ):
                files.add(Path("fonts", item.name))

    for path in [web, web / "api", fonts, web / "lab.js", *(web / file for file in files)]:
        if path.is_symlink():
            raise ValueError(f"Refusing linked source asset: {path}")
    assets = {file: (web / file).read_bytes() for file in sorted(files)}
    for module in ("history.mjs", "quotes.mjs"):
        assets[Path(module)] = assets[Path("api", module)]
    assets[Path("lab.html")] = hosted_lab(web)
    return assets


def build(output: Path, web: Path = WEB) -> None:
    if output.is_symlink() or output.resolve().is_relative_to(web.resolve()):
        raise ValueError("Choose a separate output directory outside the web source")
    assets = public_assets(web)
    output.mkdir(parents=True, exist_ok=True)
    existing = [path for path in output.iterdir() if path.name != ".vercel"]
    if existing:
        for path in existing:
            nested = path.name in {"api", "fonts"} and path.is_dir() and not path.is_symlink()
            for file in path.iterdir() if nested else [path]:
                if file.relative_to(output) not in assets or file.is_symlink() or not file.is_file():
                    raise ValueError(f"Unexpected output entry: {file}")
                if file.stat().st_nlink > 1:
                    raise ValueError(f"Refusing to overwrite a hard link: {file}")
        lab = output / "lab.html"
        if not lab.is_file() or GENERATOR.encode() not in lab.read_bytes():
            raise ValueError("Refusing to overwrite a directory without a generated lab")
    for name, content in assets.items():
        target = output / name
        target.parent.mkdir(exist_ok=True)
        target.write_bytes(content)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        build(args.output)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(args.output.resolve())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
