from pathlib import Path

import pytest

from scripts import build_site

REPORT = """<html><head><meta content="default-src 'none'; script-src 'unsafe-inline'">
<style>base</style></head><body>synthetic</body></html>"""


@pytest.fixture
def site(tmp_path, monkeypatch):
    web = tmp_path / "web"
    for file in (
        "index.html",
        "ui.css",
        "home.mjs",
        "mark.svg",
        "robots.txt",
        "router-study.csv.gz",
        "policy-study.csv.gz",
        "policy-repeat.csv.gz",
        "router-example.json",
        "router-decision-example.json",
        "preview.png",
        "vercel.json",
        "fonts/Flux.woff2",
        "fonts/OFL.txt",
        "api/history.mjs",
        "api/quotes.mjs",
        "api/pipeline.mjs",
        "package.json",
        "package-lock.json",
    ):
        path = web / file
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_text(file)
    monkeypatch.setattr(build_site, "report", lambda: REPORT)
    return web, tmp_path / "site"


def snapshot(directory: Path):
    return {p.relative_to(directory).as_posix(): p.read_bytes() for p in directory.rglob("*") if p.is_file()}


@pytest.mark.parametrize(
    "missing", ["policy-data.mjs", "policy-study.csv.gz", "policy-repeat.mjs", "policy-repeat.csv.gz"]
)
def test_both_recordings_required_for_routing_report(site, missing):
    web, output = site
    for name in ("policy.html", "policy-data.mjs", "policy-repeat.mjs"):
        (web / name).write_text(name)
    (web / missing).unlink()
    with pytest.raises(FileNotFoundError, match=missing):
        build_site.build(output, web)
    assert not (output / "policy.html").exists()


def test_public_files_only_and_repeatable_build(site):
    web, output = site
    allowed = snapshot(web)
    for filename in (
        ".env",
        ".env.production",
        ".git/config",
        ".private.mjs",
        ".vercel/project.json",
        "secrets.json",
        "api/internal.mjs",
        "fonts/private.txt",
        "local/input.csv",
        "private.csv.gz",
        "simulations.json",
        "private.png",
    ):
        path = web / filename
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_text("private data")
    build_site.build(output, web)
    files = snapshot(output)
    assert files.keys() == allowed.keys() | {"history.mjs", "quotes.mjs", "lab.html"}
    assert all(files[name] == content for name, content in allowed.items())
    for module in ("history.mjs", "quotes.mjs"):
        assert files[module] == files["api/" + module]
    assert b"private data" not in b"".join(files.values())
    assert b"font-src 'self'" in files["lab.html"]
    assert b"synthetic" in files["lab.html"]
    build_site.build(output, web)
    assert snapshot(output) == files


def test_hosted_lab_and_project_link_survive_rebuild(site):
    web, output = site
    link = output / ".vercel" / "project.json"
    link.parent.mkdir(parents=True)
    link.write_text("project")
    build_site.build(output, web)
    (web / "lab.css").write_text("body {color: red}")
    (web / "lab.js").write_text("addNavigation()")
    (web / "index.html").write_text("updated")
    build_site.build(output, web)
    page = (output / "lab.html").read_text()
    assert "base\nbody {color: red}\n</style>" in page
    assert "<script>\naddNavigation()\n</script>\n</body>" in page
    assert (output / "index.html").read_text() == "updated"
    assert not (output / "lab.js").exists()
    assert link.read_text() == "project"
    assert build_site.report() == REPORT


def test_refuse_unrelated_files_and_source_output(site):
    web, output = site
    output.mkdir()
    (output / "index.html").write_text("user file")
    with pytest.raises(ValueError):
        build_site.build(output, web)
    assert (output / "index.html").read_text() == "user file"
    with pytest.raises(ValueError):
        build_site.build(web, web)


def test_refuse_linked_sources_and_destinations(site, tmp_path):
    web, output = site
    private = tmp_path / "private"
    private.write_text("private data")
    build_site.build(output, web)
    (output / "linked.css").symlink_to(private)
    (web / "linked.css").write_text("public")
    with pytest.raises(ValueError):
        build_site.build(output, web)
    assert private.read_text() == "private data"
    (web / "lab.js").symlink_to(private)
    with pytest.raises(ValueError):
        build_site.build(tmp_path / "new", web)


def test_pipeline_link_works_before_the_replay_script_loads(site, monkeypatch):
    web, output = site
    (web / "lab.js").write_text("route()")
    button = '<button data-page="pipeline"><i></i>Pipeline</button>'
    report = REPORT.replace("synthetic", button)
    monkeypatch.setattr(build_site, "report", lambda: report)
    build_site.build(output, web)
    page = (output / "lab.html").read_text()
    assert '<a data-page="pipeline" href="/pipeline.html"><i></i>Pipeline</a>' in page
    assert button in build_site.report()
