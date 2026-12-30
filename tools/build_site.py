#!/usr/bin/env python3
"""Build the static GitHub Pages site for aydb.

The site has six parts:

* index.html: the repository README rendered to HTML.
* docs/: the Markdown files under docs/ rendered to HTML, with the
  figures from docs/assets copied next to them.
* waterfall.html & ci-history.json: Chromium-style time-series CI & Trybot
  bot waterfall distinguishing code/test failures from infrastructure failures.
* badges/*.svg: per-OS and formal verification status badges embedded by the
  README.
* results.html: test and benchmark results collected by the CI workflow,
  with bar charts rendered as plain HTML and CSS.
* charts/*.svg: the SQLite comparison charts as images, embedded by the README.

Dependencies: Python 3 and the "markdown" package (pip install markdown).

Expected layout of the artifacts directory (what actions/download-artifact
produces when no artifact name is given, one sub-directory per artifact):

    <artifacts>/test-<os>/{fmt,clippy,tests,reliability}.txt
    <artifacts>/bench-<os>/bench/<name>.txt
    <artifacts>/bench-<os>/bench/status.txt   ("<name> exit=<n> seconds=<n>")

Missing files are reported as "no result"; they never abort the build.
"""

import argparse
import base64
import hashlib
import html
import json
import math
import posixpath
import re
import shutil
import sys
import textwrap
import urllib.parse
from pathlib import Path

OS_NAMES = ["windows-latest", "ubuntu-latest", "macos-latest"]

# Benchmarks in display order; the first two also feed the comparison tables.
BENCHES = [
    "standard_sql_bench",
    "sqlite_vs_aydb_bench",
    "concurrent_read_bench",
    "concurrent_write_bench",
    "tx_isolation_read_bench",
    "compaction_latency_bench",
    "pal_bench",
    "meta_wal_bench",
    "wisckey_bench",
    "lru_engine_bench",
    "auto_key_bench",
]
COMPARED = ["standard_sql_bench", "sqlite_vs_aydb_bench"]

MERMAID_VERSION = "10.9.1"
MERMAID_SRI = "sha384-WmdflGW9aGfoBdHc4rRyWzYuAjEmDwMdGdiPNacbwfGKxBW/SO6guzuQ76qjnSlr"

CSS = """
:root {
  color-scheme: light dark;
  --bg: #ffffff; --fg: #1f2328; --muted: #59636e; --border: #d1d9e0;
  --accent: #0969da; --code-bg: #f6f8fa; --ok: #1a7f37; --bad: #cf222e;
  --warn: #9a6700; --row: #f6f8fa;
  --infra: #8250df; --run: #0969da; --skip: #59636e;
  --ok-bg: #dafbe1; --bad-bg: #ffebe9; --infra-bg: #fbefff;
  --run-bg: #ddf4ff; --skip-bg: #f6f8fa;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #0d1117; --fg: #e6edf3; --muted: #9198a1; --border: #3d444d;
    --accent: #4493f8; --code-bg: #151b23; --ok: #3fb950; --bad: #f85149;
    --warn: #d29922; --row: #151b23;
    --infra: #bc8cff; --run: #58a6ff; --skip: #8b949e;
    --ok-bg: #12261e; --bad-bg: #2d1418; --infra-bg: #241935;
    --run-bg: #122338; --skip-bg: #161b22;
  }
}
* { box-sizing: border-box; }
html { -webkit-text-size-adjust: 100%; }
body {
  margin: 0; background: var(--bg); color: var(--fg);
  font: 16px/1.6 system-ui, -apple-system, "Segoe UI", Roboto, Helvetica,
        Arial, sans-serif;
}
a { color: var(--accent); }
nav.site {
  display: flex; flex-wrap: wrap; gap: 4px 20px; padding: 12px 16px;
  border-bottom: 1px solid var(--border);
}
nav.site a { text-decoration: none; font-weight: 600; }
nav.site a.current { color: var(--fg); }
main { max-width: 960px; margin: 0 auto; padding: 8px 16px 48px; }
h1, h2, h3, h4 { line-height: 1.25; margin: 1.6em 0 0.6em; }
h1 { font-size: 1.9em; border-bottom: 1px solid var(--border);
     padding-bottom: 0.3em; }
h2 { font-size: 1.45em; border-bottom: 1px solid var(--border);
     padding-bottom: 0.25em; }
h3 { font-size: 1.2em; }
img { max-width: 100%; height: auto; }
code, pre { font: 0.875em/1.45 ui-monospace, SFMono-Regular, Menlo,
            Consolas, "Liberation Mono", monospace; }
code { background: var(--code-bg); padding: 0.15em 0.35em;
       border-radius: 4px; }
pre { background: var(--code-bg); padding: 12px 14px; border-radius: 6px;
      overflow-x: auto; max-width: 100%; }
pre code { background: none; padding: 0; }
blockquote { margin: 1em 0; padding: 0 1em; color: var(--muted);
             border-left: 4px solid var(--border); }
hr { border: 0; border-top: 1px solid var(--border); margin: 2em 0; }
.table-wrap { overflow-x: auto; max-width: 100%; margin: 1em 0; }
table { border-collapse: collapse; }
th, td { border: 1px solid var(--border); padding: 6px 12px;
         text-align: left; vertical-align: top; }
tr:nth-child(even) td { background: var(--row); }
th { background: var(--code-bg); }
td.num { text-align: right; white-space: nowrap; }
.ok { color: var(--ok); font-weight: 600; }
.bad { color: var(--bad); font-weight: 600; }
.infra { color: var(--infra); font-weight: 600; }
.none { color: var(--muted); font-style: italic; }
.meta { color: var(--muted); }
.note { border: 1px solid var(--border); border-left: 4px solid var(--warn);
        border-radius: 6px; padding: 8px 16px; margin: 1em 0; }
.visually-hidden:where(:not(:focus-within, :active)) {
  position: absolute !important; clip-path: inset(50%) !important;
  overflow: hidden !important; width: 1px !important; height: 1px !important;
  margin: -1px !important; padding: 0 !important; border: 0 !important;
  white-space: nowrap !important;
}
.c-tip { position: fixed; z-index: 20; max-width: min(440px, 92vw);
         padding: 6px 10px; border-radius: 6px; pointer-events: none;
         background: var(--bg); color: var(--fg);
         border: 1px solid var(--border); font-size: 0.8125em;
         white-space: pre-line; box-shadow: 0 2px 8px rgba(0, 0, 0, 0.25); }
details { margin: 0.5em 0; }
details > summary { cursor: pointer; font-weight: 600; }
details details { margin-left: 1em; }
pre.raw { max-height: 32em; overflow: auto; }
"""

WATERFALL_CSS = """
main { max-width: 1180px; }
.wf-legend { display: flex; flex-wrap: wrap; gap: 8px 16px; margin: 12px 0 18px;
             font-size: 0.875em; align-items: center; }
.wf-pill { display: inline-flex; align-items: center; gap: 5px;
           padding: 2px 8px; border-radius: 999px; font-weight: 600;
           font-size: 0.8125em; border: 1px solid transparent;
           white-space: nowrap; }
.wf-pill.wf-pass { background: var(--ok-bg); color: var(--ok); border-color: var(--ok); }
.wf-pill.wf-fail { background: var(--bad-bg); color: var(--bad); border-color: var(--bad); }
.wf-pill.wf-infra { background: var(--infra-bg); color: var(--infra); border-color: var(--infra); }
.wf-pill.wf-running { background: var(--run-bg); color: var(--run); border-color: var(--run); }
.wf-pill.wf-cancelled, .wf-pill.wf-skipped, .wf-pill.wf-none {
  background: var(--skip-bg); color: var(--skip); border-color: var(--border);
}
.wf-triage { border: 1px solid var(--border); border-left: 4px solid var(--infra);
             border-radius: 6px; padding: 10px 16px; margin: 1em 0; }
.wf-triage.has-fail { border-left-color: var(--bad); }
.wf-triage.all-ok { border-left-color: var(--ok); }
.wf-triage ul { margin: 6px 0 0; padding-left: 20px; }
.wf-triage li { margin: 4px 0; }
.wf-cards { display: grid; gap: 12px; margin: 1em 0 1.5em;
            grid-template-columns: repeat(auto-fit, minmax(230px, 1fr)); }
.wf-card { border: 1px solid var(--border); border-radius: 8px;
           padding: 12px 14px; background: var(--bg); }
.wf-card:target { outline: 2px solid var(--accent); outline-offset: 2px; }
.wf-card-head { display: flex; justify-content: space-between;
                align-items: center; gap: 8px; margin-bottom: 6px; }
.wf-card-head h3 { margin: 0; font-size: 1em; }
.wf-streak { font-size: 0.875em; margin: 4px 0; font-weight: 600; }
.wf-counts { font-size: 0.8125em; color: var(--muted); margin: 2px 0 8px; }
.wf-spark { display: flex; gap: 3px; flex-wrap: nowrap; align-items: center; }
.wf-dot { display: inline-flex; align-items: center; justify-content: center;
          min-inline-size: 20px; min-block-size: 20px; border-radius: 3px;
          font-size: 0.72em; font-weight: 700; text-decoration: none;
          border: 1px solid transparent; }
.wf-wrap { overflow: auto; max-inline-size: 100%; max-block-size: 72vh;
           border: 1px solid var(--border); border-radius: 6px;
           margin: 1em 0 2em; container-type: inline-size; }
.wf-wrap:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
.wf-table { border-collapse: separate; border-spacing: 0; width: 100%;
            font-size: 0.875em; }
.wf-table th, .wf-table td { border: 0; border-right: 1px solid var(--border);
                             border-bottom: 1px solid var(--border);
                             padding: 5px 8px; vertical-align: middle; }
.wf-table thead th { position: sticky; top: 0; z-index: 3;
                     background: var(--code-bg); white-space: nowrap;
                     text-align: center; }
.wf-table thead th:first-child { left: 0; z-index: 4; text-align: left; }
.wf-table tbody th { position: sticky; left: 0; z-index: 2;
                     background: var(--bg); font-weight: 400;
                     min-inline-size: 230px; max-inline-size: 320px; }
.wf-table tbody tr:nth-child(even) th { background: var(--row); }
.wf-run-meta { display: flex; gap: 6px; align-items: baseline; flex-wrap: wrap; }
.wf-run-num { font-weight: 700; font-variant-numeric: tabular-nums; }
.wf-time { font-size: 0.8em; color: var(--muted);
           font-variant-numeric: tabular-nums; white-space: nowrap; }
.wf-subj { display: block; font-size: 0.8em; color: var(--muted);
           white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
           max-inline-size: 290px; }
.wf-table td { text-align: center; padding: 3px 4px; }
.wf-cell { display: inline-flex; flex-direction: column; align-items: center;
           justify-content: center; min-inline-size: 76px; min-block-size: 34px;
           padding: 3px 6px; border-radius: 5px; text-decoration: none;
           font-weight: 600; line-height: 1.2; border: 1px solid transparent; }
.wf-cell:focus-visible, .wf-dot:focus-visible {
  outline: 2px solid var(--accent); outline-offset: 2px;
}
.wf-sub { font-size: 0.72em; font-weight: 400; max-inline-size: 96px;
          white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.wf-pass { background: var(--ok-bg); color: var(--ok); border-color: var(--ok); }
.wf-fail { background: var(--bad-bg); color: var(--bad); border-color: var(--bad); }
.wf-infra { background: var(--infra-bg); color: var(--infra); border-color: var(--infra); }
.wf-running { background: var(--run-bg); color: var(--run); border-color: var(--run); }
.wf-cancelled, .wf-skipped, .wf-none {
  background: var(--skip-bg); color: var(--skip); border-color: var(--border);
}
@media (forced-colors: active) {
  .wf-cell, .wf-dot, .wf-pill, .wf-card { border: 1px solid CanvasText; }
  .wf-cell:focus-visible, .wf-dot:focus-visible { outline: 2px solid Highlight; }
}
"""

CHART_CSS = """
:root { --s0: #2a78d6; --s1: #eb6834; --s2: #1baf7a; }
@media (prefers-color-scheme: dark) {
  :root { --s0: #3987e5; --s1: #d95926; --s2: #199e70; }
}
figure.chart { margin: 1.5em 0 2em; }
figure.chart figcaption { font-weight: 600; line-height: 1.35; }
figure.chart figcaption span { display: block; font-weight: 400;
                               font-size: 0.875em; color: var(--muted); }
.c-legend { display: flex; flex-wrap: wrap; gap: 2px 16px; margin: 8px 0;
            font-size: 0.875em; color: var(--muted); }
.c-legend i { display: inline-block; width: 10px; height: 10px;
              border-radius: 2px; margin-right: 6px; }
.c-row, .c-axis { display: grid; column-gap: 12px;
                  grid-template-columns: minmax(0, 36%) minmax(0, 1fr); }
.c-row { border-radius: 4px; }
.c-row:hover, .c-row:focus-visible { background: var(--row); }
.c-row:focus-visible { outline: 2px solid var(--accent); outline-offset: -2px; }
.c-label { align-self: center; font-size: 0.875em; line-height: 1.3;
           padding: 4px 0 4px 4px; }
.c-plot { position: relative; padding: 5px 0; }
.c-grid { position: absolute; top: 0; bottom: 0; width: 1px;
          background: var(--border); }
.c-grid.base { background: var(--muted); }
.c-track { position: relative; height: 10px; margin-top: 2px; }
.c-track:first-of-type { margin-top: 0; }
.c-bar { position: absolute; top: 0; bottom: 0; min-width: 2px; }
.c-bar.up { border-radius: 0 4px 4px 0; }
.c-bar.down { border-radius: 4px 0 0 4px; }
.c-bar.s0, .c-legend i.s0 { background: var(--s0); }
.c-bar.s1, .c-legend i.s1 { background: var(--s1); }
.c-bar.s2, .c-legend i.s2 { background: var(--s2); }
.c-ticks { position: relative; height: 1.6em; font-size: 0.75em;
           color: var(--muted); font-variant-numeric: tabular-nums; }
.c-ticks span { position: absolute; top: 2px; transform: translateX(-50%);
                white-space: nowrap; }
.c-ticks span.first { transform: none; }
.c-ticks span.last { transform: translateX(-100%); }
@media (max-width: 640px) {
  .c-row, .c-axis { grid-template-columns: minmax(0, 1fr); }
  .c-axis .c-label { display: none; }
  .c-label { padding-bottom: 0; }
}
"""

CHART_SCRIPT_JS = """
(() => {
  const tip = document.createElement("div");
  tip.className = "c-tip";
  tip.hidden = true;
  document.body.append(tip);
  const hide = () => { tip.hidden = true; };
  const show = (event) => {
    const row = event.target.closest("[data-tip]");
    if (!row) { hide(); return; }
    tip.textContent = row.dataset.tip;
    tip.hidden = false;
    const box = row.getBoundingClientRect();
    const size = tip.getBoundingClientRect();
    const left = Math.max(8, Math.min(box.right - size.width,
                                      innerWidth - size.width - 8));
    const above = box.top - size.height - 6;
    const top = above >= 8 ? above : box.bottom + 6;
    tip.style.left = left + "px";
    tip.style.top = top + "px";
  };
  document.addEventListener("pointerover", show);
  document.addEventListener("focusin", show);
  document.addEventListener("focusout", hide);
  document.addEventListener("scroll", hide, true);
})();
"""

CHART_SCRIPT_SHA256 = base64.b64encode(
    hashlib.sha256(CHART_SCRIPT_JS.encode("utf-8")).digest()
).decode("ascii")

CHART_SCRIPT = "<script>%s</script>" % CHART_SCRIPT_JS

NAV_ITEMS = [
    ("overview", "Overview", "index.html"),
    ("waterfall", "Waterfall", "waterfall.html"),
    ("results", "Results", "results.html"),
    ("docs", "Docs", "docs/index.html"),
]


# --------------------------------------------------------------------------
# HTML helpers
# --------------------------------------------------------------------------

def esc(text):
    return html.escape(str(text), quote=True)


MERMAID_INIT_JS = """
const dark = window.matchMedia("(prefers-color-scheme: dark)").matches;
document.querySelectorAll("pre > code.language-mermaid").forEach((code) => {
  const pre = code.parentElement;
  const div = document.createElement("pre");
  div.className = "mermaid";
  div.textContent = code.textContent;
  pre.replaceWith(div);
});
window.mermaid.initialize({ startOnLoad: false, securityLevel: "strict", theme: dark ? "dark" : "default" });
await window.mermaid.run({ querySelector: "pre.mermaid" });
"""

MERMAID_INIT_SHA256 = base64.b64encode(
    hashlib.sha256(MERMAID_INIT_JS.encode("utf-8")).digest()
).decode("ascii")

MERMAID_SCRIPT = (
    '<script src="https://cdn.jsdelivr.net/npm/mermaid@%s/dist/mermaid.min.js" '
    'integrity="%s" crossorigin="anonymous"></script>\n'
    '<script type="module">%s</script>\n'
) % (MERMAID_VERSION, MERMAID_SRI, MERMAID_INIT_JS)

CSP_BASE_DIRECTIVES = (
    "default-src 'self'; "
    "style-src 'unsafe-inline'; "
    "img-src 'self' https://toyoshim-i.github.io https://github.com data:; "
    "object-src 'none'; "
    "base-uri 'self'"
)

CSP_DEFAULT = "script-src 'none'; " + CSP_BASE_DIRECTIVES
CSP_CHART = (
    "script-src 'sha256-%s'; " % CHART_SCRIPT_SHA256 + CSP_BASE_DIRECTIVES
)
CSP_MERMAID = (
    "script-src https://cdn.jsdelivr.net 'sha256-%s'; " % MERMAID_INIT_SHA256
    + CSP_BASE_DIRECTIVES
)


def page(title, body, root, current, extra_head=""):
    """Wrap a body fragment in the shared layout. `root` is the relative
    path from the page to the site root ("" or "../" ...)."""
    nav = "".join(
        '<a href="{}{}"{}>{}</a>'.format(
            root,
            href,
            ' class="current" aria-current="page"' if key == current else "",
            label,
        )
        for key, label, href in NAV_ITEMS
    )
    if MERMAID_SCRIPT in extra_head:
        csp = CSP_MERMAID
    elif CHART_SCRIPT in body:
        csp = CSP_CHART
    else:
        csp = CSP_DEFAULT
    return (
        "<!doctype html>\n"
        '<html lang="en">\n<head>\n<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        '<meta name="color-scheme" content="light dark">\n'
        '<meta http-equiv="Content-Security-Policy" content="{}">\n'
        "<title>{}</title>\n<style>{}</style>\n{}</head>\n<body>\n"
        '<nav class="site" aria-label="Primary">{}</nav>\n<main>\n{}\n</main>\n</body>\n</html>\n'
    ).format(esc(csp), esc(title), CSS, extra_head, nav, body)


def wrap_tables(fragment):
    """Put every table in a horizontally scrolling container."""
    fragment = re.sub(r"<table\b", '<div class="table-wrap"><table', fragment)
    return fragment.replace("</table>", "</table></div>")


# --------------------------------------------------------------------------
# Markdown rendering and link rewriting
# --------------------------------------------------------------------------

def github_slug(value, separator):
    """Heading anchors compatible with GitHub: lower case, drop punctuation,
    one hyphen per space."""
    value = value.strip().lower()
    value = re.sub(r"[^\w\- ]", "", value)
    return value.replace(" ", separator)


def render_markdown(text):
    import markdown

    md = markdown.Markdown(
        extensions=["tables", "fenced_code", "sane_lists", "toc"],
        extension_configs={"toc": {"slugify": github_slug}},
    )
    return md.convert(text)


def first_heading(text, fallback):
    match = re.search(r"^#\s+(.+?)\s*$", text, re.M)
    if not match:
        return fallback
    cleaned = re.sub(r"[`*]", "", match.group(1))
    return re.sub(r"(?<!\w)_+|_+(?!\w)", "", cleaned)


class LinkRewriter:
    """Rewrites repo-relative href/src values found in rendered HTML.

    Links to Markdown files under docs/ (and README.md) point to the
    rendered pages, links into docs/assets stay relative to the copied
    assets, and anything else points to the GitHub blob (or tree) URL.
    """

    ATTR = re.compile(r'\b(href|src)="([^"]*)"')

    def __init__(self, repo_root, repo_url, branch):
        self.repo_root = Path(repo_root).resolve()
        self.repo_url = repo_url
        self.branch = branch

    def site_path(self, repo_path):
        """Return the site-relative path for a repo path, or None."""
        if repo_path == "README.md":
            return "index.html"
        if repo_path.startswith("docs/"):
            if repo_path.endswith(".md"):
                return repo_path[:-3] + ".html"
            if repo_path.startswith("docs/assets/"):
                return repo_path
        return None

    def rewrite(self, fragment, source_repo_path):
        """`source_repo_path` is the repo path of the Markdown file the
        fragment came from, e.g. "docs/phase1/00_OVERVIEW.md"."""
        source_dir = posixpath.dirname(source_repo_path)
        page_dir = posixpath.dirname(self.site_path(source_repo_path))

        def replace(match):
            attr, value = match.group(1), match.group(2)
            raw = html.unescape(value)
            if (not raw or raw.startswith("#") or raw.startswith("//")
                    or re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*:", raw)):
                return match.group(0)
            path, sep, fragment_id = raw.partition("#")
            path = path.split("?")[0]
            if path.startswith("/"):
                repo_path = posixpath.normpath(path.lstrip("/"))
            else:
                repo_path = posixpath.normpath(posixpath.join(source_dir, path))
            if (repo_path in ("", ".", "..") or repo_path.startswith("../")
                    or repo_path.startswith("/")):
                return match.group(0)
            target = self.site_path(repo_path)
            if target is not None:
                new = posixpath.relpath(target, page_dir or ".")
            else:
                full = (self.repo_root / repo_path).resolve()
                try:
                    full.relative_to(self.repo_root)
                except ValueError:
                    return match.group(0)
                kind = "tree" if full.is_dir() else "blob"
                new = "{}/{}/{}/{}".format(
                    self.repo_url, kind, self.branch, repo_path)
            if sep:
                new += "#" + fragment_id
            return '{}="{}"'.format(attr, esc(new))

        return self.ATTR.sub(replace, fragment)


def _ensure_within_repo(path, repo_root_resolved):
    resolved = path.resolve()
    try:
        resolved.relative_to(repo_root_resolved)
    except ValueError as exc:
        raise ValueError(f"path escapes repository root: {path} -> {resolved}") from exc
    return resolved


def _copy_assets_within_repo(assets_dir, dst_dir, repo_root_resolved):
    _ensure_within_repo(assets_dir, repo_root_resolved)
    for src in sorted(assets_dir.rglob("*")):
        _ensure_within_repo(src, repo_root_resolved)
        rel = src.relative_to(assets_dir)
        target = dst_dir / rel
        if src.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, target)


def build_markdown_pages(repo_root, out, repo_url, branch):
    repo_root_resolved = repo_root.resolve()
    rewriter = LinkRewriter(repo_root, repo_url, branch)
    doc_pages = []  # (repo_path, title)

    sources = [Path("README.md")]
    docs_dir = repo_root / "docs"
    for p in sorted(docs_dir.rglob("*.md")):
        _ensure_within_repo(p, repo_root_resolved)
        sources.append(p.relative_to(repo_root))
    for rel in sources:
        full_src = repo_root / rel
        _ensure_within_repo(full_src, repo_root_resolved)
        repo_path = rel.as_posix()
        text = full_src.read_text(encoding="utf-8")
        title = first_heading(text, rel.stem)
        body = render_markdown(text)
        body = rewriter.rewrite(body, repo_path)
        uses_mermaid = "language-mermaid" in body
        body = wrap_tables(body)
        target = out / rewriter.site_path(repo_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        depth = len(Path(rewriter.site_path(repo_path)).parts) - 1
        root = "../" * depth
        is_index = repo_path == "README.md"
        if is_index:
            body = status_banner(root) + body
        html_text = page(
            title, body, root, "overview" if is_index else "docs",
            MERMAID_SCRIPT if uses_mermaid else "",
        )
        target.write_text(html_text, encoding="utf-8", newline="\n")
        if not is_index:
            doc_pages.append((rewriter.site_path(repo_path), title))

    # Copy figures referenced by the documents.
    assets = docs_dir / "assets"
    if assets.is_dir():
        _copy_assets_within_repo(assets, out / "docs" / "assets", repo_root_resolved)

    listing = "<h1>Documentation</h1>\n<ul>\n"
    for site_path, title in doc_pages:
        listing += '<li><a href="{}">{}</a> <span class="meta">({})</span></li>\n'.format(
            esc(posixpath.relpath(site_path, "docs")), esc(title),
            esc(site_path[len("docs/"):-len(".html")] + ".md"))
    listing += "</ul>\n"
    (out / "docs").mkdir(exist_ok=True)
    (out / "docs" / "index.html").write_text(
        page("Documentation", listing, "../", "docs"), encoding="utf-8", newline="\n")


def status_banner(root):
    return (
        '<p class="meta">Latest CI: '
        '<a href="{}waterfall.html">bot waterfall</a> &middot; '
        '<a href="{}results.html">test and benchmark results</a>.</p>\n'
    ).format(root, root)


# --------------------------------------------------------------------------
# Result parsing
# --------------------------------------------------------------------------

def read_text(path):
    """Return the file's text, or None if it is missing or unreadable."""
    try:
        return Path(path).read_text(encoding="utf-8", errors="replace").replace("\r", "")
    except OSError:
        return None


def parse_test_results(text):
    """Sum the `test result:` lines printed by cargo test."""
    passed = failed = ignored = 0
    found = 0
    for match in re.finditer(
            r"^test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored",
            text, re.M):
        found += 1
        passed += int(match.group(2))
        failed += int(match.group(3))
        ignored += int(match.group(4))
    return {"found": found, "passed": passed, "failed": failed,
            "ignored": ignored}


def classify_tests(text):
    """Return (state, detail). state is one of ok, bad, none."""
    if text is None:
        return "none", "no result"
    counts = parse_test_results(text)
    if counts["found"] == 0:
        return "bad", "no test result lines (build or harness failure)"
    detail = "{} passed, {} failed, {} ignored".format(
        counts["passed"], counts["failed"], counts["ignored"])
    if counts["failed"] or re.search(r"^error(\[|:)", text, re.M):
        return "bad", detail
    return "ok", detail


def classify_fmt(text):
    if text is None:
        return "none", "no result"
    if text.strip():
        return "bad", "formatting differences or errors"
    return "ok", "formatted"


def classify_clippy(text):
    if text is None:
        return "none", "no result"
    matches = re.findall(r"^(?:error|warning)(?:\[|:|\b)", text, re.M)
    if matches:
        return "bad", "{} diagnostic(s)".format(len(matches))
    if "Finished" in text:
        return "ok", "no warnings"
    return "bad", "did not finish"


def classify_reliability(text):
    if text is None:
        return "none", "no result"
    if re.search(r"panicked at|^error(\[|:)|\bFAIL\b", text, re.M):
        return "bad", "failures or panic in output"
    rows = len(re.findall(r"\bPASS\b", text))
    if "SUITE" not in text:
        return "bad", "no suite output"
    return "ok", "{} checks passed".format(rows) if rows else "completed"


def parse_bench_status(text):
    """Parse lines like `name exit=0 seconds=12` into a dict."""
    result = {}
    if text is None:
        return result
    for line in text.splitlines():
        match = re.match(r"^(\S+) exit=(\d+) seconds=(\d+)", line)
        if match:
            result[match.group(1)] = (int(match.group(2)), int(match.group(3)))
    return result


def parse_test_status(text):
    """Parse lines like `tests exit=0` from test-status.txt, or None if absent."""
    if text is None:
        return None
    result = {}
    for line in text.splitlines():
        match = re.match(r"^(\S+) exit=(\d+)\s*$", line)
        if match:
            result[match.group(1)] = int(match.group(2))
    return result


def split_row(line):
    return [cell.strip() for cell in line.split("|")]


def parse_tables(text):
    """Extract ASCII tables from benchmark output.

    Returns a list of (section, header_cells, rows) where rows are lists of
    cells and the section is the title found between two `====` lines.
    A table is a header row containing `|`, a dashed separator line, and the
    `|` rows that follow it.
    """
    lines = text.splitlines()
    tables = []
    section = ""
    i = 0
    while i < len(lines):
        line = lines[i]
        if line.startswith("====") and i + 1 < len(lines):
            nxt = lines[i + 1]
            # A title sits between two `====` lines; a table header that
            # follows a closing `====` line is not a title.
            closed = any(l.startswith("====") for l in lines[i + 2:i + 4])
            if nxt.strip() and "|" not in nxt and closed:
                section = nxt.strip()
        if ("|" in line and i + 1 < len(lines)
                and re.match(r"^-{10,}\s*$", lines[i + 1])):
            header = split_row(line)
            rows = []
            j = i + 2
            while j < len(lines):
                if "|" in lines[j]:
                    rows.append(split_row(lines[j]))
                    j += 1
                elif (re.match(r"^-{10,}\s*$", lines[j])
                      and j + 1 < len(lines)
                      and "|" in lines[j + 1]
                      and not (j + 2 < len(lines)
                               and re.match(r"^-{10,}\s*$", lines[j + 2]))):
                    # Preserve summary rows (such as TOTAL SPEEDTEST1 SUITE TIME) separated
                    # by an internal dashed rule, without swallowing an adjacent table header.
                    j += 1
                else:
                    break
            tables.append((section, header, rows))
            i = j
            continue
        i += 1
    return tables


# --------------------------------------------------------------------------
# Results page
# --------------------------------------------------------------------------

def state_cell(state, text):
    return '<span class="{}">{}</span>'.format(state, esc(text))


def collect(artifacts):
    """Load all results into {os: {...}}."""
    data = {}
    for os_name in OS_NAMES:
        test_dir = artifacts / ("test-" + os_name)
        bench_dir = artifacts / ("bench-" + os_name) / "bench"
        entry = {
            "test_dir": test_dir.is_dir(),
            "bench_dir": bench_dir.is_dir(),
            "fmt": read_text(test_dir / "fmt.txt"),
            "clippy": read_text(test_dir / "clippy.txt"),
            "tests": read_text(test_dir / "tests.txt"),
            "reliability": read_text(test_dir / "reliability.txt"),
            "test_status": parse_test_status(read_text(test_dir / "test-status.txt")),
            "status": parse_bench_status(read_text(bench_dir / "status.txt")),
            "bench": {},
        }
        for name in BENCHES:
            entry["bench"][name] = read_text(bench_dir / (name + ".txt"))
        data[os_name] = entry
    return data


def os_summary_table(os_name, entry):
    rows = []
    test_status = entry.get("test_status")
    for key, label, text, classify in (
        ("fmt", "cargo fmt --check", entry["fmt"], classify_fmt),
        ("clippy", "Clippy (-D warnings)", entry["clippy"], classify_clippy),
        ("tests", "cargo test --all-targets", entry["tests"], classify_tests),
        ("reliability", "Reliability benchmark", entry["reliability"], classify_reliability),
    ):
        state, detail = classify(text)
        if test_status is None:
            if text is not None:
                state = "bad"
                detail = "exit status not recorded ({})".format(detail)
        elif key in test_status:
            exit_code = test_status[key]
            if exit_code != 0:
                state = "bad"
                if detail == "no result":
                    detail = "exit status {}".format(exit_code)
                else:
                    detail = "exit status {} ({})".format(exit_code, detail)
            elif text is None:
                state = "bad"
                detail = "exit status 0, output missing"
        elif text is not None:
            state = "bad"
            detail = "exit status not recorded ({})".format(detail)
        rows.append((label, state, detail))
    for name in BENCHES:
        text = entry["bench"][name]
        status = entry["status"].get(name)
        if text is None and status is None:
            rows.append((name, "none", "no result"))
        elif status is None:
            rows.append((name, "bad", "output present, exit status not recorded"))
        elif status[0] == 0 and text is None:
            rows.append((name, "bad",
                         "exit status 0 after {} s, output missing".format(status[1])))
        elif status[0] == 0:
            rows.append((name, "ok", "completed in {} s".format(status[1])))
        else:
            rows.append((name, "bad",
                         "exit status {} after {} s".format(*status)))
    out = ["<h3>{}</h3>".format(esc(os_name))]
    if not entry["test_dir"] and not entry["bench_dir"]:
        out.append('<p class="none">No artifacts were produced for this '
                   "operating system (no result).</p>")
    out.append('<div class="table-wrap"><table><thead><tr><th>Check</th>'
               "<th>Status</th><th>Detail</th></tr></thead><tbody>")
    labels = {"ok": "pass", "bad": "fail", "none": "no result"}
    for label, state, detail in rows:
        out.append("<tr><td><code>{}</code></td><td>{}</td><td>{}</td></tr>".format(
            esc(label), state_cell(state, labels[state]), esc(detail)))
    out.append("</tbody></table></div>")
    return "\n".join(out)


def merged_tables(data, bench):
    """Merge one benchmark's tables across operating systems.

    Tables are matched by (section, index within section) and kept in the
    order in which they first appear. Returns (order, merged), where
    merged[key]["rows"][label][os_name] holds the cells after the label.
    """
    order = []
    merged = {}
    for os_name in OS_NAMES:
        text = data[os_name]["bench"][bench]
        seen = {}
        for section, header, rows in (parse_tables(text) if text else []):
            index = seen.get(section, 0)
            seen[section] = index + 1
            key = (section, index)
            if key not in merged:
                merged[key] = {"header": header, "rows": {}, "labels": []}
                order.append(key)
            table = merged[key]
            for cells in rows:
                if not cells:
                    continue
                label = cells[0]
                if label not in table["rows"]:
                    table["rows"][label] = {}
                    table["labels"].append(label)
                table["rows"][label][os_name] = cells[1:]
    return order, merged


def comparison_tables(data):
    """Cross-OS tables for the SQLite-vs-aydb benchmarks."""
    out = []
    for bench in COMPARED:
        order, merged = merged_tables(data, bench)
        out.append("<h3><code>{}</code></h3>".format(esc(bench)))
        if not order:
            out.append('<p class="none">No parsable table rows (no result).</p>')
            continue
        for key in order:
            table = merged[key]
            section = key[0] or "(untitled)"
            columns = " / ".join(table["header"][1:])
            out.append("<h4>{}</h4>".format(esc(section)))
            out.append('<p class="meta">Each cell: {}</p>'.format(esc(columns)))
            out.append('<div class="table-wrap"><table><thead><tr><th>Row</th>')
            for os_name in OS_NAMES:
                out.append("<th>{}</th>".format(esc(os_name)))
            out.append("</tr></thead><tbody>")
            for label in table["labels"]:
                out.append("<tr><td>{}</td>".format(esc(label)))
                for os_name in OS_NAMES:
                    cells = table["rows"][label].get(os_name)
                    if cells is None:
                        out.append('<td class="none">no result</td>')
                    else:
                        out.append('<td class="num">{}</td>'.format(
                            esc(" / ".join(cells))))
                out.append("</tr>")
            out.append("</tbody></table></div>")
    return "\n".join(out)


# --------------------------------------------------------------------------
# Charts
# --------------------------------------------------------------------------

def first_number(cell):
    """Return the first number in a table cell, or None."""
    match = re.search(r"\d+(?:\.\d+)?", cell or "")
    return float(match.group()) if match else None


def ratio_scale(values):
    """Log2 axis around 1x. Returns (position, base, ticks, tick_label)."""
    lo_exp = min(-1, math.floor(math.log2(min(values))))
    hi_exp = max(1, math.ceil(math.log2(max(values))))
    span = hi_exp - lo_exp
    step = max(1, math.ceil(span / 6))

    def position(value):
        return (math.log2(value) - lo_exp) / span * 100

    ticks = [2.0 ** e for e in range(lo_exp, hi_exp + 1) if e % step == 0]
    return position, 1.0, ticks, lambda value: "{:g}x".format(value)


def compact_number(value):
    for limit, suffix in ((1e6, "M"), (1e3, "K")):
        if value >= limit:
            return "{:g}{}".format(value / limit, suffix)
    return "{:g}".format(value)


def linear_scale(high):
    """Zero-based axis up to a rounded maximum of at least `high`."""
    magnitude = 10.0 ** math.floor(math.log10(high))
    step = next(m * magnitude for m in (0.2, 0.5, 1, 2, 5, 10)
                if high / (m * magnitude) <= 5)
    top = math.ceil(high / step) * step

    def position(value):
        return value / top * 100

    ticks = [i * step for i in range(int(round(top / step)) + 1)]
    return position, 0.0, ticks, compact_number


def render_chart(title, note, rows, scale):
    """Render grouped horizontal bars, one track per operating system.

    `rows` is a list of (label, {os_name: (value, detail)}); `scale` is the
    result of ratio_scale or linear_scale.
    """
    out = ['<figure class="chart"><figcaption>{}<span>{}</span></figcaption>'
           .format(esc(title), esc(note))]
    out.append('<div class="c-legend">{}</div>'.format("".join(
        '<span><i class="s{}"></i>{}</span>'.format(i, esc(os_name))
        for i, os_name in enumerate(OS_NAMES))))
    position, base, ticks, tick_label = scale
    grid = "".join(
        '<div class="c-grid{}" style="left:{:.3f}%"></div>'.format(
            " base" if tick == base else "", position(tick))
        for tick in ticks)
    for label, values in rows:
        lines = [label]
        tracks = []
        for i, os_name in enumerate(OS_NAMES):
            if os_name not in values:
                lines.append("{}: no result".format(os_name))
                tracks.append('<div class="c-track"></div>')
                continue
            value, detail = values[os_name]
            lines.append("{}: {}".format(os_name, detail))
            start, end = sorted((position(base), position(value)))
            tracks.append(
                '<div class="c-track"><div class="c-bar s{} {}" '
                'style="left:{:.3f}%;width:{:.3f}%"></div></div>'.format(
                    i, "up" if value >= base else "down", start, end - start))
        tip = esc("\n".join(lines))
        out.append(
            '<div class="c-row" tabindex="0" role="img" aria-label="{0}" '
            'data-tip="{0}"><div class="c-label">{1}</div>'
            '<div class="c-plot">{2}{3}</div></div>'.format(
                tip, esc(label), grid, "".join(tracks)))
    tick_spans = []
    for tick in ticks:
        edge = (' class="first"' if position(tick) < 0.5 else
                ' class="last"' if position(tick) > 99.5 else "")
        tick_spans.append('<span{} style="left:{:.3f}%">{}</span>'.format(
            edge, position(tick), esc(tick_label(tick))))
    out.append('<div class="c-axis"><div class="c-label"></div>'
               '<div class="c-ticks">{}</div></div></figure>'.format(
                   "".join(tick_spans)))
    return "".join(out)


def ratio_chart(title, note, rows):
    """Render a ratio chart, or a "no result" line when `rows` has no data."""
    rows = [(label, values) for label, values in rows if values]
    if not rows:
        return '<p class="none">{}: no result</p>'.format(esc(title))
    values = [value for _, per_os in rows for value, _ in per_os.values()]
    return render_chart(title, note, rows, ratio_scale(values))


def reported_ratio_rows(table):
    """Rows of a table whose last column is a reported ratio such as 0.83x."""
    rows = []
    for label in table["labels"]:
        values = {}
        for os_name, cells in table["rows"][label].items():
            ratio = first_number(cells[-1]) if len(cells) >= 2 else None
            if ratio:
                values[os_name] = (ratio, "{:.2f}x ({})".format(
                    ratio, " vs ".join(cells[:-1])))
        rows.append((label, values))
    return rows


def computed_ratio(table, base_prefix, other_prefix):
    """{os_name: (ratio, detail)} from the first column of two table rows.

    The rows are found by label prefix; the ratio is other / base.
    """
    def find(prefix, os_name):
        for label in table["labels"]:
            cells = table["rows"][label].get(os_name)
            if label.startswith(prefix) and cells:
                return cells[0]
        return None

    values = {}
    for os_name in OS_NAMES:
        base_cell = find(base_prefix, os_name)
        other_cell = find(other_prefix, os_name)
        base, other = first_number(base_cell), first_number(other_cell)
        if base and other:
            values[os_name] = (other / base, "{:.2f}x ({} vs {})".format(
                other / base, base_cell, other_cell))
    return values


SQLITE_NOTE = ("aydb relative to SQLite, log scale. Right of 1x: aydb is faster. "
               "Left of 1x: SQLite is faster.")

# Image names are part of the README, so they do not follow the section titles.
SVG_SLUGS = [
    (r"^SUITE 1\b", "speedtest"),
    (r"^SUITE 2\b.*\b256 B\b", "ycsb-256"),
    (r"^SUITE 2\b.*\b2048 B\b", "ycsb-2048"),
    (r"^SUITE 3\b", "tpcb"),
    (r"^SUITE 4\b", "sstable"),
]
SCENARIOS_TITLE = "Application scenarios (sqlite_vs_aydb_bench)"


def sqlite_chart_specs(data):
    """Return (slug, title, rows) for each SQLite comparison chart."""
    specs = []
    order, merged = merged_tables(data, "standard_sql_bench")
    for key in order:
        table = merged[key]
        if re.search(r"ratio|speedup", table["header"][-1], re.I):
            slug = next((name for pattern, name in SVG_SLUGS
                         if re.search(pattern, key[0])), None)
            specs.append((slug, key[0], reported_ratio_rows(table)))
    order, merged = merged_tables(data, "sqlite_vs_aydb_bench")
    rows = []
    for key in order:
        label = re.sub(r"^BENCHMARK \d+ \(Phase 2\):\s*", "", key[0])
        rows.append((label, computed_ratio(merged[key], "Vanilla", "aydb")))
    specs.append(("scenarios", SCENARIOS_TITLE, rows))
    return specs


def sqlite_charts(data):
    return "\n".join(ratio_chart(title, SQLITE_NOTE, rows)
                     for _slug, title, rows in sqlite_chart_specs(data))


SVG_STYLE = """
svg { --bg: #ffffff; --fg: #1f2328; --muted: #59636e; --grid: #d1d9e0;
      --s0: #2a78d6; --s1: #eb6834; --s2: #1baf7a; }
@media (prefers-color-scheme: dark) {
  svg { --bg: #0d1117; --fg: #e6edf3; --muted: #9198a1; --grid: #3d444d;
        --s0: #3987e5; --s1: #d95926; --s2: #199e70; }
}
text { font-family: system-ui, -apple-system, "Segoe UI", Roboto, Helvetica,
       Arial, sans-serif; fill: var(--fg); }
.title { font-size: 16px; font-weight: 600; }
.note, .tick, .legend, .foot { fill: var(--muted); }
.note, .legend { font-size: 13px; }
.label { font-size: 13px; }
.tick, .foot { font-size: 11px; }
.tick { font-variant-numeric: tabular-nums; }
.s0 { fill: var(--s0); }
.s1 { fill: var(--s1); }
.s2 { fill: var(--s2); }
"""


def svg_bar(x_start, x_end, y, height, grows_right, css_class):
    """A bar with a rounded end at its data value and a square baseline."""
    width = max(x_end - x_start, 2)
    radius = min(4, width)
    if grows_right:
        path = ("M{x:.1f} {y}h{w:.1f}a{r:.1f} {r:.1f} 0 0 1 {r:.1f} {r:.1f}"
                "v{v:.1f}a{r:.1f} {r:.1f} 0 0 1 -{r:.1f} {r:.1f}h-{w:.1f}z")
    else:
        path = ("M{e:.1f} {y}h-{w:.1f}a{r:.1f} {r:.1f} 0 0 0 -{r:.1f} {r:.1f}"
                "v{v:.1f}a{r:.1f} {r:.1f} 0 0 0 {r:.1f} {r:.1f}h{w:.1f}z")
    return '<path class="{}" d="{}"/>'.format(css_class, path.format(
        x=x_start, e=x_end, y=y, w=width - radius, r=radius,
        v=max(height - 2 * radius, 0)))


def render_svg_chart(title, note, rows, footer):
    """Render a ratio chart as a standalone image with its own background."""
    width, pad, label_width = 960, 20, 340
    plot_x, plot_width = pad + label_width + 12, width - (pad + label_width + 12) - pad - 8
    bar, gap, row_pad = 10, 2, 7
    row_height = 3 * bar + 2 * gap + 2 * row_pad
    rows = [(label, values) for label, values in rows if values]
    title_lines = textwrap.wrap(title, 104)
    parts = []
    y = pad + 12
    for line in title_lines:
        parts.append('<text class="title" x="{}" y="{}">{}</text>'.format(pad, y, esc(line)))
        y += 21
    parts.append('<text class="note" x="{}" y="{}">{}</text>'.format(pad, y - 1, esc(note)))
    y += 22
    legend_x = pad
    for index, os_name in enumerate(OS_NAMES):
        parts.append('<rect class="s{}" x="{}" y="{}" width="10" height="10" rx="2"/>'.format(
            index, legend_x, y - 9))
        parts.append('<text class="legend" x="{}" y="{}">{}</text>'.format(
            legend_x + 16, y, esc(os_name)))
        legend_x += 150
    y += 14
    if not rows:
        parts.append('<text class="note" x="{}" y="{}">no result</text>'.format(pad, y + 16))
        y += 30
    else:
        values = [value for _, per_os in rows for value, _ in per_os.values()]
        position, base, ticks, tick_label = ratio_scale(values)
        x_of = lambda value: plot_x + position(value) / 100 * plot_width
        top, bottom = y, y + row_height * len(rows)
        for tick in ticks:
            parts.append(
                '<line x1="{x:.1f}" x2="{x:.1f}" y1="{a}" y2="{b}" stroke="var({c})" '
                'stroke-width="1"/>'.format(x=x_of(tick), a=top, b=bottom,
                                            c="--muted" if tick == base else "--grid"))
        for label, per_os in rows:
            lines = textwrap.wrap(label, 46)
            text_y = y + row_height / 2 + 4 - (len(lines) - 1) * 8
            for line in lines:
                parts.append('<text class="label" x="{}" y="{:.1f}">{}</text>'.format(
                    pad, text_y, esc(line)))
                text_y += 16
            for index, os_name in enumerate(OS_NAMES):
                if os_name not in per_os:
                    continue
                value = per_os[os_name][0]
                bar_y = y + row_pad + index * (bar + gap)
                start, end = sorted((x_of(base), x_of(value)))
                parts.append(svg_bar(start, end, bar_y, bar, value >= base,
                                     "s{}".format(index)))
            y += row_height
        for tick in ticks:
            anchor = ("start" if position(tick) < 0.5 else
                      "end" if position(tick) > 99.5 else "middle")
            parts.append('<text class="tick" text-anchor="{}" x="{:.1f}" y="{}">{}</text>'.format(
                anchor, x_of(tick), y + 15, esc(tick_label(tick))))
        y += 22
    y += 18
    parts.append('<text class="foot" x="{}" y="{}">{}</text>'.format(pad, y, esc(footer)))
    height = y + pad - 6
    return (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" '
        'height="{h}" role="img" aria-label="{a}"><title>{a}</title><style>{s}</style>'
        '<rect width="{w}" height="{h}" rx="6" fill="var(--bg)"/>{p}</svg>\n'
    ).format(w=width, h=height, a=esc(title), s=SVG_STYLE, p="".join(parts))


def write_svg_charts(data, out, sha):
    """Write one image per SQLite comparison chart. Every name is always written,
    so that the README never links to a missing file."""
    footer = "Commit {} · one CI run per OS on shared runners · details: results page".format(
        sha[:7] if sha else "unknown")
    specs = {slug: (title, rows) for slug, title, rows in sqlite_chart_specs(data) if slug}
    directory = out / "charts"
    directory.mkdir(exist_ok=True)
    for slug in [name for _, name in SVG_SLUGS] + ["scenarios"]:
        title, rows = specs.get(slug, (slug, []))
        (directory / (slug + ".svg")).write_text(
            render_svg_chart(title, SQLITE_NOTE, rows, footer), encoding="utf-8")


def concurrent_read_charts(data):
    """One chart per workload: reads/s at each thread count."""
    workloads = {}
    for os_name in OS_NAMES:
        text = data[os_name]["bench"]["concurrent_read_bench"]
        for _section, header, rows in (parse_tables(text) if text else []):
            if len(header) < 3 or header[1] != "threads":
                continue
            for cells in rows:
                reads = first_number(cells[2]) if len(cells) >= 3 else None
                if reads:
                    per_thread = workloads.setdefault(cells[0], {})
                    per_thread.setdefault(cells[1], {})[os_name] = (
                        reads, "{:,.0f} reads/s".format(reads))
    title = "Concurrent reads: {}"
    if not workloads:
        return '<p class="none">{}: no result</p>'.format(esc(title.format("all")))
    high = max(value for rows in workloads.values() for per_os in rows.values()
               for value, _ in per_os.values())
    scale = linear_scale(high)
    out = []
    for workload, rows in workloads.items():
        out.append(render_chart(
            title.format(workload), "Reads per second by thread count.",
            [("{} thread{}".format(t, "" if t == "1" else "s"), values)
             for t, values in rows.items()], scale))
    return "\n".join(out)


def pal_charts(data):
    """aydb OsFile against std::fs::File in pal_bench benchmark 2."""
    order, merged = merged_tables(data, "pal_bench")
    tables = [merged[key] for key in order if key[0].startswith("BENCHMARK 2")]
    note = ("aydb OsFile relative to std::fs::File, log scale. "
            "Right of 1x: OsFile is faster.")
    out = []
    if tables:
        rows = [("{} thread{}".format(label, "" if label == "1" else "s"), values)
                for label, values in reported_ratio_rows(tables[0])]
        out.append(ratio_chart("Hot-cache 4 KB reads", note, rows))
    if len(tables) > 1:
        out.append(ratio_chart(
            "4 KB reads while another thread writes and flushes", note,
            [("8 readers", computed_ratio(tables[1], "std::fs::File", "aydb"))]))
    if not out:
        out.append('<p class="none">pal_bench: no result</p>')
    return "\n".join(out)


def charts_section(data):
    return "\n".join([
        "<h2>Benchmark charts</h2>",
        '<p class="meta">Each chart shows one run per operating system. Hover '
        "or focus a row for its values. The tables and raw output below hold "
        "every number.</p>",
        "<h3>aydb compared with SQLite</h3>",
        sqlite_charts(data),
        "<h3>Read scaling</h3>",
        concurrent_read_charts(data),
        "<h3>Positional reads: aydb OsFile compared with std::fs::File</h3>",
        pal_charts(data),
    ])


def raw_outputs(data):
    out = []
    sections = [("fmt", "cargo fmt --check"), ("clippy", "Clippy"),
                ("tests", "cargo test"), ("reliability", "Reliability benchmark")]
    items = [(key, label, lambda e, k=key: e[k]) for key, label in sections]
    items += [(name, name, lambda e, n=name: e["bench"][n]) for name in BENCHES]
    for _key, label, getter in items:
        out.append("<details><summary><code>{}</code></summary>".format(esc(label)))
        for os_name in OS_NAMES:
            text = getter(data[os_name])
            if text is None:
                out.append('<p class="none">{}: no result</p>'.format(esc(os_name)))
                continue
            out.append("<details><summary>{}</summary>"
                       '<pre class="raw">{}</pre></details>'.format(
                           esc(os_name), esc(text)))
        out.append("</details>")
    return "\n".join(out)


def validate_http_url(url, label):
    """Ensure a non-empty external link URL uses http or https with a host."""
    if not url:
        return url
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(
            "invalid {} URL {!r}: expected http:// or https:// URL".format(
                label, url))
    return url


def build_results(artifacts, out, meta, repo_url):
    repo_url = validate_http_url(repo_url, "repository")
    run_url = validate_http_url(meta["run_url"], "workflow run")
    data = collect(artifacts)
    sha = meta["sha"]
    short = sha[:7] if sha else "unknown"
    commit = ('<a href="{}/commit/{}"><code>{}</code></a>'.format(
        esc(repo_url), esc(sha), esc(short)) if sha and repo_url else esc(short) if sha else "unknown")
    run = ('<a href="{}">workflow run</a>'.format(esc(run_url))
           if run_url else "unknown")
    body = [
        "<h1>Latest test and benchmark results</h1>",
        '<p class="meta">Commit: {} &middot; Generated: {} &middot; {}</p>'.format(
            commit, esc(meta["timestamp"] or "unknown"), run),
        '<div class="note"><p>These numbers come from shared GitHub-hosted '
        "runners. Other jobs share the same hosts, so results are noisy and "
        "vary between runs. They are not comparable with the table in the "
        "README, which was measured on different hardware. SQLite in these "
        "benchmarks is the system library of each operating system "
        "(winsqlite3 on Windows, the distribution package on Linux, the OS "
        "library on macOS), so SQLite versions and build options differ "
        "between columns.</p></div>",
        "<h2>Status per operating system</h2>",
    ]
    for os_name in OS_NAMES:
        body.append(os_summary_table(os_name, data[os_name]))
    body.append(charts_section(data))
    body.append("<h2>Benchmark comparison across operating systems</h2>")
    body.append(comparison_tables(data))
    body.append("<h2>Raw output</h2>")
    body.append(raw_outputs(data))
    body.append(CHART_SCRIPT)
    html_text = page("Test and benchmark results", "\n".join(body), "",
                     "results", "<style>{}</style>\n".format(CHART_CSS))
    (out / "results.html").write_text(html_text, encoding="utf-8", newline="\n")
    write_svg_charts(data, out, sha)
    return data


# --------------------------------------------------------------------------
# Per-OS SVG badges and Chromium-style CI waterfall
# --------------------------------------------------------------------------

CI_BUILDERS = [
    ("ci-test-windows", "Win Test", "test (windows-latest)"),
    ("ci-test-linux", "Linux Test", "test (ubuntu-latest)"),
    ("ci-test-macos", "macOS Test", "test (macos-latest)"),
    ("ci-formal", "Formal", "formal (Lean 4)"),
    ("ci-bench-windows", "Win Bench", "bench (windows-latest)"),
    ("ci-bench-linux", "Linux Bench", "bench (ubuntu-latest)"),
    ("ci-bench-macos", "macOS Bench", "bench (macos-latest)"),
]

TRYBOT_BUILDERS = [
    ("trybot-windows", "Win Stress", "Test on windows-latest"),
    ("trybot-linux", "Linux Stress", "Test on ubuntu-latest"),
    ("trybot-macos", "macOS Stress", "Test on macos-latest"),
    ("trybot-kani", "Kani", "Kani bounded verification on Linux"),
]

BADGE_GROUPS = [
    ("ci-windows", "CI · Windows", "bot-windows", ("ci-test-windows", "ci-bench-windows"), "windows-latest"),
    ("ci-linux", "CI · Linux", "bot-linux", ("ci-test-linux", "ci-bench-linux"), "ubuntu-latest"),
    ("ci-macos", "CI · macOS", "bot-macos", ("ci-test-macos", "ci-bench-macos"), "macos-latest"),
    ("ci-formal", "CI · Formal", "bot-formal", ("ci-formal",), None),
]

BADGE_STYLE = {
    "pass": ("passing", "#1a7f37"),
    "fail": ("failing", "#cf222e"),
    "infra": ("infra", "#8250df"),
    "running": ("running", "#0969da"),
    "cancelled": ("cancelled", "#6e7781"),
    "skipped": ("skipped", "#6e7781"),
    "none": ("no result", "#6e7781"),
}

STATE_META = {
    "pass": ("✓", "pass"),
    "fail": ("✗", "fail"),
    "infra": ("⚡", "infra"),
    "running": ("●", "running"),
    "cancelled": ("⊘", "cancelled"),
    "skipped": ("–", "skipped"),
    "none": ("–", "no result"),
}


def safe_http_url(url):
    if not url:
        return ""
    try:
        return validate_http_url(url, "link")
    except ValueError:
        return ""


def _badge_text_width(text):
    width = 0.0
    for ch in text:
        if ch in "ilI.,·|! ":
            width += 4.0
        elif ch in "MWmw@":
            width += 8.6
        else:
            width += 6.4
    return int(math.ceil(width)) + 12


def render_badge_svg(label, state):
    """Render a compact shields-style SVG status badge."""
    status_text, color = BADGE_STYLE.get(state, BADGE_STYLE["none"])
    left_w = _badge_text_width(label)
    right_w = _badge_text_width(status_text)
    total_w = left_w + right_w
    left_x = left_w / 2.0
    right_x = left_w + right_w / 2.0
    aria = "{}: {}".format(label, status_text)
    return (
        '<svg xmlns="http://www.w3.org/2000/svg" width="{tw}" height="20" '
        'viewBox="0 0 {tw} 20" role="img" aria-label="{aria}"><title>{aria}</title>'
        '<linearGradient id="s" x2="0" y2="100%">'
        '<stop offset="0" stop-color="#bbb" stop-opacity=".1"/>'
        '<stop offset="1" stop-opacity=".1"/></linearGradient>'
        '<clipPath id="r"><rect width="{tw}" height="20" rx="3" fill="#fff"/></clipPath>'
        '<g clip-path="url(#r)">'
        '<rect width="{lw}" height="20" fill="#555"/>'
        '<rect x="{lw}" width="{rw}" height="20" fill="{color}"/>'
        '<rect width="{tw}" height="20" fill="url(#s)"/></g>'
        '<g fill="#fff" text-anchor="middle" '
        'font-family="Verdana,Geneva,DejaVu Sans,sans-serif" '
        'text-rendering="geometricPrecision" font-size="11">'
        '<text aria-hidden="true" x="{lx:.1f}" y="15" fill="#010101" fill-opacity=".3">{label}</text>'
        '<text x="{lx:.1f}" y="14" fill="#fff">{label}</text>'
        '<text aria-hidden="true" x="{rx:.1f}" y="15" fill="#010101" fill-opacity=".3">{status}</text>'
        '<text x="{rx:.1f}" y="14" fill="#fff">{status}</text>'
        "</g></svg>\n"
    ).format(
        tw=total_w,
        lw=left_w,
        rw=right_w,
        color=color,
        lx=left_x,
        rx=right_x,
        aria=esc(aria),
        label=esc(label),
        status=esc(status_text),
    )


def combine_states(states):
    """Combine multiple job states for one OS badge (code fail > infra > running > pass)."""
    present = [s for s in states if s and s != "none"]
    if not present:
        return "none"
    if "fail" in present:
        return "fail"
    if "infra" in present:
        return "infra"
    if "running" in present:
        return "running"
    if "pass" in present:
        return "pass"
    if "cancelled" in present:
        return "cancelled"
    if "skipped" in present:
        return "skipped"
    return "none"


def artifact_state_for_os(entry):
    """Fallback OS badge state derived from downloaded artifacts when history JSON is absent."""
    if not entry:
        return "none"
    states = []
    test_status = entry.get("test_status")
    if test_status:
        states.append("fail" if any(code != 0 for code in test_status.values()) else "pass")
    elif entry.get("test_dir"):
        states.append("fail")
    bench_status = entry.get("status") or {}
    if bench_status:
        states.append("fail" if any(code != 0 for code, _ in bench_status.values()) else "pass")
    elif entry.get("bench_dir"):
        states.append("fail")
    return combine_states(states)


def latest_state_for_builder(runs, bot_id):
    """Return (state, run, job) for the most recent run where `bot_id` executed."""
    for run in runs:
        job = (run.get("jobs") or {}).get(bot_id)
        if job and job.get("state") not in (None, "", "none", "skipped"):
            return job["state"], run, job
    return "none", None, None


def compute_badge_states(history, artifacts_data):
    """Compute {badge_slug: state} for all README per-OS and formal badges."""
    ci_runs = (history or {}).get("ci_runs") or []
    result = {}
    for slug, _label, _anchor, bot_ids, os_name in BADGE_GROUPS:
        if ci_runs:
            latest_run = ci_runs[0]
            latest_jobs = latest_run.get("jobs") or {}
            states = []
            for bot_id in bot_ids:
                job = latest_jobs.get(bot_id)
                st = job.get("state") if job else None
                if not st or st in ("none", "skipped"):
                    st, _, _ = latest_state_for_builder(ci_runs, bot_id)
                states.append(st)
            result[slug] = combine_states(states)
        elif os_name and artifacts_data and os_name in artifacts_data:
            result[slug] = artifact_state_for_os(artifacts_data[os_name])
        else:
            result[slug] = "none"
    return result


def write_badges(out, history, artifacts_data):
    """Write standalone per-OS and Formal SVG badges to `out/badges/`."""
    states = compute_badge_states(history, artifacts_data)
    badge_dir = out / "badges"
    badge_dir.mkdir(exist_ok=True)
    for slug, label, _anchor, _bot_ids, _os_name in BADGE_GROUPS:
        state = states.get(slug, "none")
        (badge_dir / (slug + ".svg")).write_text(
            render_badge_svg(label, state), encoding="utf-8", newline="\n"
        )
    return states


def builder_streak_stats(runs, bot_id):
    """Compute latest state, consecutive streak, recent counts, and sparkline items."""
    observed = []
    for run in runs:
        job = (run.get("jobs") or {}).get(bot_id)
        if not job or job.get("state") in (None, "", "none", "skipped"):
            continue
        observed.append((run, job))
    if not observed:
        return {
            "latest_state": "none",
            "latest_run": None,
            "latest_job": None,
            "streak_state": "none",
            "streak_count": 0,
            "counts": {"pass": 0, "fail": 0, "infra": 0, "other": 0},
            "recent_non_pass": 0,
            "total": 0,
            "spark": [],
        }
    latest_run, latest_job = observed[0]
    latest_state = latest_job["state"]
    streak = 0
    for _run, job in observed:
        if job["state"] == latest_state:
            streak += 1
        else:
            break
    counts = {"pass": 0, "fail": 0, "infra": 0, "other": 0}
    for _run, job in observed:
        st = job["state"]
        if st in ("pass", "fail", "infra"):
            counts[st] += 1
        else:
            counts["other"] += 1
    recent_non_pass = sum(
        1 for _run, job in observed[:5] if job["state"] in ("fail", "infra")
    )
    # Sparkline shows oldest -> newest across up to the 10 most recent observed runs.
    spark = list(reversed(observed[:10]))
    return {
        "latest_state": latest_state,
        "latest_run": latest_run,
        "latest_job": latest_job,
        "streak_state": latest_state,
        "streak_count": streak,
        "counts": counts,
        "recent_non_pass": recent_non_pass,
        "total": len(observed),
        "spark": spark,
    }


def format_duration(seconds):
    if seconds is None:
        return ""
    seconds = max(int(seconds), 0)
    if seconds < 60:
        return "{}s".format(seconds)
    mins, rem = divmod(seconds, 60)
    if mins < 60:
        return "{}m".format(mins) if rem < 10 else "{}m{}s".format(mins, rem)
    hours, mins = divmod(mins, 60)
    return "{}h{}m".format(hours, mins)


def short_timestamp(ts):
    if not ts:
        return ""
    # "2026-12-30T09:08:48Z" -> "2026-12-30 09:08Z"
    return ts[:16].replace("T", " ") + ("Z" if ts.endswith("Z") else "")


def short_cell_sublabel(job):
    state = job.get("state") or "none"
    reason = (job.get("reason") or "").strip()
    if state == "pass":
        return format_duration(job.get("duration_s"))
    if state == "infra":
        if "not acquired" in reason.lower():
            return "no runner"
        return reason[:14] if reason else "infra"
    if state == "fail":
        return reason[:14] if reason else "fail"
    if state == "running":
        return reason[:10] if reason else "running"
    if state == "cancelled":
        return "cancel"
    return ""


def job_tooltip(full_name, run, job):
    state = job.get("state") or "none"
    lines = [
        "{} — {}".format(full_name, STATE_META.get(state, ("–", state))[1]),
        "Run #{} ({}) · {}".format(
            run.get("run_number") or "?",
            (run.get("sha") or "")[:7] or "unknown",
            short_timestamp(run.get("created_at")),
        ),
    ]
    if run.get("commit_title"):
        lines.append(run["commit_title"][:120])
    detail = job.get("detail") or job.get("reason")
    if detail and detail not in ("passed", state):
        lines.append("Detail: {}".format(detail[:200]))
    dur = format_duration(job.get("duration_s"))
    if dur:
        lines.append("Duration: {}".format(dur))
    if job.get("runner"):
        lines.append("Runner: {}".format(job["runner"]))
    return "\n".join(lines)


def render_waterfall_table(heading_id, caption, runs, builders, repo_url):
    if not runs:
        return '<p class="none">No recorded runs yet.</p>'
    parts = [
        '<div class="wf-wrap" tabindex="0" role="region" aria-labelledby="{}">'.format(
            esc(heading_id)
        ),
        '<table class="wf-table">',
        '<caption class="visually-hidden">{}</caption>'.format(esc(caption)),
        "<thead><tr>",
        '<th scope="col">Run / Commit</th>',
    ]
    for _bot_id, short_label, full_name in builders:
        parts.append('<th scope="col" title="{}">{}</th>'.format(
            esc(full_name), esc(short_label)
        ))
    parts.append("</tr></thead><tbody>")

    for run in runs:
        run_num = run.get("run_number")
        run_url = safe_http_url(run.get("url") or "")
        sha = run.get("sha") or ""
        short_sha = sha[:7] if sha else "unknown"
        commit_url = (
            "{}/commit/{}".format(repo_url, sha) if sha and repo_url else ""
        )
        run_label = "#{}".format(run_num) if run_num is not None else "run"
        run_link = (
            '<a class="wf-run-num" href="{}">{}</a>'.format(esc(run_url), esc(run_label))
            if run_url
            else '<span class="wf-run-num">{}</span>'.format(esc(run_label))
        )
        sha_link = (
            '<a href="{}"><code>{}</code></a>'.format(esc(commit_url), esc(short_sha))
            if commit_url
            else "<code>{}</code>".format(esc(short_sha))
        )
        ts = short_timestamp(run.get("created_at"))
        subj = run.get("commit_title") or ""
        jobs = run.get("jobs") or {}
        wf_fail_badge = ""
        if not jobs and run.get("conclusion") in ("failure", "startup_failure"):
            wf_fail_badge = (
                ' <span class="wf-pill wf-fail">'
                '<span aria-hidden="true">✗</span>workflow</span>'
            )
        parts.append(
            '<tr><th scope="row"><div class="wf-run-meta">{} {} '
            '<span class="wf-time">{}</span>{}</div>{}</th>'.format(
                run_link,
                sha_link,
                esc(ts),
                wf_fail_badge,
                '<span class="wf-subj" title="{0}">{0}</span>'.format(esc(subj))
                if subj
                else "",
            )
        )
        for bot_id, _short_label, full_name in builders:
            job = jobs.get(bot_id)
            if not job:
                parts.append(
                    '<td><span class="wf-cell wf-none" aria-label="{}: no result">–</span></td>'.format(
                        esc(full_name)
                    )
                )
                continue
            state = job.get("state") or "none"
            sym, state_name = STATE_META.get(state, ("–", state))
            sub = short_cell_sublabel(job)
            tip = job_tooltip(full_name, run, job)
            job_url = safe_http_url(job.get("url") or "") or run_url
            aria = "{}: {} (run #{}{})".format(
                full_name,
                state_name,
                run_num or "?",
                ", " + sub if sub else "",
            )
            inner = '<span aria-hidden="true">{}</span>{}'.format(
                esc(sym),
                '<span class="wf-sub">{}</span>'.format(esc(sub)) if sub else "",
            )
            if job_url:
                parts.append(
                    '<td><a class="wf-cell wf-{}" href="{}" data-tip="{}" aria-label="{}">{}</a></td>'.format(
                        esc(state), esc(job_url), esc(tip), esc(aria), inner
                    )
                )
            else:
                parts.append(
                    '<td><span class="wf-cell wf-{}" tabindex="0" data-tip="{}" aria-label="{}">{}</span></td>'.format(
                        esc(state), esc(tip), esc(aria), inner
                    )
                )
        parts.append("</tr>")

    parts.append("</tbody></table></div>")
    return "".join(parts)


def render_bot_health_cards(ci_runs, trybot_runs, badge_states):
    """Render summary health cards (with #bot-* anchors matching README badges)."""
    cards = ['<div class="wf-cards">']
    for slug, label, anchor, bot_ids, _os_name in BADGE_GROUPS:
        primary_bot = bot_ids[0]
        stats = builder_streak_stats(ci_runs, primary_bot)
        combined = badge_states.get(slug, "none")
        sym, state_name = STATE_META.get(combined, ("–", combined))
        badge_text = BADGE_STYLE.get(combined, BADGE_STYLE["none"])[0]
        streak_text = (
            "{} consecutive {}".format(stats["streak_count"], stats["streak_state"])
            if stats["streak_count"]
            else "no recorded runs"
        )
        counts = stats["counts"]
        counts_text = "{} pass · {} fail · {} infra ({} runs)".format(
            counts["pass"], counts["fail"], counts["infra"], stats["total"]
        )
        spark_parts = []
        for run, job in stats["spark"]:
            st = job["state"]
            s_sym, s_name = STATE_META.get(st, ("–", st))
            j_url = safe_http_url(job.get("url") or "") or safe_http_url(run.get("url") or "")
            tip = job_tooltip(label, run, job)
            aria = "{} run #{}: {}".format(label, run.get("run_number") or "?", s_name)
            if j_url:
                spark_parts.append(
                    '<a class="wf-dot wf-{}" href="{}" data-tip="{}" aria-label="{}">{}</a>'.format(
                        esc(st), esc(j_url), esc(tip), esc(aria), esc(s_sym)
                    )
                )
            else:
                spark_parts.append(
                    '<span class="wf-dot wf-{}" tabindex="0" data-tip="{}" aria-label="{}">{}</span>'.format(
                        esc(st), esc(tip), esc(aria), esc(s_sym)
                    )
                )
        streak_cls = (
            "bad" if stats["streak_state"] == "fail"
            else "infra" if stats["streak_state"] == "infra"
            else "ok" if stats["streak_state"] == "pass"
            else "meta"
        )
        cards.append(
            '<section class="wf-card" id="{}">'
            '<div class="wf-card-head"><h3>{}</h3>'
            '<span class="wf-pill wf-{}"><span aria-hidden="true">{}</span>{}</span></div>'
            '<div class="wf-streak {}">{}</div>'
            '<div class="wf-counts">{}</div>'
            '<div class="wf-spark" aria-label="Recent runs (oldest to newest)">{}</div>'
            "</section>".format(
                esc(anchor),
                esc(label),
                esc(combined),
                esc(sym),
                esc(badge_text),
                streak_cls,
                esc(streak_text),
                esc(counts_text),
                "".join(spark_parts) if spark_parts else '<span class="none">no history</span>',
            )
        )

    # Also summarize Trybot health across all trybot builders.
    if trybot_runs:
        tb_states = [
            builder_streak_stats(trybot_runs, bid)["latest_state"]
            for bid, _, _ in TRYBOT_BUILDERS
        ]
        tb_combined = combine_states(tb_states)
        sym, _ = STATE_META.get(tb_combined, ("–", tb_combined))
        badge_text = BADGE_STYLE.get(tb_combined, BADGE_STYLE["none"])[0]
        kani_stats = builder_streak_stats(trybot_runs, "trybot-kani")
        cards.append(
            '<section class="wf-card" id="bot-trybot">'
            '<div class="wf-card-head"><h3>Trybot · Weekly</h3>'
            '<span class="wf-pill wf-{}"><span aria-hidden="true">{}</span>{}</span></div>'
            '<div class="wf-streak meta">{} recorded runs</div>'
            '<div class="wf-counts">Kani: {} ({} streak)</div>'
            '<div class="wf-counts"><a href="#wf-trybot-heading">Jump to Trybot grid</a></div>'
            "</section>".format(
                esc(tb_combined),
                esc(sym),
                esc(badge_text),
                len(trybot_runs),
                esc(kani_stats["latest_state"]),
                kani_stats["streak_count"],
            )
        )
    cards.append("</div>")
    return "".join(cards)


def render_triage_box(ci_runs, trybot_runs):
    """Highlight builders currently failing, hitting infra issues, or flaky in recent runs."""
    items = []
    has_code_fail = False
    for label_prefix, runs, builders in (
        ("CI", ci_runs, CI_BUILDERS),
        ("Trybot", trybot_runs, TRYBOT_BUILDERS),
    ):
        for bot_id, _short, full_name in builders:
            stats = builder_streak_stats(runs, bot_id)
            st = stats["latest_state"]
            if st in ("fail", "infra") or stats["recent_non_pass"] >= 2:
                if st == "fail":
                    has_code_fail = True
                run = stats["latest_run"]
                job = stats["latest_job"]
                sym, st_label = STATE_META.get(st, ("–", st))
                detail = (job.get("detail") or job.get("reason") or "") if job else ""
                url = safe_http_url((job or {}).get("url") or (run or {}).get("url") or "")
                streak_note = (
                    "{} consecutive {}".format(stats["streak_count"], st_label)
                    if st in ("fail", "infra")
                    else "{}/5 recent non-pass".format(stats["recent_non_pass"])
                )
                link = (
                    '<a href="{}">{} · {}</a>'.format(
                        esc(url), esc(label_prefix), esc(full_name)
                    )
                    if url
                    else "{} · {}".format(esc(label_prefix), esc(full_name))
                )
                items.append(
                    '<li><span class="wf-pill wf-{}"><span aria-hidden="true">{}</span>{}</span> '
                    "{} — <strong>{}</strong>{}</li>".format(
                        esc(st),
                        esc(sym),
                        esc(st_label.upper()),
                        link,
                        esc(streak_note),
                        " ({})".format(esc(detail[:140])) if detail else "",
                    )
                )
    if not items:
        return (
            '<div class="wf-triage all-ok">'
            "<strong>All tracked builders are healthy</strong> — no active code or "
            "infrastructure failures.</div>"
        )
    cls = "wf-triage has-fail" if has_code_fail else "wf-triage"
    return (
        '<div class="{}"><strong>Needs attention (active or repeated failures)</strong>'
        "<ul>{}</ul></div>".format(cls, "".join(items))
    )


def build_waterfall(out, history, artifacts_data, meta, repo_url):
    """Build `waterfall.html`, `ci-history.json`, and `badges/*.svg`."""
    repo_url = validate_http_url(repo_url, "repository")
    badge_states = write_badges(out, history, artifacts_data)
    if history is not None:
        (out / "ci-history.json").write_text(
            json.dumps(history, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
            newline="\n",
        )
    ci_runs = (history or {}).get("ci_runs") or []
    trybot_runs = (history or {}).get("trybot_runs") or []
    sha = meta.get("sha") or ""
    short = sha[:7] if sha else "unknown"
    commit = (
        '<a href="{}/commit/{}"><code>{}</code></a>'.format(
            esc(repo_url), esc(sha), esc(short)
        )
        if sha and repo_url
        else esc(short)
    )
    ts = (history or {}).get("generated_at") or meta.get("timestamp") or "unknown"
    legend = (
        '<div class="wf-legend" aria-label="Status legend">'
        '<span class="wf-pill wf-pass"><span aria-hidden="true">✓</span>Pass</span>'
        '<span class="wf-pill wf-fail"><span aria-hidden="true">✗</span>Code / Test Failure</span>'
        '<span class="wf-pill wf-infra"><span aria-hidden="true">⚡</span>Infra Failure (runner / setup)</span>'
        '<span class="wf-pill wf-running"><span aria-hidden="true">●</span>Running</span>'
        '<span class="wf-pill wf-cancelled"><span aria-hidden="true">⊘</span>Cancelled</span>'
        '<span class="wf-pill wf-none"><span aria-hidden="true">–</span>Skipped / No data</span>'
        "</div>"
    )
    body = [
        "<h1>CI Bot Waterfall</h1>",
        '<p class="meta">Latest commit: {} &middot; Updated: {} &middot; '
        'Tracked: {} CI runs, {} Trybot runs &middot; '
        '<a href="results.html">Latest detailed results</a>{}</p>'.format(
            commit,
            esc(ts),
            len(ci_runs),
            len(trybot_runs),
            ' &middot; <a href="ci-history.json">JSON history</a>'
            if history is not None
            else "",
        ),
        legend,
    ]
    if not ci_runs and not trybot_runs:
        body.append(
            '<div class="note"><p>No CI workflow history was supplied to this site build. '
            "Run <code>tools/collect_ci_history.py</code> and pass <code>--history</code> "
            "to populate the time-series waterfall.</p></div>"
        )
    else:
        body.append(render_triage_box(ci_runs, trybot_runs))
        body.append("<h2>Current bot health</h2>")
        body.append(render_bot_health_cards(ci_runs, trybot_runs, badge_states))
        body.append('<h2 id="wf-ci-heading">Main CI waterfall (<code>ci.yml</code>)</h2>')
        body.append(
            '<p class="meta">Newest builds at top. Hover or focus any tile for details; '
            "click to open the exact GitHub Actions job log. Purple tiles isolate runner "
            "capacity or provisioning failures from red code/test regressions.</p>"
        )
        body.append(
            render_waterfall_table(
                "wf-ci-heading",
                "Main CI waterfall across Windows, Linux, macOS, and Lean 4 formal verification",
                ci_runs,
                CI_BUILDERS,
                repo_url,
            )
        )
        body.append(
            '<h2 id="wf-trybot-heading">Weekly Trybot &amp; Kani waterfall (<code>trybot.yml</code>)</h2>'
        )
        body.append(
            render_waterfall_table(
                "wf-trybot-heading",
                "Weekly Trybot stress tests and Kani bounded verification waterfall",
                trybot_runs,
                TRYBOT_BUILDERS,
                repo_url,
            )
        )

    body.append(CHART_SCRIPT)
    html_text = page(
        "CI Bot Waterfall",
        "\n".join(body),
        "",
        "waterfall",
        "<style>{}</style>\n".format(WATERFALL_CSS),
    )
    (out / "waterfall.html").write_text(html_text, encoding="utf-8", newline="\n")
    return badge_states


# --------------------------------------------------------------------------
# Entry point
# --------------------------------------------------------------------------

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--artifacts", required=True, type=Path,
                        help="directory holding the downloaded CI artifacts")
    parser.add_argument("--repo", required=True, type=Path,
                        help="repository root (README.md and docs/)")
    parser.add_argument("--out", required=True, type=Path,
                        help="output directory (recreated)")
    parser.add_argument("--history", default=None, type=Path,
                        help="optional ci-history.json produced by collect_ci_history.py")
    parser.add_argument("--sha", default="", help="commit SHA")
    parser.add_argument("--run-url", default="", help="workflow run URL")
    parser.add_argument("--timestamp", default="", help="build timestamp")
    parser.add_argument("--repo-url",
                        default="https://github.com/toyoshim-i/aydb",
                        help="repository URL used for source links")
    parser.add_argument("--branch", default="main",
                        help="branch used in GitHub blob URLs")
    args = parser.parse_args(argv)

    repo_root = args.repo.resolve()
    artifacts = args.artifacts.resolve()
    out = args.out.resolve()
    cwd = Path.cwd().resolve()
    if (out == out.parent
            or out == cwd
            or out in cwd.parents
            or out == repo_root
            or out in repo_root.parents
            or out == artifacts
            or out in artifacts.parents):
        raise SystemExit(
            "refusing to remove protected or ancestor output directory: {}".format(
                out))
    repo_url = validate_http_url(args.repo_url.rstrip("/"), "--repo-url")
    validate_http_url(args.run_url, "--run-url")
    history = None
    if args.history is not None and args.history.is_file():
        history = json.loads(args.history.read_text(encoding="utf-8"))
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)

    build_markdown_pages(repo_root, out, repo_url, args.branch)
    meta = {"sha": args.sha, "run_url": args.run_url,
            "timestamp": args.timestamp}
    artifacts_data = build_results(artifacts, out, meta, repo_url)
    build_waterfall(out, history, artifacts_data, meta, repo_url)
    (out / ".nojekyll").write_text("", encoding="utf-8")
    print("site written to {}".format(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
