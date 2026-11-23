#!/usr/bin/env python3
"""Site gate: the project site in `site/` must agree with docs/PLAN.md.

The site's roadmap is hand-written HTML (there is no build step), so it can
drift from the plan. This script fails CI when it does. It checks:

1. Roadmap: the elements with a `data-milestone` attribute in
   site/index.html list exactly the `## Mx — Title` milestones of
   docs/PLAN.md, in order, with the same titles. A heading ending in a check
   mark is done; the first milestone that is not done is "next"; the rest are
   "planned". Each milestone's `data-status` and its visible
   `data-status-label` text ("Done", "Next", "Planned") must match.
2. Status line: the element with `data-status-line` must say
   "<last done milestone> complete" (for example "M0 complete").
3. vercel.json: valid JSON, Git-triggered deploys disabled, and a
   Content-Security-Policy header present.
4. CSP-safe markup: no inline <script> or <style> blocks, `style="..."`
   attributes or `on*=` event handlers in any site/*.html file (the CSP in
   vercel.json would block them).

When a milestone completes, update site/index.html: move `data-status="done"`
(label "Done") to it, mark the following one "next", and update the status
line. Then run this script.

Usage:
    python scripts/check_site.py

Exit code 0 if everything matches, 1 otherwise. Standard library only.
"""

from __future__ import annotations

import json
import pathlib
import re
import sys
from html.parser import HTMLParser

ROOT = pathlib.Path(__file__).resolve().parent.parent
PLAN = ROOT / "docs" / "PLAN.md"
SITE = ROOT / "site"
INDEX = SITE / "index.html"
VERCEL_JSON = SITE / "vercel.json"

DONE_MARK = "✅"  # the check mark PLAN.md puts after a finished milestone
HEADING = re.compile(r"^## (M\d+) — (.+?)\s*$")
LABELS = {"done": "Done", "next": "Next", "planned": "Planned"}
VOID = {
    "area", "base", "br", "col", "embed", "hr", "img", "input", "link",
    "meta", "source", "track", "wbr",
}


def plan_milestones() -> list[tuple[str, str, bool]]:
    """(id, title, done) for every `## Mx — Title` heading in PLAN.md."""
    out = []
    for line in PLAN.read_text(encoding="utf-8").splitlines():
        m = HEADING.match(line)
        if not m:
            continue
        mid, title = m.group(1), m.group(2)
        done = title.endswith(DONE_MARK)
        if done:
            title = title[: -len(DONE_MARK)].rstrip()
        out.append((mid, title, done))
    return out


def expected_statuses(plan: list[tuple[str, str, bool]]) -> list[str]:
    statuses = []
    next_given = False
    for _, _, done in plan:
        if done:
            statuses.append("done")
        elif not next_given:
            statuses.append("next")
            next_given = True
        else:
            statuses.append("planned")
    return statuses


class SiteParser(HTMLParser):
    """Collects roadmap entries, the status line and CSP problems."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.milestones: list[dict[str, str | None]] = []
        self.status_lines: list[str] = []
        self.problems: list[str] = []
        self._depth = 0
        # Active text capture: (kind, depth at which it closes, parts).
        self._capture: tuple[str, int, list[str]] | None = None

    def _open(self, tag: str, attrs: list[tuple[str, str | None]], closes: bool) -> None:
        names = {k for k, _ in attrs}
        values = dict(attrs)
        line = self.getpos()[0]
        if tag in ("script", "style"):
            self.problems.append(f"line {line}: inline <{tag}> (blocked by the CSP)")
        if "style" in names:
            self.problems.append(f"line {line}: style attribute on <{tag}> (blocked by the CSP)")
        for name in names:
            if name.startswith("on"):
                self.problems.append(f"line {line}: event handler {name}= on <{tag}> (blocked by the CSP)")
        if "data-milestone" in names:
            self.milestones.append(
                {"id": values["data-milestone"], "status": values.get("data-status"),
                 "title": None, "label": None, "line": str(line)}
            )
        if closes:
            return
        self._depth += 1
        kind = None
        if "data-title" in names:
            kind = "title"
        elif "data-status-label" in names:
            kind = "label"
        elif "data-status-line" in names:
            kind = "status-line"
        if kind is not None:
            if self._capture is not None:
                self.problems.append(f"line {line}: nested data-* text markers")
            self._capture = (kind, self._depth, [])

    def handle_starttag(self, tag, attrs):  # noqa: ANN001 (HTMLParser API)
        self._open(tag, attrs, closes=tag in VOID)

    def handle_startendtag(self, tag, attrs):  # noqa: ANN001
        self._open(tag, attrs, closes=True)

    def handle_endtag(self, tag):  # noqa: ANN001
        if tag in VOID:
            return
        if self._capture is not None and self._capture[1] == self._depth:
            kind, _, parts = self._capture
            text = " ".join("".join(parts).split())
            if kind == "status-line":
                self.status_lines.append(text)
            elif not self.milestones:
                self.problems.append(f"data-{kind} outside a milestone: {text!r}")
            else:
                self.milestones[-1][kind] = text
            self._capture = None
        self._depth -= 1

    def handle_data(self, data):  # noqa: ANN001
        if self._capture is not None:
            self._capture[2].append(data)


def check_roadmap(errors: list[str]) -> None:
    plan = plan_milestones()
    if not plan:
        errors.append(f"{PLAN.relative_to(ROOT)}: found no '## Mx — Title' headings")
        return

    parser = SiteParser()
    parser.feed(INDEX.read_text(encoding="utf-8"))
    parser.close()
    errors.extend(f"{INDEX.relative_to(ROOT)}: {p}" for p in parser.problems)
    site = parser.milestones
    if not site:
        errors.append(f"{INDEX.relative_to(ROOT)}: found no data-milestone elements")
        return

    plan_ids = [mid for mid, _, _ in plan]
    site_ids = [m["id"] for m in site]
    if plan_ids != site_ids:
        errors.append(
            "roadmap milestones differ from PLAN.md\n"
            f"    PLAN.md: {' '.join(plan_ids)}\n"
            f"    site:    {' '.join(str(i) for i in site_ids)}"
        )
        return

    for (mid, title, _), status, entry in zip(plan, expected_statuses(plan), site):
        where = f"{INDEX.relative_to(ROOT)} line {entry['line']} ({mid})"
        if entry["title"] != title:
            errors.append(f"{where}: title {entry['title']!r}, PLAN.md says {title!r}")
        if entry["status"] != status:
            errors.append(f"{where}: data-status={entry['status']!r}, PLAN.md implies {status!r}")
        if entry["label"] != LABELS[status]:
            errors.append(f"{where}: status label {entry['label']!r}, expected {LABELS[status]!r}")

    done_prefix = []
    for mid, _, done in plan:
        if not done:
            break
        done_prefix.append(mid)
    if len(parser.status_lines) != 1:
        errors.append(f"{INDEX.relative_to(ROOT)}: expected exactly one data-status-line element, "
                      f"found {len(parser.status_lines)}")
    elif done_prefix:
        wanted = f"{done_prefix[-1]} complete"
        if wanted not in parser.status_lines[0]:
            errors.append(f"{INDEX.relative_to(ROOT)}: status line {parser.status_lines[0]!r} "
                          f"should say {wanted!r}")


def check_other_pages(errors: list[str]) -> None:
    for page in sorted(SITE.glob("*.html")):
        if page == INDEX:
            continue
        parser = SiteParser()
        parser.feed(page.read_text(encoding="utf-8"))
        parser.close()
        errors.extend(f"{page.relative_to(ROOT)}: {p}" for p in parser.problems)


def check_vercel_json(errors: list[str]) -> None:
    name = VERCEL_JSON.relative_to(ROOT)
    try:
        config = json.loads(VERCEL_JSON.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        errors.append(f"{name}: {exc}")
        return
    if config.get("git", {}).get("deploymentEnabled") is not False:
        errors.append(f'{name}: "git": {{"deploymentEnabled": false}} is required '
                      "(only GitHub Actions deploys)")
    keys = {
        h.get("key", "").lower()
        for rule in config.get("headers", [])
        for h in rule.get("headers", [])
    }
    if "content-security-policy" not in keys:
        errors.append(f"{name}: no Content-Security-Policy header")


def main() -> int:
    errors: list[str] = []
    check_roadmap(errors)
    check_other_pages(errors)
    check_vercel_json(errors)
    if errors:
        print("site check FAILED:")
        for e in errors:
            print(f"  - {e}")
        print("Update site/index.html to match docs/PLAN.md (see the docstring of "
              "scripts/check_site.py).")
        return 1
    print(f"site check ok: {len(plan_milestones())} milestones match docs/PLAN.md")
    return 0


if __name__ == "__main__":
    sys.exit(main())
