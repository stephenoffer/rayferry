"""Draw the charts in README.md and docs/benchmarks.md from their tables, so they cannot disagree.

A chart is asked for by a comment above a table whose columns include Tool, How and Seconds:

    <!-- chart NAME: TITLE | SUBTITLE -->

It is written to assets/bench-NAME-light.svg and -dark.svg: one bar per row with a time,
Rayferry's in color, and any bar striped where the Missing column says the copy was not complete.
A table with a "Times faster" column instead gets one bar per row, as long as that number, named
by the row's first column.

    python benchmarks/charts.py
"""

from __future__ import annotations

import re
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CHART = re.compile(r"<!-- chart ([\w-]+): (.+?) \| (.+?) -->(.*?)((?:^\|[^\n]*\n)+)", re.S | re.M)
THEMES = {  # text, quieter text, Rayferry, the others, baseline
    "light": ("#1B1F2A", "#5B6473", "#FF5C1A", "#8A93A3", "#C9CED6"),
    "dark": ("#F2F4F7", "#9AA3B2", "#FF6F33", "#6B7482", "#3A414D"),
}
WIDTH, LEFT, RIGHT, TOP, ROW, BAR = 800, 330, 64, 78, 46, 18


def rows(table: str) -> list[dict[str, str]]:
    cells = [[c.strip().replace("**", "").replace("`", "") for c in line.strip("| \n").split("|")]
             for line in table.splitlines()]
    return [dict(zip(cells[0], row, strict=False)) for row in cells[2:]]


def bar(x: float, y: float, width: float, fill: str) -> str:
    """Square where it starts, rounded where it ends."""
    r = min(4.0, width)
    return (f'<path fill="{fill}" d="M{x} {y}h{width - r:.1f}a{r} {r} 0 0 1 {r} {r}v{BAR - 2 * r}'
            f'a{r} {r} 0 0 1 -{r} {r}h-{width - r:.1f}z"/>')


def draw(title: str, subtitle: str, table: str, theme: str) -> str:
    ink, quiet, ours, others, line = THEMES[theme]
    timed = [(r, float(m[0].replace(",", ""))) for r in rows(table)
             if (m := re.match(r"[\d,.]+", r["Seconds"]))]
    timed.sort(key=lambda t: t[1])
    scale = (WIDTH - LEFT - RIGHT) / max(s for _, s in timed)
    height = TOP + ROW * len(timed) + 8
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="-4 0 {WIDTH + 4} {height}" '
           f'font-family="system-ui,-apple-system,Segoe UI,Helvetica,Arial,sans-serif" role="img">',
           f"<title>{escape(title)}</title>",
           "<defs>", *(f'<pattern id="part{fill[1:]}" width="6" height="6" '
                       'patternUnits="userSpaceOnUse" patternTransform="rotate(45)">'
                       f'<rect width="3" height="6" fill="{fill}"/></pattern>'
                       for fill in (ours, others)), "</defs>",
           f'<text x="0" y="22" font-size="19" font-weight="600" fill="{ink}">'
           f"{escape(title)}</text>",
           f'<text x="0" y="46" font-size="14" fill="{quiet}">{escape(subtitle)}</text>']
    for i, (row, seconds) in enumerate(timed):
        y = TOP + ROW * i
        mine, missing = row["Tool"].startswith("Rayferry"), row.get("Missing", "none")
        partial = missing not in ("none", "")
        note = row["How"] + (f"; missed {missing}" if partial else "")
        width, fill = max(seconds * scale, 3), ours if mine else others
        out += [f'<text x="{LEFT - 14}" y="{y + 9}" font-size="14" text-anchor="end" fill="{ink}" '
                f'font-weight="{600 if mine else 400}">{escape(row["Tool"])}</text>',
                f'<text x="{LEFT - 14}" y="{y + 26}" font-size="12" text-anchor="end" '
                f'fill="{quiet}">{escape(note)}</text>',
                bar(LEFT, y + 3, width, f"url(#part{fill[1:]})" if partial else fill),
                f'<text x="{LEFT + width + 8:.1f}" y="{y + 17}" font-size="14" fill="{ink}" '
                f'font-weight="{600 if mine else 400}">{seconds:,g} s</text>']
    out += [f'<path stroke="{line}" d="M{LEFT - .5} {TOP - 4}V{height - 8}"/>', "</svg>"]
    return "\n".join(out) + "\n"


def draw_faster(title: str, subtitle: str, table: str, theme: str) -> str:
    """One bar per race, named by its first column: how many times as fast as the fastest other
    tool, with both times."""
    ink, quiet, ours, _, line = THEMES[theme]
    races = sorted(rows(table), key=lambda r: -float(r["Times faster"]))
    scale = (WIDTH - LEFT - RIGHT) / max(float(r["Times faster"]) for r in races)
    height = TOP + ROW * len(races) + 8
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="-4 0 {WIDTH + 4} {height}" '
           f'font-family="system-ui,-apple-system,Segoe UI,Helvetica,Arial,sans-serif" role="img">',
           f"<title>{escape(title)}</title>",
           f'<text x="0" y="22" font-size="19" font-weight="600" fill="{ink}">'
           f"{escape(title)}</text>",
           f'<text x="0" y="46" font-size="14" fill="{quiet}">{escape(subtitle)}</text>']
    for i, race in enumerate(races):
        y, times = TOP + ROW * i, float(race["Times faster"])
        note = f'{race["Rayferry"]} vs {race["Fastest other tool"]}, {race["Their time"]}'
        width = max(times * scale, 3)
        out += [f'<text x="{LEFT - 14}" y="{y + 9}" font-size="14" text-anchor="end" '
                f'fill="{ink}" font-weight="600">{escape(next(iter(race.values())))}</text>',
                f'<text x="{LEFT - 14}" y="{y + 26}" font-size="12" text-anchor="end" '
                f'fill="{quiet}">{escape(note)}</text>',
                bar(LEFT, y + 3, width, ours),
                f'<text x="{LEFT + width + 8:.1f}" y="{y + 17}" font-size="14" fill="{ink}" '
                f'font-weight="600">{times:g}x</text>']
    out += [f'<path stroke="{line}" d="M{LEFT - .5} {TOP - 4}V{height - 8}"/>', "</svg>"]
    return "\n".join(out) + "\n"


def main() -> None:
    pages = "".join((ROOT / page).read_text() for page in ("README.md", "docs/benchmarks.md"))
    for name, title, subtitle, _, table in CHART.findall(pages):
        for theme in THEMES:
            path = ROOT / f"assets/bench-{name}-{theme}.svg"
            kind = draw_faster if "Times faster" in rows(table)[0] else draw
            path.write_text(kind(title, subtitle, table, theme))
            print(path.relative_to(ROOT))


if __name__ == "__main__":
    main()
