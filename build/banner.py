#!/usr/bin/env python3
"""Generates the README banner from figlet output.

Renders the words below with figlet in the font DOS Rebel and turns
every block character into a rectangle, so the SVG needs no font. Solid
blocks are filled, shade blocks are hatched like on a terminal. Each word
is split into parts with their own colors. Writes a light and a dark
variant, the README picks one by prefers-color-scheme.

Usage: build/banner.py <path/to/DOS Rebel.flf> [output dir]

The font has to be the UTF-8 variant (block characters U+2588/U+2591),
the CP437 one (dosrebel.flf) yields garbage.
"""

import subprocess
import sys
from pathlib import Path

CELL_WIDTH = 8
CELL_HEIGHT = 16
WORD_GAP = 3

SOLID = "█"
SHADE = "░"

TITLE = "UCanAccess"

# words, each a list of (part, light color, dark color)
WORDS = [
    [("UCan", "#e37d34", "#f0a35e"), ("Access", "#1a96c2", "#4cc3ec")],
]


def figlet(font, text):
    """Returns the figlet lines of text, without trailing blank lines."""
    out = subprocess.run(["figlet", "-w", "400", "-d", str(font.parent), "-f", font.stem, text],
                         capture_output=True, text=True, check=True).stdout
    lines = [line.rstrip() for line in out.split("\n")]
    while lines and not lines[-1]:
        lines.pop()
    return lines


def width(lines):
    """Returns the width of figlet lines in columns."""
    return max(map(len, lines))


def path_data(lines, char, start_col, end_col, offset):
    """Returns SVG path data covering every horizontal run of char between the columns."""
    parts = []
    for y, line in enumerate(lines):
        end = min(len(line), end_col)
        x = start_col
        while x < end:
            if line[x] != char:
                x += 1
                continue
            start = x
            while x < end and line[x] == char:
                x += 1
            run = (x - start) * CELL_WIDTH
            parts.append(f"M{(offset + start) * CELL_WIDTH} {y * CELL_HEIGHT}"
                         f"h{run}v{CELL_HEIGHT}h-{run}z")
    return "".join(parts)


def segments(font):
    """Returns (lines, start column, end column, offset, light color, dark color) per word part."""
    result = []
    offset = 0
    for word in WORDS:
        lines = figlet(font, "".join(part for part, _, _ in word))
        start = 0
        prefix = ""
        for i, (part, light, dark) in enumerate(word):
            prefix += part
            end = width(figlet(font, prefix)) if i < len(word) - 1 else width(lines)
            result.append((lines, start, end, offset, light, dark))
            start = end
        offset += width(lines) + WORD_GAP
    return result


def svg(segs, dark):
    """Returns the banner SVG in the light or dark colors."""
    cols = max(offset + end for _, _, end, offset, _, _ in segs)
    rows = max(len(lines) for lines, _, _, _, _, _ in segs)
    hatch = "M0 0h2v2H0zM2 2h2v2H2z"
    colors = [d if dark else l for _, _, _, _, l, d in segs]
    patterns = "\n".join(f'<pattern id="h{i}" width="4" height="4" patternUnits="userSpaceOnUse">'
                         f'<path fill="{c}" d="{hatch}"/></pattern>' for i, c in enumerate(colors))
    shade = "\n".join(f'<path fill="url(#h{i})" d="{path_data(lines, SHADE, a, b, o)}"/>'
                      for i, (lines, a, b, o, _, _) in enumerate(segs))
    solid = "\n".join(f'<path fill="{colors[i]}" d="{path_data(lines, SOLID, a, b, o)}"/>'
                      for i, (lines, a, b, o, _, _) in enumerate(segs))
    w = cols * CELL_WIDTH
    h = rows * CELL_HEIGHT
    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" shape-rendering="crispEdges" role="img" aria-label="{TITLE}">
<title>{TITLE}</title>
<defs>
{patterns}
</defs>
{shade}
{solid}
</svg>
'''


def main():
    """Writes banner.svg and banner-dark.svg."""
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__)
    font = Path(sys.argv[1])
    out_dir = Path(sys.argv[2] if len(sys.argv) == 3 else ".github/banner")
    out_dir.mkdir(parents=True, exist_ok=True)
    segs = segments(font)
    (out_dir / "banner.svg").write_text(svg(segs, False), encoding="utf-8")
    (out_dir / "banner-dark.svg").write_text(svg(segs, True), encoding="utf-8")


if __name__ == "__main__":
    main()
