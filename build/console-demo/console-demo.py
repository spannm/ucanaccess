#!/usr/bin/env python3
"""Generates the animated console demo for the README.

Plays a recorded console session as an SVG with CSS animation: commands
are typed, results appear line by line, the window scrolls, then the
session fades out and starts again. No script, no font files. Writes a
light and a dark variant, the README picks one by prefers-color-scheme.

The output is real. To record it again, e.g. for a new version:

  1. java -cp ucanaccess-<version>-uber.jar build/console-demo/CreateDemo.java /abs/path/Bugs.accdb
  2. build/console-demo/console-demo.py input \\
       | java -jar ucanaccess-<version>-uber.jar /abs/path/Bugs.accdb 2>/dev/null \\
       > build/console-demo/session.txt
  3. build/console-demo/console-demo.py render build/console-demo/session.txt <version> .github/demo

With piped input the console does not echo the commands, so the prompt
lines of the session are completed with COMMANDS below. Version and
paths are replaced, so a snapshot build can record the session.
"""

import html
import sys
from pathlib import Path

# typed at the UCanAccess> prompts, one list of input lines per command
COMMANDS = [
    ["tables;"],
    ["SELECT c.Name, c.City, Count(*) AS Bugs, Count(*) - Count(b.Fixed) AS OpenBugs,",
     "  IIf(Count(*) - Count(b.Fixed) > 2, \"on fire\", \"fine\") AS Status",
     "  FROM Companies c INNER JOIN Bugs b ON c.CompanyID = b.CompanyID",
     "  GROUP BY c.Name, c.City ORDER BY Count(*) - Count(b.Fixed) DESC;"],
    ["SELECT TOP 1 Title, Format(Reported, \"mmmm d, yyyy\") AS Since,",
     "  DateDiff(\"d\", Reported, Date()) AS DaysOpen FROM Bugs WHERE Fixed IS NULL ORDER BY Reported;"],
    ["export -t Bugs bugs.csv;"],
    ["quit"],
]
DATABASE = "Bugs.accdb"
DATA_DIR = "/home/me/data"

COLS = 96            # terminal width in characters, longer lines wrap
ROWS = 22            # visible lines
CHAR_WIDTH = 8.4     # 0.6em at 14px, enforced with textLength
LINE_HEIGHT = 18
FONT_SIZE = 14
PAD_X = 20
PAD_TOP = 16
BAR = 34             # title bar height

TYPE_MS = 45         # per typed character
LINE_MS = 35         # per output line
PAUSE_BEFORE_TYPE = 700
PAUSE_AFTER_ENTER = 350
HOLD_END = 3500
FADE = 600
EPS = 0.01           # percent between two keyframes of a jump

BOX = set("│┌┐└┘├┤┬┴┼─╞╪╡═")

# colors match the banner (orange and blue)
THEMES = {
    "light": dict(win="#f6f8fa", bar="#eaeef2", border="#d0d7de", fg="#1f2328",
                  dim="#6e7781", prompt="#1a7fa8", accent="#c4621c", dots="#d0d7de"),
    "dark": dict(win="#161b22", bar="#21262d", border="#30363d", fg="#e6edf3",
                 dim="#7d8590", prompt="#4fb3dc", accent="#ef8f4a", dots="#484f58"),
}

SHELL_PROMPT = "$ "
CONSOLE_PROMPT = "UCanAccess> "
CSV_CREATED = "Created CSV file: "
ARIA = "Animated UCanAccess console session: listing tables, running Access SQL and exporting CSV"


def replace_details(line, version):
    """Replaces version and local paths of a session line."""
    if line.startswith("UCanAccess ") and not line.startswith(CONSOLE_PROMPT):
        return f"UCanAccess {version}"
    if line.startswith("Connected to "):
        return f"Connected to {DATA_DIR}/{DATABASE}{line[line.index(' (Access'):]}"
    if line.startswith(CSV_CREATED):
        return f"{CSV_CREATED}{DATA_DIR}/{Path(line[len(CSV_CREATED):]).name}"
    return line


def build_events(session_lines, version):
    """Turns the recorded session into a list of (kind, prefix, text) events, kind is type or out."""
    events = [("type", SHELL_PROMPT, f"java -jar ucanaccess-{version}-uber.jar {DATABASE}")]
    commands = iter(COMMANDS)
    for line in session_lines:
        line = replace_details(line, version)
        if line.startswith(CONSOLE_PROMPT):
            typed = next(commands)
            events.append(("type", CONSOLE_PROMPT, typed[0]))
            events.extend(("type", "", more) for more in typed[1:])
            rest = replace_details(line[len(CONSOLE_PROMPT):], version)
            if rest:
                events.append(("out", "", rest))
            elif typed[0] != "quit":
                # Enter ends the input line, then the console prints an empty line before a result
                events.append(("out", "", ""))
            continue
        while len(line) > COLS:
            events.append(("out", "", line[:COLS]))
            line = line[COLS:]
        events.append(("out", "", line))
    events.append(("type", SHELL_PROMPT, ""))
    return events


def schedule(events):
    """Assigns line numbers and times in ms to the events, returns them and the total duration."""
    t = 600
    timed = []
    for line, (kind, prefix, text) in enumerate(events):
        if kind == "type":
            start = t + (PAUSE_BEFORE_TYPE if prefix else 120)
            end = start + len(text) * TYPE_MS
            timed.append(dict(kind=kind, prefix=prefix, text=text, line=line, show=t, start=start, end=end))
            t = end + (PAUSE_AFTER_ENTER if text else 0)
        else:
            timed.append(dict(kind=kind, prefix=prefix, text=text, line=line, show=t))
            t += LINE_MS
    return timed, t + HOLD_END


def esc(s):
    """Escapes text for XML."""
    return html.escape(s, quote=False)


def split_box(text):
    """Splits a line into runs of box drawing and other characters."""
    parts, cur, box = [], "", None
    for ch in text:
        b = ch in BOX
        if box is not None and b != box:
            parts.append(cur)
            cur = ""
        cur += ch
        box = b
    if cur:
        parts.append(cur)
    return parts


def colorize(text, theme, header):
    """Returns the tspans of an output line: box drawing dim, header cells and version accented, row count dim."""
    stripped = text.strip()
    if stripped.startswith("(") and stripped.endswith(("rows)", "row)")):
        return f'<tspan fill="{theme["dim"]}">{esc(text)}</tspan>'
    if text.startswith("UCanAccess "):
        return f'<tspan fill="{theme["accent"]}" font-weight="bold">{esc(text)}</tspan>'
    spans = []
    for part in split_box(text):
        if set(part) <= BOX:
            spans.append(f'<tspan fill="{theme["dim"]}">{esc(part)}</tspan>')
        elif header and part.strip():
            spans.append(f'<tspan fill="{theme["accent"]}">{esc(part)}</tspan>')
        else:
            spans.append(esc(part))
    return "".join(spans)


def render(events, total, theme):
    """Renders the timed events as an SVG document in the given theme."""
    width = PAD_X * 2 + COLS * CHAR_WIDTH
    height = BAR + PAD_TOP + ROWS * LINE_HEIGHT + 12
    css, body, scroll_steps = [], [], []

    def pct(ms):
        return ms * 100 / total

    def animate(name, frames):
        css.append(f"@keyframes {name}{{{frames}}}")
        css.append(f".{name}{{animation:{name} {total}ms infinite}}")

    header_lines = {i + 1 for i, e in enumerate(events) if e["text"].lstrip().startswith("┌")}
    for i, e in enumerate(events):
        y = BAR + PAD_TOP + (e["line"] + 1) * LINE_HEIGHT - 5
        line = f"l{i}"
        animate(line, f"0%,{pct(e['show']):.3f}%{{opacity:0}}{pct(e['show']) + EPS:.3f}%,100%{{opacity:1}}")
        if e["line"] >= ROWS:
            scroll_steps.append((e["show"], (e["line"] - ROWS + 1) * LINE_HEIGHT))
        text = e["text"]
        if e["kind"] == "out":
            if text:
                body.append(f'<text class="{line}" x="{PAD_X}" y="{y}" textLength="{len(text) * CHAR_WIDTH:.1f}" '
                            f'lengthAdjust="spacing">{colorize(text, theme, i in header_lines)}</text>')
            continue
        prefix = e["prefix"].rstrip()
        x = PAD_X + len(e["prefix"]) * CHAR_WIDTH
        w = len(text) * CHAR_WIDTH
        steps = max(len(text), 1)
        start, end = pct(e["start"]), pct(e["end"])
        if prefix:
            color = theme["prompt"] if e["prefix"] == CONSOLE_PROMPT else theme["dim"]
            body.append(f'<text class="{line}" x="{PAD_X}" y="{y}" textLength="{len(prefix) * CHAR_WIDTH:.1f}" '
                        f'lengthAdjust="spacing" fill="{color}" font-weight="bold">{esc(prefix)}</text>')
        if text:
            # the typed text is covered by a rect that shrinks to the right, one character per step
            cover = f"c{i}"
            body.append(f'<text class="{line}" x="{x:.1f}" y="{y}" textLength="{w:.1f}" '
                        f'lengthAdjust="spacing">{esc(text)}</text>')
            animate(cover, f"0%,{start:.3f}%{{transform:scaleX(1);animation-timing-function:steps({steps},end)}}"
                           f"{end:.3f}%,100%{{transform:scaleX(0)}}")
            css.append(f".{cover}{{transform-box:fill-box;transform-origin:right}}")
            body.append(f'<rect class="{line} {cover}" x="{x:.1f}" y="{y - LINE_HEIGHT + 5}" width="{w + 1:.1f}" '
                        f'height="{LINE_HEIGHT}" fill="{theme["win"]}"/>')
        # the cursor shows with the prompt, moves while typing and disappears after Enter
        cursor = f"u{i}"
        hide = min(pct(e["end"] + (PAUSE_AFTER_ENTER if text else total)), 100)
        frames = (f"0%,{pct(e['show']):.3f}%{{opacity:0;transform:translateX(0)}}"
                  f"{pct(e['show']) + EPS:.3f}%,{start:.3f}%{{opacity:1;transform:translateX(0);"
                  f"animation-timing-function:steps({steps},end)}}"
                  f"{end:.3f}%,{hide:.3f}%{{opacity:1;transform:translateX({w:.1f}px)}}")
        if hide < 100:
            frames += f"{hide + EPS:.3f}%,100%{{opacity:0;transform:translateX({w:.1f}px)}}"
        animate(cursor, frames)
        body.append(f'<g class="{cursor}"><rect class="blink" x="{x:.1f}" y="{y - LINE_HEIGHT + 6}" '
                    f'width="{CHAR_WIDTH:.1f}" height="{LINE_HEIGHT - 2}" fill="{theme["fg"]}" opacity="0.7"/></g>')

    frames, last = ["0%{transform:translateY(0)}"], 0
    for ms, offset in scroll_steps:
        frames.append(f"{pct(ms):.3f}%{{transform:translateY(-{last}px)}}")
        frames.append(f"{pct(ms) + EPS:.3f}%{{transform:translateY(-{offset}px)}}")
        last = offset
    frames.append(f"100%{{transform:translateY(-{last}px)}}")
    animate("scroll", "".join(frames))
    animate("fade", f"0%,{pct(total - FADE):.3f}%{{opacity:1}}100%{{opacity:0}}")
    css.append("@keyframes blink{0%,49%{opacity:.7}50%,100%{opacity:0}}")
    css.append(".blink{animation:blink 1s step-end infinite}")
    css.append("@media (prefers-reduced-motion:reduce){*{animation-duration:1ms!important;"
               "animation-iteration-count:1!important;animation-delay:-1ms!important}}")

    dots = "".join(f'<circle cx="{PAD_X + 6 + k * 20}" cy="{BAR / 2}" r="6" fill="{theme["dots"]}"/>' for k in range(3))
    nl = "\n"
    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width:.0f} {height:.0f}" width="{width:.0f}" height="{height:.0f}" role="img" aria-label="{ARIA}">
<title>{ARIA}</title>
<style>
text{{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,"DejaVu Sans Mono","Liberation Mono",monospace;font-size:{FONT_SIZE}px;fill:{theme["fg"]};white-space:pre}}
{nl.join(css)}
</style>
<defs><clipPath id="screen"><rect x="0" y="{BAR}" width="{width:.0f}" height="{height - BAR - 6:.0f}"/></clipPath></defs>
<rect x="0.5" y="0.5" width="{width - 1:.0f}" height="{height - 1:.0f}" rx="10" fill="{theme["win"]}" stroke="{theme["border"]}"/>
<path d="M0.5 {BAR}V10.5a10 10 0 0 1 10-10H{width - 10.5:.1f}a10 10 0 0 1 10 10V{BAR}Z" fill="{theme["bar"]}" stroke="{theme["border"]}"/>
{dots}
<text x="{width / 2:.0f}" y="{BAR / 2 + 5}" text-anchor="middle" fill="{theme["dim"]}" style="font-size:13px">UCanAccess console</text>
<g clip-path="url(#screen)"><g class="fade"><g class="scroll" xml:space="preserve">
{nl.join(body)}
</g></g></g>
</svg>
'''


def main():
    """Prints the console input or renders the SVGs, see the module docstring."""
    if len(sys.argv) == 2 and sys.argv[1] == "input":
        print("\n".join(line for command in COMMANDS for line in command))
    elif len(sys.argv) == 5 and sys.argv[1] == "render":
        session, version, out_dir = Path(sys.argv[2]), sys.argv[3], Path(sys.argv[4])
        events, total = schedule(build_events(session.read_text(encoding="utf-8").splitlines(), version))
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "console-demo.svg").write_text(render(events, total, THEMES["light"]), encoding="utf-8")
        (out_dir / "console-demo-dark.svg").write_text(render(events, total, THEMES["dark"]), encoding="utf-8")
        print(f"{len(events)} lines, {total / 1000:.1f} s")
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
