"""Draws the results of bloat.py as an SVG that fits light and dark pages."""

from html import escape

WIDTH, LEFT, RIGHT = 860, 64, 236
PANEL, GAP, TOP = 170, 62, 44
STYLE = """
text { font: 14px system-ui, sans-serif; fill: #55627f }
.title { font-size: 15px; font-weight: 600; fill: #10203f }
.label { fill: #10203f }
.grid { stroke: #d8deea }
.line { fill: none; stroke-width: 2.25; stroke-linejoin: round }
.leader { fill: none; stroke: #9aa5bd }
.s0 { stroke: #1f62d6 } .s1 { stroke: #c2410c } .s2 { stroke: #0f8a5f }
@media (prefers-color-scheme: dark) {
  text { fill: #a4b3d3 } .title, .label { fill: #e9effc } .grid { stroke: #27365c }
  .s0 { stroke: #5b8def } .s1 { stroke: #e0703a } .s2 { stroke: #2fa57a }
}"""


def draw(results) -> str:
    seconds = len(results[0].claim_ms)
    height = TOP + 2 * PANEL + GAP + 44
    plot = WIDTH - LEFT - RIGHT
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}" role="img">',
        "<title>Claim time and dead rows over one minute</title>",
        f"<style>{STYLE}</style>",
    ]

    def panel(top: int, title: str, series: list[list[float]], unit: str) -> None:
        step = _step(max(map(max, series)))
        highest = step * -(-max(map(max, series)) // step)
        parts.append(f'<text class="title" x="{LEFT}" y="{top - 16}">{title}</text>')
        tick = 0
        while tick <= highest:
            y = top + PANEL - PANEL * tick / highest
            parts.append(f'<path class="grid" d="M{LEFT} {y:.1f}h{plot}"/>')
            parts.append(
                f'<text x="{LEFT - 8}" y="{y + 5:.1f}" text-anchor="end">{tick:,g}{unit}</text>'
            )
            tick += step

        ends = []
        for number, values in enumerate(series):
            points = [
                (LEFT + plot * (i + 1) / seconds, top + PANEL - PANEL * value / highest)
                for i, value in enumerate(values)
            ]
            path = "L".join(f"{x:.1f} {y:.1f}" for x, y in points)
            parts.append(f'<path class="line s{number}" d="M{path}"/>')
            ends.append((points[-1][1], number))

        # The names stand next to the lines, moved apart where the lines meet.
        right, lowest = LEFT + plot, top + PANEL + 4
        places = []
        for y, number in sorted(ends, reverse=True):
            place = min(y, lowest)
            lowest = place - 20
            places.append((y, place, number))
        for y, place, number in places:
            parts.append(
                f'<path class="leader" d="M{right + 3} {y:.1f}L{right + 16} {place:.1f}"/>'
                f'<path class="line s{number}" d="M{right + 18} {place:.1f}h12"/>'
                f'<text class="label" x="{right + 36}" y="{place + 5:.1f}">'
                f"{escape(results[number].scenario)}</text>"
            )

    panel(TOP, "Time to claim one job (median)", [r.claim_ms for r in results], " ms")
    second_top = TOP + PANEL + GAP
    panel(second_top, "Dead rows in the jobs table", [r.dead_rows for r in results], "")
    for mark in range(0, seconds + 1, 10):
        x = LEFT + plot * mark / seconds
        y = second_top + PANEL + 24
        parts.append(f'<text x="{x:.1f}" y="{y}" text-anchor="middle">{mark} s</text>')
    return "\n".join([*parts, "</svg>"]) + "\n"


def _step(highest: float) -> float:
    """A round distance between grid lines, for three to six of them."""
    size = 1e-3
    while True:
        for factor in (1, 2, 5):
            if highest / (size * factor) <= 5:
                return size * factor
        size *= 10
