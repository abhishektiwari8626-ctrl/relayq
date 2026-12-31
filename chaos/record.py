"""Records the GIF of the README: python -m chaos.record

It starts the demo, kills a real worker, and photographs the dashboard while its jobs
move to another one. Nothing is staged or sped up: each picture is shown for as long as
it took until the next one.
"""

import io
import re
import subprocess
import sys
import time
from itertools import pairwise
from pathlib import Path

import psutil
from PIL import Image
from playwright.sync_api import sync_playwright

TARGET = Path(__file__).parents[1] / "docs" / "killed-worker.gif"
SIZE = {"width": 1100, "height": 540}
FILL = 45  # seconds until the track looks like a normal day
CAPTION = """
<body style="margin:0;background:#07302c;color:#fff;font:600 21px/52px Archivo,sans-serif">
<style>@font-face{font-family:Archivo;src:url(%s/static/archivo.woff2)}</style>
<div style="padding:0 44px">%s</div>"""


def main() -> None:
    demo = subprocess.Popen(
        [sys.executable, "-m", "chaos.demo", "--port", "8019", "--rate", "1.3", "--lease", "6"],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        frames, durations = record(*read_start(demo))
    finally:
        for process in [*psutil.Process(demo.pid).children(recursive=True), demo]:
            process.kill()
    # One palette for all pictures, or the colours flicker. The red comes only at the end.
    width, height = frames[0].size
    both = Image.new("RGB", (width, 2 * height))
    both.paste(frames[0], (0, 0))
    both.paste(frames[-1], (0, height))
    palette = both.quantize(64, dither=Image.Dither.NONE)
    frames = [f.quantize(palette=palette, dither=Image.Dither.NONE) for f in frames]
    TARGET.parent.mkdir(exist_ok=True)
    frames[0].save(
        TARGET, save_all=True, append_images=frames[1:], duration=durations, loop=0, optimize=True
    )
    print(f"{TARGET}: {len(frames)} pictures, {TARGET.stat().st_size / 1e6:.1f} MB")


def read_start(demo: subprocess.Popen) -> tuple[str, str, list[int]]:
    text = ""
    while "Ctrl+C" not in text:
        line = demo.stdout.readline()
        if not line:
            sys.exit("the demo did not start")
        text += line
    [url] = re.findall(r"Dashboard +(\S+)", text)
    [key] = re.findall(r"API key +(\S+)", text)
    return url, key, [int(pid) for pid in re.findall(r"(?:PID|-9) (\d+)", text)]


def record(url: str, key: str, workers: list[int]) -> tuple[list[Image.Image], list[int]]:
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport=SIZE, color_scheme="light")
        page.goto(url + "/login")
        page.fill("#key", key)
        page.click("button.primary")
        time.sleep(FILL)

        caption = browser.new_page(viewport={"width": SIZE["width"], "height": 52}, bypass_csp=True)
        caption.goto(url + "/login")  # so that the font may be loaded from there

        def write(text: str) -> Image.Image:
            caption.set_content(CAPTION % (url, text), wait_until="networkidle")
            return Image.open(io.BytesIO(caption.screenshot())).convert("RGB")

        def busy(pid: int) -> int:
            """How many jobs the page shows for this worker."""
            lane = page.locator("#track .lane", has_text=f"pid {pid}")
            note = lane.locator(".lane-note").text_content(timeout=5000)
            return int(note.split()[0]) if note.endswith(("job", "jobs")) else 0

        captions = [
            write("Three workers are delivering webhooks"),
            write("One is killed. Its leases stop being renewed"),
            write("The other workers finish its jobs"),
        ]
        frames, times, phase, killed = [], [], 0, None
        begin = time.monotonic()
        moved = float("inf")
        while time.monotonic() < moved + 5:
            now = time.monotonic()
            if now > begin + 45:
                sys.exit("no job moved within 45 seconds")
            if phase == 0 and now > begin + 2 and (ready := [p for p in workers if busy(p) >= 2]):
                killed = ready[0]
                psutil.Process(killed).kill()
                phase = 1
            said = page.locator("#handover").text_content()
            if phase == 1 and said.startswith(f"pid {killed} "):
                phase, moved = 2, now
            # The track grows and shrinks, so put it back at the top each time.
            page.evaluate("document.querySelector('.track').scrollIntoView({behavior: 'instant'})")
            board = Image.open(io.BytesIO(page.screenshot())).convert("RGB")
            frame = Image.new("RGB", (SIZE["width"], SIZE["height"] + 52))
            frame.paste(board, (0, 0))
            frame.paste(captions[phase], (0, SIZE["height"]))
            frames.append(frame)
            times.append(now)
            time.sleep(max(0, now + 0.125 - time.monotonic()))
        browser.close()
    times.append(times[-1] + 2)
    return frames, [round((b - a) * 100) * 10 for a, b in pairwise(times)]


if __name__ == "__main__":
    main()
