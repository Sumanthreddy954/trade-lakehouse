"""Opens every page in a real browser: laptop, tablet and phone, light and dark.

It uses the Edge or Chrome already on the computer, and is skipped if there is none.
To keep the pictures: set SCREENSHOTS to a folder.
"""

import base64
import itertools
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pytest
from websockets.sync.client import connect

from lakehouse.config import REPO_ROOT

PAGES = {"overview": "", "time_travel": "time_travel", "data_quality": "data_quality",
         "live_breaks": "live_breaks", "how_it_works": "how_it_works"}
LINKS = ["Overview", "Time travel", "Data quality", "Live breaks", "How it works"]
DRAWINGS = {"overview": 4, "time_travel": 2, "data_quality": 1, "live_breaks": 0, "how_it_works": 2}
SIZES = {"laptop": (1280, 800), "small-laptop": (1000, 700), "tablet": (820, 1100), 
         "phone": (375, 812)}
PROGRAMS = ("msedge", "google-chrome", "chrome", "chromium", "microsoft-edge")
PLACES = ("C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe",
          "C:/Program Files/Google/Chrome/Application/chrome.exe")

SETTLED = """(() => {
  const page = document.querySelector('.st-key-page');
  if (!page || !page.querySelector('h1') || document.querySelector('[data-testid=stSpinner]') ||
      document.querySelector('[data-testid=stApp]').dataset.testScriptState === 'running') return 0;
  return document.fonts.status === 'loaded' ? page.scrollHeight : 0;
})()"""

LOOK = (Path(__file__).parent / "look.js").read_text(encoding="utf-8")


def free_port() -> int:
    with socket.socket() as found:
        found.bind(("127.0.0.1", 0))
        return found.getsockname()[1]


def answer(url: str, method: str = "GET") -> bytes:
    for _ in range(120):
        try:
            return urllib.request.urlopen(urllib.request.Request(url, method=method)).read()
        except OSError:
            time.sleep(0.25)
    raise TimeoutError(url)


def stop(process) -> None:
    if sys.platform == "win32":  # the programs start others, which must stop too
        subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True)
    else:
        process.terminate()
    process.wait(20)


class Tab:
    def __init__(self, port: int, site: str):
        opened = json.loads(answer(f"http://127.0.0.1:{port}/json/new?about:blank", "PUT"))
        self.socket = connect(opened["webSocketDebuggerUrl"], max_size=None)
        self.numbers, self.site, self.outside = itertools.count(1), site, set()
        self.send("Network.enable")

    def send(self, method: str, **values):
        number = next(self.numbers)
        self.socket.send(json.dumps({"id": number, "method": method, "params": values}))
        while True:
            message = json.loads(self.socket.recv(30))
            if message.get("method") == "Network.requestWillBeSent":
                url = message["params"]["request"]["url"]
                if url.startswith("http") and not url.startswith(self.site):
                    self.outside.add(url)
            if message.get("id") == number:
                return message["result"]

    def run(self, code: str):
        done = self.send("Runtime.evaluate", expression=code, returnByValue=True)
        assert "exceptionDetails" not in done, done
        return done["result"].get("value")

    def size(self, width: int, height: int) -> None:
        self.send("Emulation.setDeviceMetricsOverride", width=width, height=height,
                  deviceScaleFactor=1, mobile=width < 700)

    def theme(self, name: str) -> None:
        self.send("Emulation.setEmulatedMedia",
                  features=[{"name": "prefers-color-scheme", "value": name}])

    def wait_for_theme(self, name: str) -> None:
        self.send("Page.bringToFront")  # browsers pause what a hidden tab should redraw
        for _ in range(50):
            if self.run("getComputedStyle(document.querySelector('.stApp')).colorScheme") == name:
                return self.settle()
            time.sleep(0.1)
        raise TimeoutError(f"the page did not become {name}")

    def settle(self) -> None:
        """Wait until the page is complete and has stopped changing its height."""
        before, same = -1, 0
        for _ in range(150):
            now = self.run(SETTLED)
            same = same + 1 if now and now == before else 0
            if same == 3:
                return
            before = now
            time.sleep(0.15)
        raise TimeoutError("the page did not settle")

    def open(self, page: str) -> None:
        self.send("Page.bringToFront")
        self.send("Page.navigate", url=f"{self.site}/{page}")
        self.settle()

    def click(self, find: str) -> None:
        x, y = self.run(f"(() => {{ const r = ({find}).getBoundingClientRect(); "
                        "return [r.x + r.width / 2, r.y + r.height / 2] })()")
        for kind in ("mousePressed", "mouseReleased"):
            self.send("Input.dispatchMouseEvent", type=kind, x=x, y=y, button="left", clickCount=1)

    def picture(self, path: Path) -> None:
        self.send("Page.bringToFront")
        path.write_bytes(base64.b64decode(self.send(
            "Page.captureScreenshot", captureBeyondViewport=True)["data"]))


@pytest.fixture(scope="module")
def tab(built, tmp_path_factory):
    program = next(filter(None, [*map(shutil.which, PROGRAMS),
                                 *(p for p in PLACES if Path(p).is_file())]), None)
    if not program:
        pytest.skip("needs Edge or Chrome")
    folder = tmp_path_factory.mktemp("browser")
    data = os.environ.get("SCREENSHOT_DATA")  # a folder with the full sample, for the pictures
    if not data:
        shutil.copytree(built[0].base, folder / "sample")
    app_port, browser_port = free_port(), free_port()
    app = subprocess.Popen(
        [sys.executable, "-m", "streamlit", "run", "dashboard/app.py", "--server.port",
         str(app_port), "--server.headless", "true", "--browser.gatherUsageStats", "false"],
        cwd=REPO_ROOT, env={**os.environ, "LAKEHOUSE_DATA": data or str(folder)},
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    browser = subprocess.Popen(
        [program, "--headless=new", "--disable-gpu", "--no-first-run", "--no-sandbox",
         "--window-size=1400,1000",
         f"--remote-debugging-port={browser_port}", f"--user-data-dir={folder / 'profile'}",
         "about:blank"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        site = f"http://localhost:{app_port}"
        answer(f"{site}/_stcore/health")
        yield Tab(browser_port, site)
    finally:
        stop(browser)
        stop(app)


@pytest.mark.parametrize("size", SIZES)
@pytest.mark.parametrize("page", PAGES)
def test_page(tab, page, size):
    width, height = SIZES[size]
    tab.size(width, height)
    tab.theme("light")
    tab.open(PAGES[page])
    for theme in ("light", "dark"):  # without loading again, as when the computer changes
        tab.theme(theme)
        tab.wait_for_theme(theme)
        found = tab.run(LOOK)
        assert found["links"] == LINKS
        assert found["here"] == [LINKS[list(PAGES).index(page)]]
        assert found["menu"], "the menu with the themes is missing"
        assert found["errors"] == 0
        assert found["font"]
        assert found["sideways"] <= 0
        # Only the longest table may need scrolling.
        assert set(found["cut"]) <= {"Row counts for each file"}
        assert found["faint"] == {}
        assert found["numbers"] == 0 and found["unaligned"] == []
        assert found["drawings"] == DRAWINGS[page]
        for picture in found["pictures"]:
            assert picture["label"]
            assert picture["cut"] == []
            assert picture["height"] <= height or "laptop" not in size
            assert picture["text"] >= (12 if size == "phone" else 11)
            if size in ("laptop", "phone"):
                assert picture["kind"].split()[0] == ("wide" if size == "laptop" else "narrow")
        if theme == "dark":
            tinted = {rgb: name for rgb, name in found["backgrounds"].items()
                      if len({*rgb.split(",")}) > 1}
            # Only the accent and the warning labels may have a colour.
            assert set(tinted) <= {"79,196,174", "58,44,22", "58,31,28", "240,176,79"}, tinted
        folder = os.environ.get("SCREENSHOTS")
        if folder and size in ("laptop", "phone"):
            tab.size(width, found["height"])
            tab.settle()
            tab.picture(Path(folder) / f"{page}-{size}-{theme}.png")
            tab.size(width, height)
    assert tab.outside == set(), "the page asked another website for something"


def test_the_menu_changes_the_theme_of_everything(tab):
    look = """(() => {
        const style = q => getComputedStyle(document.querySelector(q));
        return [style('.stApp').backgroundColor, style('svg.wide .asked').fill,
                style('.st-key-card-then-now').backgroundColor, style('.step rect').fill,
                style('.scroll td').color,
                style('[data-testid=stSelectbox] [role=group]').backgroundColor]
        })()"""
    tab.size(1280, 800)
    tab.theme("light")
    tab.open("time_travel")
    system = tab.run(look)
    seen = {}
    for name in ("Dark", "Light", "Dark", "System"):
        if not tab.run("!!document.querySelector('[role=menu]')"):
            tab.click("document.querySelector('[data-testid=stMainMenu] button')")
            time.sleep(0.6)
        tab.click(f"document.querySelector('[data-testid=stMainMenuItem-theme-{name}]')")
        time.sleep(0.8)
        now = tab.run(look)
        assert seen.setdefault(name, now) == now
    assert seen["Light"] == seen["System"] == system
    assert all(dark != light for dark, light in zip(seen["Dark"], seen["Light"], strict=True))


def test_the_links_stay_on_top_without_the_buttons_that_the_online_host_adds(tab):
    """Streamlit Cloud puts "Fork" and a GitHub button beside the menu, over the page."""
    tab.theme("light")
    for width in (320, 375, 600, 820, 1280):
        tab.size(width, 700)
        tab.open("")
        found = tab.run("""(() => {
            const added = document.createElement('div');
            added.className = 'stToolbarActions';
            added.innerHTML = '<button>Fork</button>';
            document.querySelector('.stAppHeader').append(added);
            document.querySelector('[data-testid=stMain]').scrollTop = 400;
            const bar = document.querySelector('.st-key-nav'), r = bar.getBoundingClientRect();
            const behind = [130, 75, 20].map(x => !!document.elementsFromPoint(innerWidth - x, 30)
                .find(e => !e.closest('.stAppHeader')).closest('.st-key-nav'));
            const result = {fork: added.checkVisibility(), top: r.top, tall: r.height, behind,
                            solid: !getComputedStyle(bar).backgroundColor.startsWith('rgba')};
            added.remove();
            return result;
        })()""")
        assert not found["fork"], width
        assert found["top"] == 0 and found["solid"] and all(found["behind"]), (width, found)
        assert found["tall"] <= 90, (width, found)
