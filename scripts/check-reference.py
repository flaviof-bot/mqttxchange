#!/usr/bin/env python3
"""Check reference links and SVG XML; optionally render every inline Mermaid block."""
import argparse
import html
from pathlib import Path
import re
import subprocess
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

DOCS = [Path(name) for name in (
    "README.md", "ARCHITECTURE.md", "CONFIGURATION.md", "LIFECYCLE.md",
    "MQTT-SESSIONS.md", "OBSERVABILITY.md", "STATUS.md", "examples/README.md")]


def anchors(path):
    text = re.sub(r"```.*?```", "", path.read_text(), flags=re.S)
    found = set(re.findall(r'(?:id|name)="([^"]+)"', text))
    counts = {}
    for heading in re.findall(r"^#{1,6}\s+(.+)$", text, re.M):
        heading = re.sub(r"\[([^]]+)\]\([^)]+\)", r"\1", heading)
        slug = re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-")
        index = counts.get(slug, 0)
        counts[slug] = index + 1
        found.add(slug + (f"-{index}" if index else ""))
    return found


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--external", action="store_true")
parser.add_argument("--render", action="store_true", help="requires mmdc and Chromium")
args = parser.parse_args()
output = Path("target/reference")
output.mkdir(parents=True, exist_ok=True)
links = set()
blocks = []
for doc in DOCS:
    text = doc.read_text()
    blocks.extend((doc, block) for block in re.findall(r"```mermaid\n(.*?)```", text, re.S))
    prose = re.sub(r"```.*?```", "", text, flags=re.S)
    targets = re.findall(r"\]\(([^)]+)\)", prose)
    targets += re.findall(r'(?:src|srcset|href)="([^"]+)"', prose)
    for raw in targets:
        target = html.unescape(raw)
        parsed = urllib.parse.urlsplit(target)
        if parsed.scheme in ("http", "https"):
            if args.external and target not in links:
                request = urllib.request.Request(target, headers={"User-Agent": "mqttxchange-doc-check/0.1"})
                with urllib.request.urlopen(request, timeout=30) as response:
                    assert response.status == 200, (target, response.status)
                print(f"reference external: 200 {target}")
            links.add(target)
            continue
        path = doc.parent / urllib.parse.unquote(parsed.path) if parsed.path else doc
        assert path.exists(), (doc, target, "missing path")
        if parsed.fragment:
            assert urllib.parse.unquote(parsed.fragment) in anchors(path), (doc, target, "missing anchor")
        links.add((str(doc), target))
svgs = sorted(Path("docs/assets/diagrams").glob("*.svg"))
assert len(svgs) == 4
for path in svgs:
    assert ET.parse(path).getroot().tag == "{http://www.w3.org/2000/svg}svg"
assert len(blocks) == 4
for index, (doc, block) in enumerate(blocks):
    source = output / f"diagram-{index}.mmd"
    source.write_text(block)
    if args.render:
        config = output / "puppeteer.json"
        config.write_text('{"executablePath":"/usr/bin/chromium","args":["--no-sandbox"]}')
        svg = source.with_suffix(".svg")
        subprocess.run(["mmdc", "-i", str(source), "-o", str(svg), "-p", str(config), "-b", "white"], check=True)
        assert ET.parse(svg).getroot().tag == "{http://www.w3.org/2000/svg}svg"
        print(f"reference render: PASS {doc} block {index} ({svg.stat().st_size} bytes)")
print(f"reference: PASS ({len(DOCS)} documents, {len(links)} distinct links, 4 SVG fallbacks, 4 Mermaid blocks)")
