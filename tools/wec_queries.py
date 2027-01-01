#!/usr/bin/env python3
# Project:   dfe-receiver
# File:      tools/wec_queries.py
# Purpose:   Take the Windows event query sets from an edge-integration-windows release
# Language:  Python
#
# License:   BUSL-1.1
# Copyright: (c) 2026 HYPERI PTY LIMITED
"""Write or check the Windows event query sets the receiver ships.

    python3 tools/wec_queries.py                  # the latest release
    python3 tools/wec_queries.py --tag v2.8.7     # one release
    python3 tools/wec_queries.py --check          # offline, against queries.json

A run downloads the release, checks its published SHA-256, joins the process
start, domain controller and DNS server queries to the medium ones and splits
them on the `urgent` comment.
`queries.json` names the release and each file's SHA-256, so `--check` fails on
a hand edit.
"""

import argparse
import hashlib
import io
import json
import sys
import urllib.request
import zipfile
from pathlib import Path
from xml.etree import ElementTree

REPO = "hyperi-io/edge-integration-windows"
RELEASES = f"https://github.com/{REPO}/releases"
QUERIES = Path(__file__).resolve().parent.parent / "src/server/wec/queries"
LIST = QUERIES / "queries.json"
SOURCES = (
    "wef/hyperi-wef-medium.xml",
    "wef/hyperi-wef-no-sysmon-medium.xml",
    "wef/hyperi-wef-ad-ds.xml",
    "wef/hyperi-wef-dns-server.xml",
)
LICENCE = "LICENSES/windows-itpro-docs-MIT.txt"
URGENT, ORDINARY = "windows-medium-urgent.xml", "windows-medium.xml"

HEADER = """<!--
{repo} {tag}, {sources}. Written by tools/wec_queries.py.
Copyright (c) HYPERI PTY LIMITED, licensed under the Apache License 2.0.

Built on the sample subscriptions in MicrosoftDocs/windows-itpro-docs:

{licence}
-->
"""


def fetch(url: str) -> tuple[bytes, str]:
    """Return a page and the address it was read from after redirects."""
    # Every address starts with RELEASES, which is https.
    # nosemgrep: dynamic-urllib-use-detected
    with urllib.request.urlopen(url, timeout=60) as reply:  # noqa: S310
        return reply.read(), reply.url


def download(tag: str) -> zipfile.ZipFile:
    """Return the release archive once its SHA-256 matches the published one."""
    name = f"edge-integration-windows-{tag}.zip"
    archive, _ = fetch(f"{RELEASES}/download/{tag}/{name}")
    published = fetch(f"{RELEASES}/download/{tag}/{name}.sha256")[0].decode().split()[0]
    found = hashlib.sha256(archive).hexdigest()
    if found != published:
        sys.exit(f"{name} has SHA-256 {found}, its release says {published}")
    return zipfile.ZipFile(io.BytesIO(archive))


def queries(text: str) -> list[ElementTree.Element]:
    """Return the Query elements of a query list, comments kept.

    Anything else in the list stops the run, so no query is left out unseen.
    """
    builder = ElementTree.TreeBuilder(insert_comments=True)
    parser = ElementTree.XMLParser(target=builder)  # noqa: S314 - its SHA-256 was checked
    root = ElementTree.fromstring(text, parser)  # noqa: S314
    parts = [part for part in root if part.tag is not ElementTree.Comment]
    unknown = {str(part.tag) for part in parts} - {"Query"}
    if root.tag != "QueryList" or unknown or not parts:
        sys.exit(f"not a list of queries: {root.tag} holding {sorted(unknown)}")
    return parts


def is_urgent(query: ElementTree.Element) -> bool:
    """Say whether a query holds the comment that asks for quick delivery."""
    return any(
        part.tag is ElementTree.Comment and (part.text or "").strip().startswith("urgent")
        for part in query
    )


def build(archive: zipfile.ZipFile, tag: str) -> dict[str, str]:
    """Return each query set's text by file name."""

    def read(path: str) -> str:
        return archive.read(f"edge-integration-windows-{tag}/{path}").decode("utf-8-sig")

    found = [query for source in SOURCES for query in queries(read(source))]
    found.sort(key=lambda query: int(query.get("Id", "")))
    ids = [query.get("Id") for query in found]
    if len(set(ids)) != len(ids):
        sys.exit(f"two queries share an Id: {ids}")
    header = HEADER.format(
        repo=REPO,
        tag=tag,
        sources=" and ".join(SOURCES),
        licence=read(LICENCE).strip().replace("\r\n", "\n"),
    )
    sets: dict[str, str] = {}
    for name, urgent in ((URGENT, True), (ORDINARY, False)):
        chosen = [query for query in found if is_urgent(query) is urgent]
        if not chosen:
            sys.exit(f"{name} would hold no query")
        root = ElementTree.Element("QueryList")
        root.text, root.tail = "\n  ", "\n"
        for query in chosen:
            query.tail = "\n  "
        chosen[-1].tail = "\n"
        root.extend(chosen)
        sets[name] = header + ElementTree.tostring(root, encoding="unicode")
    return sets


def check() -> int:
    """Compare the files on disk with the committed list."""
    written = json.loads(LIST.read_text(encoding="utf-8"))
    listed: dict[str, str] = written["files"]
    named = f"{REPO} {written['release']}, "
    found = {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in QUERIES.glob("*.xml")
        if named in path.read_text(encoding="utf-8")
    }
    wrong = sorted(
        name for name in listed.keys() | found.keys() if listed.get(name) != found.get(name)
    )
    for name in wrong:
        print(f"{name} isn't the file {LIST.name} lists. Run tools/wec_queries.py", file=sys.stderr)
    return 1 if wrong else 0


def main() -> int:
    """Run the command line."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tag", help="release to take, the latest by default")
    parser.add_argument("--check", action="store_true", help="compare the files with the list")
    args = parser.parse_args()
    if args.check:
        return check()
    tag = args.tag or fetch(f"{RELEASES}/latest")[1].rsplit("/", 1)[-1]
    sets = build(download(tag), tag)
    for name, text in sets.items():
        (QUERIES / name).write_text(text, encoding="utf-8", newline="\n")
    files = {name: hashlib.sha256(text.encode()).hexdigest() for name, text in sets.items()}
    listed = {"source": REPO, "release": tag, "files": files}
    LIST.write_text(json.dumps(listed, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(f"{tag}: {', '.join(sets)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
