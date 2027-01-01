"""Check navigation, translations and runnable examples in the built manual."""

import os
import re
import unittest
from html.parser import HTMLParser
from pathlib import Path
from unittest.mock import patch

from mkdocs.config import load_config


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "docs"
SITE = ROOT / "site"


class Page(HTMLParser):
    def __init__(self, path):
        super().__init__()
        self.links = set()
        self.diagrams = 0
        self.language = None
        self.feed(path.read_text(encoding="utf-8"))

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "html":
            self.language = attrs.get("lang")
        if tag == "a":
            self.links.add(attrs.get("href", ""))
        if "mermaid" in attrs.get("class", "").split():
            self.diagrams += 1


def blocks(source, language):
    return re.findall(r"```" + language + r"\n(.*?)```", source, re.S)


class Manual(unittest.TestCase):
    def test_readme_manual_links(self):
        # A local preview URL must not change the public links in the READMEs.
        with patch.dict(os.environ):
            os.environ.pop("DOCS_SITE_URL", None)
            config = load_config(config_file=str(ROOT / "mkdocs.yml"))

        for filename, label, locale in (
            ("README.md", "Online manual", ""),
            ("README.zh_CN.md", "在线手册", "zh/"),
        ):
            with self.subTest(readme=filename):
                text = (ROOT.parent.parent / filename).read_text(encoding="utf-8")
                self.assertIn(f"[{label}]({config.site_url}{locale})", text)
                for url in re.findall(r"\]\((https://[^)]+)\)", text):
                    if url.startswith(config.site_url):
                        path = url.removeprefix(config.site_url)
                        self.assertEqual(path.startswith("zh/"), bool(locale), url)
                        self.assertTrue((SITE / path / "index.html").is_file(), url)

    def test_translations_and_navigation(self):
        config = load_config(config_file=str(ROOT / "mkdocs.yml"))
        pages = {p.relative_to(SOURCE) for p in SOURCE.rglob("*.md")}
        english = {p for p in pages if not p.name.endswith(".zh.md")}
        chinese = {p.with_suffix(".zh.md") for p in english}
        self.assertEqual(pages, english | chinese)
        for locale in ("en", "zh"):
            root = SITE / ("zh" if locale == "zh" else "")
            home = Page(root / "index.html")
            self.assertIn(config.repo_url, home.links)
            for path in sorted(english):
                with self.subTest(locale=locale, page=path):
                    relative = path.with_suffix("")
                    if path.name == "index.md":
                        relative = relative.parent
                    else:
                        self.assertIn(relative.as_posix() + "/", home.links)
                    page = Page(root / relative / "index.html")
                    self.assertEqual(page.language, locale)
                    source = (SOURCE / path).read_text(encoding="utf-8")
                    self.assertEqual(page.diagrams, len(blocks(source, "mermaid")))

    def test_examples_and_diagrams_stay_paired(self):
        for path in SOURCE.rglob("*.md"):
            if path.name.endswith(".zh.md"):
                continue
            with self.subTest(page=path):
                en = path.read_text(encoding="utf-8")
                zh = path.with_suffix(".zh.md").read_text(encoding="utf-8")
                for language in ("go", "sh"):
                    self.assertEqual(blocks(en, language), blocks(zh, language))
                self.assertEqual(
                    [item.splitlines()[0] for item in blocks(en, "mermaid")],
                    [item.splitlines()[0] for item in blocks(zh, "mermaid")],
                )
