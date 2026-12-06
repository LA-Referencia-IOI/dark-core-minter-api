"""
Sphinx configuration for dARK Core Minter API.
"""

import os
import sys

from pygments.lexers.special import TextLexer
from sphinx.highlighting import lexers

sys.path.insert(0, os.path.abspath(".."))

project = "dARK Core Minter API"
copyright = "2026, dARK Team"
author = "dARK Team"
release = "0.1.0"

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.viewcode",
    "sphinx.ext.napoleon",
    "myst_parser",
]

templates_path = ["_templates"]
exclude_patterns = ["_build", "Thumbs.db", ".DS_Store"]

html_theme = "sphinx_rtd_theme"
myst_heading_anchors = 3

# Keep Mermaid fences readable in HTML without a diagram renderer.
lexers["mermaid"] = TextLexer()
