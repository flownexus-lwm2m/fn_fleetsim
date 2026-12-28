# SPDX-License-Identifier: Apache-2.0

# Configuration file for the Sphinx documentation builder.

import subprocess

project = "fn_fleetsim"

try:
    version = (
        subprocess.check_output(
            ["git", "describe", "--tags", "--dirty"],
            stderr=subprocess.DEVNULL,
        )
        .decode("utf-8")
        .strip()
    )
except (subprocess.CalledProcessError, FileNotFoundError):
    version = "0.1.0"

release = version

extensions = [
    "mgram.sphinx",
    "sphinx_copybutton",
]

copybutton_prompt_text = r"(?:host|local|uart):[^$]*\$ |\$ "
copybutton_prompt_is_regexp = True

html_theme = "sphinx_book_theme"
html_title = "fn_fleetsim"
html_static_path = ["_static"]
html_show_copyright = False
html_show_sphinx = False

html_css_files = [
    "custom.css",
]

mgram_theme = "diagrams/theme.toml"


def mgram_ref_resolver(app, fromdocname, ref):
    docname, _, anchor = ref.partition("#")
    if docname not in app.env.all_docs:
        return None
    uri = app.builder.get_relative_uri(fromdocname, docname)
    return f"{uri}#{anchor}" if anchor else uri


html_theme_options = {
    "use_download_button": False,
    "navigation_with_keys": False,
    "navbar_persistent": [],
    "footer_content_items": [],
}
