import datetime
import os

import toml
from sphinx.builders.html import StandaloneHTMLBuilder

data = toml.load("../pyproject.toml")

# Configuration file for the Sphinx documentation builder.
#
# For the full list of built-in configuration values, see the documentation:
# https://www.sphinx-doc.org/en/master/usage/configuration.html

# -- Project information -----------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#project-information

project = "Copernicus Marine Toolbox"
copyright = f"2024-{datetime.date.today().year}, Mercator Ocean International"
author = "Mercator Ocean International"
version = data["project"]["version"]

# -- Values derived from pyproject.toml ---------------------------------------
# Values that change over time (latest version, dependency constraints) are
# computed at build time so that the documentation never gets out of sync.

poetry_dependencies = data["tool"]["poetry"]["dependencies"]
poetry_extras = {
    name
    for extra in data["tool"]["poetry"].get("extras", {}).values()
    for name in extra
}
python_constraint = poetry_dependencies["python"]

DEPENDENCY_LINKS = {
    "python": ("Python", "https://www.python.org/"),
    "click": ("click", "https://click.palletsprojects.com/"),
    "requests": (
        "requests",
        "https://docs.python-requests.org/en/latest/",
    ),
    "xarray": ("xarray", "https://xarray.pydata.org/"),
    "tqdm": ("tqdm", "https://tqdm.github.io/"),
    "zarr": ("zarr", "https://zarr.readthedocs.io/en/stable/"),
    "dask": ("dask", "https://www.dask.org/"),
    "boto3": (
        "boto3",
        "https://boto3.amazonaws.com/v1/documentation/api/latest/index.html",
    ),
    "semver": ("semver", "https://python-semver.readthedocs.io/en/latest/"),
    "pystac": ("pystac", "https://pystac.readthedocs.io/en/stable/"),
    "numpy": ("numpy", "https://www.numpy.org/"),
    "pydantic": ("pydantic", "https://docs.pydantic.dev/"),
    "h5netcdf": ("h5netcdf", "https://h5netcdf.org"),
    "arcosparse": ("arcosparse", "https://pypi.org/project/arcosparse/"),
    "rioxarray": ("rioxarray", "https://corteva.github.io/rioxarray/stable/"),
    "geopandas": ("geopandas", "https://geopandas.org/"),
    "netcdf4": ("netcdf4", "https://unidata.github.io/netcdf4-python/"),
}


def _caret_to_range(constraint: str) -> str:
    """Convert a poetry caret constraint (^1.2.3) to an explicit range."""
    if not constraint.startswith("^"):
        return constraint
    lower = constraint[1:]
    parts = [int(part) for part in lower.split(".")]
    parts += [0] * (3 - len(parts))
    for index, part in enumerate(parts):
        if part != 0 or index == len(parts) - 1:
            upper = parts[:index] + [part + 1] + [0] * (len(parts) - index - 1)
            break
    return f">={lower},<{'.'.join(str(part) for part in upper)}"


def _dependency_line(name: str, specification) -> str:
    constraint = (
        specification["version"]
        if isinstance(specification, dict)
        else specification
    )
    label, url = DEPENDENCY_LINKS.get(
        name, (name, f"https://pypi.org/project/{name}/")
    )
    return f"- `{label} <{url}>`__ (``{_caret_to_range(constraint)}``)"


def _is_optional(name: str, specification) -> bool:
    return name in poetry_extras or (
        isinstance(specification, dict)
        and specification.get("optional", False)
    )


required_lines = [
    _dependency_line(name, specification)
    for name, specification in poetry_dependencies.items()
    if not _is_optional(name, specification)
]
optional_lines = [
    _dependency_line(name, specification)
    for name, specification in poetry_dependencies.items()
    if _is_optional(name, specification)
]

generated_directory = os.path.join(os.path.dirname(__file__), "_generated")
os.makedirs(generated_directory, exist_ok=True)
with open(os.path.join(generated_directory, "dependencies.inc"), "w") as file:
    file.write(
        "The Copernicus Marine Toolbox has the following dependencies:\n\n"
        + "\n".join(required_lines)
        + "\n\nOptional dependencies:\n\n"
        + "\n".join(optional_lines)
        + "\n"
    )

# -- General configuration ---------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#general-configuration

extensions = [
    "sphinx.ext.autodoc",
    "sphinx_click",
    "numpydoc",
    "sphinx_copybutton",
    "myst_nb",
    "sphinxcontrib.programoutput",
]
numpydoc_show_class_members = False

templates_path = ["_templates"]
exclude_patterns = ["_build", "Thumbs.db", ".DS_Store", "__pycache__"]

pygments_style = "sphinx"
pygments_dark_style = "monokai"

# -- Options for HTML output -------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#options-for-html-output

html_theme = "furo"
html_static_path = ["_static"]
html_favicon = "_static/favicon_cmems.ico"
html_css_files = ["css/custom.css"]
html_js_files = ["js/custom.js"]

# -- Options for the furo theme -----------------------------------------------
# https://pradyunsg.me/furo/customisation/

html_logo = "_static/favicon_cmems.ico"

html_theme_options = {
    "light_css_variables": {"color-brand-primary": "#607fad"},
}

html_sidebars = {
    "**": [
        "sidebar/brand.html",
        "sidebar/search.html",
        "sidebar/scroll-start.html",
        "sidebar/navigation.html",
        "sidebar/ethical-ads.html",
        "sidebar/scroll-end.html",
        "sidebar/github.html",
    ]
}

# -- Options for different image types -------------------------------------------
# https://stackoverflow.com/questions/45969711/sphinx-doc-how-do-i-render-an-animated-gif-when-building-for-html-but-a-png-wh

StandaloneHTMLBuilder.supported_image_types = [
    "image/svg+xml",
    "image/gif",
    "image/png",
    "image/jpeg",
]

# -- Options for myst_nb --------------------------------------------------
# https://myst-nb.readthedocs.io/en/latest/configuration.html#config-intro

# The notebooks are executed at build time so that the toolbox version they
# display is always up to date. All the other code cells need Copernicus
# Marine credentials, so they are tagged "skip-execution" and keep the
# outputs stored in the notebook.
nb_execution_mode = "force"
nb_execution_timeout = 300
nb_execution_raise_on_error = True
nb_execution_show_tb = True
# Run in a temporary directory so no generated file ends up in doc/
nb_execution_in_temp = True

# -- Custom RST epilog --------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#confval-rst_epilog
# Allows us to have the version dynamically updated in the documentation

rst_epilog = """
.. |latest_version| replace:: {0}
.. |python_requirement| replace:: ``{1}``
.. |download_macos_arm64| replace:: `copernicusmarine_macos-arm64 <https://github.com/mercator-ocean/copernicus-marine-toolbox/releases/download/v{0}/copernicusmarine_macos-arm64.cli>`__
.. |download_macos_x86| replace:: `copernicusmarine_macos-x86_64 <https://github.com/mercator-ocean/copernicus-marine-toolbox/releases/download/v{0}/copernicusmarine_macos-x86_64.cli>`__
.. |download_linux_235| replace:: `copernicusmarine_linux <https://github.com/mercator-ocean/copernicus-marine-toolbox/releases/download/v{0}/copernicusmarine_linux-glibc-2.35.cli>`__
.. |download_linux_239| replace:: `copernicusmarine_linux_2.39 <https://github.com/mercator-ocean/copernicus-marine-toolbox/releases/download/v{0}/copernicusmarine_linux-glibc-2.39.cli>`__
.. |download_windows| replace:: `copernicusmarine <https://github.com/mercator-ocean/copernicus-marine-toolbox/releases/download/v{0}/copernicusmarine.exe>`__
.. |download_macos_arm64_extra| replace:: `copernicusmarine_macos-arm64-extra <https://github.com/mercator-ocean/copernicus-marine-toolbox/releases/download/v{0}/copernicusmarine_macos-arm64-extra.cli>`__
.. |download_macos_x86_extra| replace:: `copernicusmarine_macos-x86_64-extra <https://github.com/mercator-ocean/copernicus-marine-toolbox/releases/download/v{0}/copernicusmarine_macos-x86_64-extra.cli>`__
.. |download_linux_235_extra| replace:: `copernicusmarine_linux-extra <https://github.com/mercator-ocean/copernicus-marine-toolbox/releases/download/v{0}/copernicusmarine_linux-glibc-2.35-extra.cli>`__
.. |download_linux_239_extra| replace:: `copernicusmarine_linux_2.39-extra <https://github.com/mercator-ocean/copernicus-marine-toolbox/releases/download/v{0}/copernicusmarine_linux-glibc-2.39-extra.cli>`__
.. |download_windows_extra| replace:: `copernicusmarine-extra <https://github.com/mercator-ocean/copernicus-marine-toolbox/releases/download/v{0}/copernicusmarine-extra.exe>`__
""".format(version, python_constraint)
