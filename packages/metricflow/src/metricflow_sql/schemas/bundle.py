"""
Bundles: fragment files plus the files they reference, e.g. markdown for pages,
transported and stored as a zip archive.

A bundle might look like:

    fragment.yaml           # datasets and entities
    sales/fragment.yaml     # the sales constellation, and pages with `path: wiki/revenue.md`
    sales/wiki/revenue.md
"""

from __future__ import annotations

import dataclasses
import fnmatch
import functools
import hashlib
import io
import itertools
import json
import logging
import posixpath
import urllib.parse
import zipfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, assert_never

import msgspec
from sqlglot.dialects.dialect import NormalizationStrategy

from metricflow_sql.objects.base import BaseObject, Id, Permission
from metricflow_sql.schemas import v1
from metricflow_sql.schemas.expand import Shorthand, expand
from metricflow_sql.schemas.load import Fragment, Loader
from metricflow_sql.schemas.markdown import rewrite_links, split_frontmatter
from metricflow_sql.utils.normalize import strategy_of

logger = logging.getLogger(__name__)

# Files with these suffixes are fragment documents; any other file is only read when a
# fragment references it, e.g. by a page's `path`. YAML requires the `yaml` extra.
JSON_SUFFIXES = (".json",)
YAML_SUFFIXES = (".yaml", ".yml")
FRAGMENT_SUFFIXES = JSON_SUFFIXES + YAML_SUFFIXES
# A page's `path` that isn't a file is a page for each file with this suffix it matches.
MARKDOWN_SUFFIX = ".md"

# Path of the single fragment in a bundle made by `Bundle.from_fragment`.
DEFAULT_FRAGMENT_PATH = "fragment.json"

# Default size limit for a bundle: 1 GiB. Checked before the files are read.
MAX_BUNDLE_BYTES = 1 << 30

# Fixed timestamp for archive entries, so equal bundles produce identical archives.
_ZIP_DATE_TIME = (1980, 1, 1, 0, 0, 0)


class BundleTooLarge(ValueError):
    """A bundle's files total more than the allowed bytes."""

    def __init__(self, size: int, max_bytes: int) -> None:
        super().__init__(f"Bundle is {size} bytes, over the limit of {max_bytes}")


@dataclass(frozen=True)
class Bundle:
    """
    Fragment files and the files they reference, keyed by POSIX path within the bundle.

    Each fragment is a complete document, loaded on its own, so fragments may use different
    dialects. Several fragments may define the same object, e.g. each team adding its own
    sources and attributes to a shared entity: `load_bundle` merges them.
    """

    files: Mapping[str, bytes]

    def __post_init__(self) -> None:
        for path in self.files:
            _check_path(path)

    @classmethod
    def from_fragment(cls, fragment: Fragment) -> Bundle:
        """Bundle a single, self-contained fragment document."""
        return cls({DEFAULT_FRAGMENT_PATH: msgspec.json.encode(fragment, order="deterministic")})

    @classmethod
    def from_zip(cls, data: bytes, max_bytes: int = MAX_BUNDLE_BYTES) -> Bundle:
        """
        Read a bundle from a zip archive, skipping hidden files (see `_is_hidden`).

        Raises `BundleTooLarge` if the uncompressed files add up to more than `max_bytes`.
        """
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            size = sum(
                info.file_size for info in archive.infolist() if not _is_hidden(info.filename)
            )
            if size > max_bytes:
                raise BundleTooLarge(size, max_bytes)
            return cls(
                {
                    info.filename: archive.read(info)
                    for info in archive.infolist()
                    if not info.is_dir() and not _is_hidden(info.filename)
                }
            )

    @classmethod
    def from_directory(cls, root: Path, max_bytes: int = MAX_BUNDLE_BYTES) -> Bundle:
        """
        Read a bundle from the files under `root`, skipping hidden files (see `_is_hidden`).

        Raises `BundleTooLarge` if the files add up to more than `max_bytes`.
        """
        paths: dict[str, Path] = {}
        for file in sorted(root.rglob("*")):
            path = file.relative_to(root).as_posix()
            if file.is_file() and not _is_hidden(path):
                paths[path] = file
        size = sum(file.stat().st_size for file in paths.values())
        if size > max_bytes:
            raise BundleTooLarge(size, max_bytes)
        return cls({path: file.read_bytes() for path, file in paths.items()})

    def to_zip(self) -> bytes:
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for path in sorted(self.files):
                info = zipfile.ZipInfo(path, date_time=_ZIP_DATE_TIME)
                info.compress_type = zipfile.ZIP_DEFLATED
                archive.writestr(info, self.files[path])
        return buffer.getvalue()

    def sha(self) -> str:
        """
        Deterministic hash of the bundle's paths and contents, except each fragment's
        `generation_meta`: it says how the bundle was made, e.g. when, and so changes with every
        build of the same content. Fragments are hashed as parsed, so formatting doesn't count
        either.
        """
        return self._sha

    @functools.cached_property
    def _sha(self) -> str:
        digest = hashlib.sha256()
        for path in sorted(self.files):
            content = _hashed_content(path, self.files[path])
            # Length-prefix each entry, so entry boundaries are unambiguous.
            digest.update(f"{path}\0{len(content)}\0".encode())
            digest.update(content)
        return digest.hexdigest()

    def fragments(self) -> dict[str, Fragment]:
        """
        Fragment documents by path, with their pages resolved: each file `path` read into a
        named page's `content`, as `v1.Page` describes, and relative links to pages' files
        rewritten to references to the pages, e.g. `[guide](../guide.md#setup)` to
        `[guide](page:guide#setup)`.

        Parsed once per bundle: the documents are shared by every call, so don't mutate them.

        Raises `ValueError` for a page whose file or directory is missing, whose fields
        conflict with its frontmatter's, or that links to a markdown file that isn't a page's.
        """
        return dict(self._fragments)

    @functools.cached_property
    def _fragments(self) -> dict[str, Fragment]:
        fragments = {
            path: _decode_fragment(path, content)
            for path, content in sorted(self.files.items())
            if path.endswith(FRAGMENT_SUFFIXES)
        }
        pages = {path: self._pages(path, fragment) for path, fragment in fragments.items()}
        # The names of the pages of each file, to rewrite links to it.
        page_names: dict[str, set[str]] = {}
        for file_pages in pages.values():
            for page in file_pages:
                if page.file is not None:
                    page_names.setdefault(page.file, set()).add(page.name)
        return {
            path: msgspec.structs.replace(
                fragment, pages=[page.linked(page_names) for page in pages[path]]
            )
            for path, fragment in fragments.items()
        }

    def _pages(self, fragment_path: str, fragment: Fragment) -> list[_ResolvedPage]:
        """`fragment`'s pages, named and with their content, one for each file a page reads."""
        match fragment:
            case v1.Fragment():
                pages: list[_ResolvedPage] = []
                for page in fragment.pages:
                    pages.extend(self._resolve_page(fragment_path, page))
                return pages
            case _:
                assert_never(fragment)

    def _resolve_page(self, fragment_path: str, page: v1.Page) -> list[_ResolvedPage]:
        if page.path is None:
            return [_ResolvedPage(page, fragment_path, None)]
        # Paths escaping the bundle, e.g. `../x.md`, normalize to paths no file can have.
        path = posixpath.normpath(posixpath.join(posixpath.dirname(fragment_path), page.path))
        if path in self.files:
            name = posixpath.splitext(posixpath.basename(path))[0]
            return [self._file_page(fragment_path, page, path, name)]
        pattern = [] if path == "." else path.split("/")
        files = sorted(
            file
            for file in self.files
            if file.endswith(MARKDOWN_SUFFIX) and _glob_matches(pattern, file)
        )
        if not files:
            raise ValueError(
                f"Page in `{fragment_path}` references `{page.path}`, which matches no files"
            )
        # Pages are named by their paths within the pattern's directory, its leading names
        # without wildcards: `wiki` for `wiki`, or for `wiki/**/*.md`.
        directory = "".join(f"{name}/" for name in itertools.takewhile(_is_literal, pattern))
        fields = {"name": page.name, "label": page.label, "description": page.description}
        given = [key for key, value in fields.items() if value is not None]
        if given:
            raise ValueError(
                f"Page in `{fragment_path}` sets `{'`, `'.join(given)}`, but its `path`, "
                f"`{page.path}`, isn't a file: set them in its files' frontmatter"
            )
        return [
            self._file_page(fragment_path, page, file, file[len(directory) : -len(MARKDOWN_SUFFIX)])
            for file in files
        ]

    def _file_page(
        self, fragment_path: str, page: v1.Page, file: str, default_name: str
    ) -> _ResolvedPage:
        """The page `page` declares for `file`: its fields, else its frontmatter's."""
        frontmatter, content = split_frontmatter(
            self.files[file].decode(), lambda text: _load_yaml(file, text.encode()), file
        )

        def pick(key: str, declared: str | None, front: str | None) -> str | None:
            if declared is not None and front is not None and declared != front:
                raise ValueError(
                    f"Page `{file}` has `{key}` '{declared}' in `{fragment_path}`, but "
                    f"'{front}' in its frontmatter"
                )
            return declared if declared is not None else front

        meta = dict(frontmatter.meta or {})
        for key, value in page.meta.items():
            if key in meta and meta[key] != value:
                raise ValueError(
                    f"Page `{file}` has `meta.{key}` in `{fragment_path}` and, different, in "
                    "its frontmatter"
                )
            meta[key] = value
        resolved = msgspec.structs.replace(
            page,
            name=pick("name", page.name, frontmatter.name) or default_name,
            label=pick("label", page.label, frontmatter.label),
            description=pick("description", page.description, frontmatter.description),
            meta=meta,
            content=content,
            path=None,
        )
        return _ResolvedPage(resolved, file, file)


@dataclass(frozen=True)
class _ResolvedPage:
    """A page, named and with its content, and where it's from."""

    page: v1.Page
    # The file its content is in, which its relative links are relative to: its markdown file,
    # or for inline content, its fragment.
    source: str
    # Its markdown file, which other pages may link to, if it has one.
    file: str | None

    @property
    def name(self) -> str:
        # `Bundle._file_page` names every file's page, and a `content` page requires a name.
        assert self.page.name is not None
        return self.page.name

    def linked(self, page_names: Mapping[str, set[str]]) -> v1.Page:
        """The page, with relative links to the files in `page_names` rewritten to its pages."""
        assert self.page.content is not None

        def rewrite(url: str) -> str | None:
            parts = urllib.parse.urlsplit(url)
            if parts.scheme or parts.netloc or not parts.path or parts.path.startswith("/"):
                return None
            target = posixpath.normpath(
                posixpath.join(posixpath.dirname(self.source), urllib.parse.unquote(parts.path))
            )
            names = sorted(page_names.get(target, ()))
            if not names:
                if target.endswith(MARKDOWN_SUFFIX):
                    raise ValueError(
                        f"Page '{self.name}' links to `{parts.path}`, which isn't a page's file"
                    )
                return None
            if len(names) > 1:
                raise ValueError(
                    f"Page '{self.name}' links to `{parts.path}`, which is the file of several "
                    f"pages: {', '.join(names)}"
                )
            # Names may have e.g. spaces, which a URL can't; references are percent-decoded.
            reference = f"page:{urllib.parse.quote(names[0], safe='/')}"
            return f"{reference}#{parts.fragment}" if parts.fragment else reference

        content = rewrite_links(self.page.content, rewrite)
        return msgspec.structs.replace(self.page, name=self.name, content=content)


def _glob_matches(pattern: list[str], path: str) -> bool:
    """
    Whether the glob `pattern`, split by `/`, matches `path` or a directory it's under, as dbt's
    `path:` selector does: `*`, `?` and `[...]` match within a name, and `**` any number of
    names, e.g. `wiki`, `wiki/*` and `wiki/**/*.md` each match `wiki/guides/onboarding.md`.
    """
    names = path.split("/")
    return any(_names_match(pattern, names[:end]) for end in range(1, len(names) + 1))


def _names_match(pattern: list[str], names: list[str]) -> bool:
    if not pattern:
        return not names
    first, rest = pattern[0], pattern[1:]
    if first == "**":
        return any(_names_match(rest, names[start:]) for start in range(len(names) + 1))
    return bool(names) and fnmatch.fnmatchcase(names[0], first) and _names_match(rest, names[1:])


def _is_literal(name: str) -> bool:
    """Whether a glob's name has no wildcards, e.g. `wiki`, not `*.md`."""
    return not any(character in name for character in "*?[")


def bundle_name(bundle: Bundle) -> str:
    """
    The bundle's name, which every fragment in it gives.

    Raises `ValueError` if the bundle has no fragments, or they disagree on the name.
    """
    fragments = bundle.fragments()
    if not fragments:
        raise ValueError(f"Bundle has no fragment files ({', '.join(FRAGMENT_SUFFIXES)})")
    names = sorted({fragment.bundle for fragment in fragments.values()})
    if len(names) > 1:
        raise ValueError(f"Bundle fragments disagree on the bundle's name: {', '.join(names)}")
    return names[0]


def bundle_dialect(bundle: Bundle) -> str:
    """The main dialect: the first fragment's."""
    fragments = bundle.fragments()
    if not fragments:
        raise ValueError(f"Bundle has no fragment files ({', '.join(FRAGMENT_SUFFIXES)})")
    return next(iter(fragments.values())).dialect


def bundle_normalization_strategy(bundle: Bundle) -> NormalizationStrategy:
    return strategy_of(bundle_dialect(bundle))


def load_bundle(
    bundle: Bundle, normalization_strategy: NormalizationStrategy | None = None
) -> list[BaseObject]:
    """
    Load the objects of every fragment in `bundle`, merging objects several fragments define.

    Names are normalized by `normalization_strategy`, the registry's, else by that of the bundle's
    first fragment, so every fragment's are normalized alike.

    Definitions of the same object merge field by field: a field one definition leaves
    unset (`None` or empty, e.g. an entity without a `key`) takes the other's value. Shorthand,
    e.g. `*` in an entity's attributes, is expanded once they're merged (see `expand`), as it can
    read fields another fragment declares.

    Raises `ValueError` if the bundle has no fragments, or if two definitions of an object
    conflict: they're of different types, e.g. a table and a view, or set a field to
    different values.
    """
    fragments = bundle.fragments()
    if not fragments:
        raise ValueError(f"Bundle has no fragment files ({', '.join(FRAGMENT_SUFFIXES)})")
    loader = Loader(normalization_strategy or bundle_normalization_strategy(bundle))
    loader = dataclasses.replace(loader, policies=_policies(fragments, loader))
    objects: dict[Id, BaseObject] = {}
    origins: dict[Id, list[str]] = {}
    # Objects by id, and shorthand, in the order fragments declare them.
    order: list[Id | Shorthand] = []
    for path, fragment in fragments.items():
        for obj in loader.load_declared(fragment):
            if not isinstance(obj, BaseObject):
                order.append(obj)
                continue
            existing = objects.get(obj.id)
            if existing is None:
                order.append(obj.id)
            objects[obj.id] = (
                obj if existing is None else _merge(existing, obj, origins[obj.id], path)
            )
            origins.setdefault(obj.id, []).append(path)
    return expand(objects[entry] if isinstance(entry, Id) else entry for entry in order)


def _policies(
    fragments: Mapping[str, Fragment], loader: Loader
) -> dict[str, tuple[Permission, ...]]:
    """Policies are shared across the bundle, so any fragment can use another's."""
    policies: dict[str, tuple[Permission, ...]] = {}
    origins: dict[str, str] = {}
    for path, fragment in fragments.items():
        for name, permissions in loader.load_policies(fragment).items():
            if name in origins:
                raise ValueError(f"Policy '{name}' is defined by `{origins[name]}` and `{path}`")
            policies[name], origins[name] = permissions, path
    return policies


def _merge(existing: BaseObject, new: BaseObject, origins: list[str], path: str) -> BaseObject:
    """Merges two definitions of the same object, as `load_bundle` describes."""
    defined_by = f"{', '.join(f'`{origin}`' for origin in origins)} and `{path}`"
    name = existing.id.text()
    if type(existing) is not type(new):
        raise ValueError(
            f"`{name}` is defined by {defined_by} as different kinds of object: "
            f"{type(existing).__name__} and {type(new).__name__}"
        )
    # Objects are dataclasses: read their declared fields, not e.g. cached properties.
    old_values, new_values = vars(existing), vars(new)
    changes: dict[str, Any] = {}
    for field_name in (field.name for field in dataclasses.fields(existing)):
        old_value, new_value = old_values[field_name], new_values[field_name]
        if old_value == new_value or _is_unset(new_value):
            continue
        if not _is_unset(old_value):
            raise ValueError(f"`{name}` is defined by {defined_by} with different `{field_name}`")
        changes[field_name] = new_value
    return dataclasses.replace(existing, **changes) if changes else existing


def _is_unset(value: Any) -> bool:
    """Whether a definition left a field unset: `None`, or an empty collection like `{}`."""
    return value is None or (type(value) in (dict, list, tuple, set) and not value)


def _hashed_content(path: str, content: bytes) -> bytes:
    """
    What `Bundle.sha` hashes of a file: its content, but for a fragment, its document without
    `generation_meta`, in a fixed format. A fragment that doesn't parse is hashed as it is.
    """
    if not path.endswith(FRAGMENT_SUFFIXES):
        return content
    try:
        if path.endswith(JSON_SUFFIXES):
            document = msgspec.json.decode(content)
        else:
            document = _load_yaml(path, content)
    except (msgspec.MsgspecError, ValueError, ImportError):
        return content
    if type(document) is dict:
        document.pop("generation_meta", None)
    # `default=str` for the dates and times YAML has.
    return json.dumps(document, sort_keys=True, separators=(",", ":"), default=str).encode()


def _check_path(path: str) -> None:
    """Rejects paths that aren't normalized and relative, e.g. `/a`, `a/../b` or `./a`."""
    if (
        path.startswith("/")
        or posixpath.normpath(path) != path
        or path.split("/", maxsplit=1)[0] == ".."
    ):
        raise ValueError(f"Invalid bundle path: `{path}`")


def _is_hidden(path: str) -> bool:
    """Whether `path` is under a dot-file or a `__MACOSX` dir, e.g. ones macOS adds to zips."""
    return any(part.startswith(".") or part == "__MACOSX" for part in path.split("/"))


def _decode_fragment(path: str, content: bytes) -> Fragment:
    try:
        if path.endswith(JSON_SUFFIXES):
            return msgspec.json.decode(content, type=Fragment)
        return msgspec.convert(_load_yaml(path, content), Fragment)
    except msgspec.MsgspecError as error:
        raise ValueError(f"Invalid fragment `{path}`: {error}") from error


def _load_yaml(path: str, content: bytes) -> Any:
    """
    Parse YAML with `ruamel.yaml`, an optional dependency imported only when needed.

    Raises `ImportError` if it isn't installed, and `ValueError` for invalid YAML.
    """
    try:
        from ruamel.yaml import YAML  # noqa: PLC0415 - optional dependency
        from ruamel.yaml.error import YAMLError  # noqa: PLC0415
    except ImportError as error:
        raise ImportError(
            f"Reading the YAML of `{path}`, a fragment or a page's frontmatter, requires "
            "ruamel-yaml, which metricflow-sql's `yaml` and `server` extras install"
        ) from error
    try:
        return YAML(typ="safe").load(content.decode())
    except YAMLError as error:
        raise ValueError(f"Invalid fragment `{path}`: {error}") from error
