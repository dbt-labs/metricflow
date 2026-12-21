"""v1 of the fragment schema."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Annotated, Any, Literal

from msgspec import UNSET, Meta, Struct, UnsetType, field

type SqlExpr = str
type DataType = str

# Names of collection members: a dataset, a calculation, etc.
_NAME_DESCRIPTION = "The name, unique among its collection's."


class _Model(Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Base for all fragment objects.

    `forbid` so a typo'd field fails at parse time instead of silently
    dropping data - forward compatibility is handled by versioned modules
    (`v1/`, `v2/`, ...), not by ignoring unknown fields.
    """

    meta: dict[str, Any] = field(default_factory=dict)


class _Labeled(_Model, frozen=True, kw_only=True):
    label: str | None = None
    description: str | None = None


class Permission(_Model, frozen=True, kw_only=True):
    """Who can use an object or field, and for them, what's filtered or masked."""

    groups: Annotated[
        list[str],
        Meta(
            min_length=1,
            description="dbt platform groups that can use it, or `*` for everyone.",
        ),
    ]
    where: Annotated[
        SqlExpr | None,
        Meta(
            description=(
                "A SQL condition the rows the groups see must pass. Only for datasets, entities "
                "and constellations."
            )
        ),
    ] = None
    having: Annotated[
        SqlExpr | None,
        Meta(
            description=(
                "A SQL condition over aggregates that the groups' aggregated results must pass. "
                "Only for datasets, entities and constellations."
            )
        ),
    ] = None
    mask: Annotated[
        SqlExpr | None,
        Meta(
            description=(
                "A SQL expression the groups see instead of a field's value, reading the field "
                "for its own value. Not for relationships."
            )
        ),
    ] = None


class Governed(_Labeled, frozen=True, kw_only=True):
    """An object or field that can have permissions."""

    permissions: Annotated[
        Annotated[list[Permission], Meta(min_length=1)] | None,
        Meta(
            description=(
                "Who can use it, checked in order: the first that lists any of a caller's groups "
                "applies. If left null, whoever can use what it reads can use it."
            ),
        ),
    ] = None
    policy: Annotated[
        str | None,
        Meta(description="The name of a policy whose permissions it has, instead of its own."),
    ] = None

    def __post_init__(self) -> None:
        if self.policy is not None and self.permissions is not None:
            raise ValueError("An object or field can't have both `policy` and `permissions`")


class Policy(_Model, frozen=True, kw_only=True):
    """Permissions that objects and fields reuse by name."""

    name: Annotated[str, Meta(description="The name, unique within the bundle.")]
    permissions: Annotated[list[Permission], Meta(min_length=1, description="The permissions.")]


def _member_name(member: Attribute | Assignment | str) -> str:
    """A member's name, or the string standing for it, e.g. `*` in an entity's attributes."""
    return member if isinstance(member, str) else member.name


def _check_unique(names: Iterable[str], where: str) -> None:
    """Rejects a collection naming a member twice, e.g. two datasets named `orders`."""
    seen: set[str] = set()
    for name in names:
        if name in seen:
            raise ValueError(f"`{where}` has '{name}' twice")
        seen.add(name)


class FragmentMetadata(_Model, frozen=True, kw_only=True):
    """Header describing the production of this fragment."""

    generator_name: Annotated[
        str | None, Meta(description="The name of the tool that generated this fragment.")
    ] = None
    generator_version: Annotated[
        str | None, Meta(description="The version of the tool that generated this fragment.")
    ] = None
    generated_at: Annotated[str | None, Meta(description="When the fragment was generated.")] = None
    env: Annotated[str | None, Meta(description="Environment")] = None
    invocation_id: Annotated[
        str | None, Meta(description="The invocation that generated this fragment, if applicable.")
    ] = None


class Column(Governed, frozen=True, kw_only=True):
    """A concrete column in the underlying database."""

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    datatype: Annotated[DataType | None, Meta(description="The column's data type.")] = None


class Calculation(Governed, frozen=True, kw_only=True):
    """A derived column on the dataset.

    `expr` is a SQL expression, where columns reference other columns,
    calculations, or relationships.
    """

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    expr: Annotated[SqlExpr, Meta(description="A SQL expression, relative to the dataset.")]
    datatype: Annotated[
        DataType | None,
        Meta(description="Optionally define the datatype. If left null, this will be inferred."),
    ] = None


class RelationshipKeyColumn(_Model, frozen=True, kw_only=True):
    """How a relationship binds one of its target's fields."""

    name: Annotated[
        str,
        Meta(
            description=(
                "A key column of the target entity, a key part or field of the target dataset, "
                "or a role of the target constellation, unique among the key's."
            )
        ),
    ]
    expr: Annotated[
        SqlExpr,
        Meta(
            description=(
                "A SQL expression, relative to the dataset. `:name` passes on a key the dataset "
                "itself was joined by, e.g. `:as_of`."
            )
        ),
    ]


class Relationship(Governed, frozen=True, kw_only=True):
    """A relationship to an entity, a dataset or a constellation, its target.

    A key binding all of an entity's or a dataset's key is many-to-one, and any other is
    one-to-many. A constellation's key binds its roles, and is always one-to-many: the rows whose
    roles match.
    """

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    target: Annotated[
        str,
        Meta(
            description=(
                "The name of the related entity, dataset or constellation, looked up in that order."
            )
        ),
    ]
    key: Annotated[
        list[RelationshipKeyColumn],
        Meta(description="Expressions on this dataset for the target's fields."),
    ] = field(default_factory=list)
    cardinality: Annotated[
        Literal["many_to_one", "one_to_many"] | None,
        Meta(
            description=(
                "Optionally declare the cardinality. If left null, this will be inferred from "
                "the key, and it must agree with it otherwise."
            )
        ),
    ] = None
    always_matches: Annotated[
        bool,
        Meta(
            description=(
                "Whether every non-NULL key has a matching row in the target, like a foreign key. "
                "Target fields bound by equality can then be read without a join. Many-to-one only."
            )
        ),
    ] = False

    def __post_init__(self) -> None:
        super().__post_init__()
        _check_unique((column.name for column in self.key), f"relationships.{self.name}.key")


# One struct, not a tagged union: msgspec requires the tag, and `type` defaults to `table`.
class DatasetSource(_Labeled, frozen=True, kw_only=True):
    """A physical table, or a query."""

    type: Annotated[
        Literal["table", "sql"],
        Meta(description="`table` reads `location`; `sql` reads the rows `sql` returns."),
    ] = "table"
    location: Annotated[
        str | None,
        Meta(description="The fully-qualified physical table this dataset reads from."),
    ] = None
    sql: Annotated[
        SqlExpr | None,
        Meta(
            description=(
                "A query whose rows this dataset reads, e.g. a filtered table. A Jinja "
                "template over the dataset's parameters."
            )
        ),
    ] = None
    columns: Annotated[list[Column], Meta(description="Columns of the table or query's rows.")] = (
        field(default_factory=list)
    )

    def __post_init__(self) -> None:
        _check_unique((column.name for column in self.columns), "columns")
        match self.type:
            case "table" if self.location is None or self.sql is not None:
                raise ValueError("A `table` source requires `location` and no `sql`")
            case "sql" if self.sql is None or self.location is not None:
                raise ValueError("A `sql` source requires `sql` and no `location`")


class Parameter(_Model, frozen=True, kw_only=True):
    """A value a query passes on its root table function, e.g. `ds(min_quantity => 90)`."""

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    datatype: Annotated[DataType | None, Meta(description="The parameter's data type.")] = None
    # UNSET when left out, so `default: NULL`, which YAML reads as null, is a default.
    default: Annotated[
        SqlExpr | UnsetType | None,
        Meta(
            description=(
                "A constant used when a query passes nothing, e.g. NULL. Without one, every query "
                "of the dataset must pass the parameter."
            )
        ),
    ] = UNSET


class KeyParameter(_Model, frozen=True, kw_only=True):
    """A placeholder of a key condition, e.g. `:as_of`."""

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    datatype: Annotated[DataType | None, Meta(description="The parameter's data type.")] = None


class KeyCondition(_Model, frozen=True, kw_only=True):
    """A key part that identifies rows by a condition rather than a field's value.

    For example, `:as_of >= valid_from AND :as_of < valid_to` for versions valid
    over a period.
    """

    params: Annotated[
        list[KeyParameter] | None,
        Meta(
            description=(
                "The condition's placeholders. If left null, they are inferred from `on`, "
                "and they must be exactly its placeholders otherwise."
            )
        ),
    ] = None
    on: Annotated[
        SqlExpr,
        Meta(
            description=(
                "A SQL condition, where columns are relative to the dataset and values a "
                "relationship binds are `:`-prefixed placeholders, which can't be named like the "
                "dataset's fields, and each belong to one condition. A condition has at least "
                "one."
            )
        ),
    ]

    def __post_init__(self) -> None:
        if self.params is not None:
            _check_unique((param.name for param in self.params), "key.params")


type KeyPart = str | KeyCondition


class Dataset(Governed, frozen=True, kw_only=True):
    """Physical dataset - serves as the input to the semantic layer graph"""

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    source: Annotated[
        DatasetSource | None,
        Meta(
            description=(
                "Source of this dataset (a physical table or a query). Omit it to add "
                "calculations and relationships to a dataset whose source another fragment "
                "of the bundle defines."
            )
        ),
    ] = None
    parameters: Annotated[
        list[Parameter],
        Meta(
            description=(
                "Values a query passes, read by calculations as `:name` and by a `sql` source's "
                "template."
            )
        ),
    ] = field(default_factory=list)
    primary_key: Annotated[
        list[KeyPart],
        Meta(
            description=(
                "What identifies a row: names of fields, whose values identify rows, and "
                "conditions, e.g. `[user_id, {on: ':as_of >= valid_from AND :as_of < valid_to'}]`. "
                "Relationships binding all of it are many-to-one. Requires `source`."
            )
        ),
    ] = field(default_factory=list)
    key: Annotated[
        list[KeyPart],
        Meta(description="Deprecated: use `primary_key`."),
    ] = field(default_factory=list)
    unique_keys: Annotated[
        list[Annotated[list[KeyPart], Meta(min_length=1)]],
        Meta(
            description=(
                "Other keys that identify a row, each written like `primary_key`, e.g. "
                "`[[email], [{on: 'lower(:lookup) = lower(name)'}]]`. No two keys may have the "
                "same fields and placeholders. Requires `source`."
            )
        ),
    ] = field(default_factory=list)
    calculations: Annotated[list[Calculation], Meta(description="Derived columns.")] = field(
        default_factory=list
    )
    relationships: Annotated[
        list[Relationship], Meta(description="References to entities and datasets.")
    ] = field(default_factory=list)

    def __post_init__(self) -> None:
        super().__post_init__()
        where = f"datasets.{self.name}"
        if self.key and self.primary_key:
            raise ValueError(f"`{where}` sets both `key` and `primary_key`: use `primary_key`")
        _check_unique((parameter.name for parameter in self.parameters), f"{where}.parameters")
        _check_unique(
            (calculation.name for calculation in self.calculations), f"{where}.calculations"
        )
        _check_unique(
            (relationship.name for relationship in self.relationships), f"{where}.relationships"
        )


class EntityKeyColumn(_Model, frozen=True, kw_only=True):
    """Specification for an individual entity key column."""

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    datatype: Annotated[DataType | None, Meta(description="The key column's data type.")] = None
    optional: Annotated[
        bool,
        Meta(description="Whether dataset relationships may omit referencing this key column."),
    ] = False


class Attribute(Governed, frozen=True, kw_only=True):
    """A property of an entity."""

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    expr: Annotated[
        SqlExpr,
        Meta(
            description=(
                "SQL expression, where qualified columns reference fields from a source "
                "and unqualified columns reference other attributes."
            )
        ),
    ]
    datatype: Annotated[
        DataType | None,
        Meta(description="Optionally define the datatype. If left null, this will be inferred."),
    ] = None


# A name, `*` or `!name`, as `Entity.attributes` describes.
type AttributeRule = str


class Source(_Model, frozen=True, kw_only=True):
    """A dataset sourcing the entity.

    Entities have attributes that are sourced from many datasets - a source
    defines such a dataset.
    """

    dataset: Annotated[
        str, Meta(description="The name of the dataset, unique among the entity's sources.")
    ]
    on: Annotated[
        SqlExpr,
        Meta(
            description=(
                "A SQL expression that defines how the dataset implements the entity's key. "
                "Used as the ON clause of JOIN expressions: columns are relative to the "
                "dataset, and entity key values from the other side of the join are "
                "referencable with `:`-prefixed variables."
            )
        ),
    ]


class Entity(Governed, frozen=True, kw_only=True):
    """An identifiable, referencable business object.

    Entities are like virtual datasets, composed from many datasets.
    Attributes act like an entity's columns.
    """

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    key: Annotated[
        list[EntityKeyColumn],
        Meta(
            description=(
                "The interface that sources must implement and dataset relationships reference."
            )
        ),
    ] = field(default_factory=list)
    attributes: Annotated[
        list[Attribute | AttributeRule],
        Meta(
            description=(
                "Properties of the entity. With one source, a string reads fields of its dataset, "
                "each as `<dataset>.<field>`: `*` for each of its columns and calculations, a "
                "field's name, or `!name` to leave a field out of `*`, e.g. `['*', '!ssn']`. An "
                "entity with permissions of its own can't have `*`."
            )
        ),
    ] = field(default_factory=list)
    sources: Annotated[
        list[Source], Meta(description="Datasets implementing the entity's key.")
    ] = field(default_factory=list)
    primary_source: Annotated[
        str | None,
        Meta(
            description=(
                "The dataset of a source that lists every key, so `SELECT ... FROM <entity>` "
                "reads only its keys. If left null, it reads every source's."
            )
        ),
    ] = None

    def __post_init__(self) -> None:
        super().__post_init__()
        where = f"entities.{self.name}"
        _check_unique((column.name for column in self.key), f"{where}.key")
        _check_unique(
            (_member_name(attribute) for attribute in self.attributes), f"{where}.attributes"
        )
        _check_unique((source.dataset for source in self.sources), f"{where}.sources")
        if len(self.sources) != 1 and any(isinstance(a, str) for a in self.attributes):
            raise ValueError(f"`{where}.attributes` reads fields by name, so it needs one source")


class Import(_Model, frozen=True, kw_only=True):
    """Specification for how one constellation imports another."""

    constellation: Annotated[str, Meta(description="The name of the constellation to import from.")]
    fields: Annotated[
        str | Annotated[list[str], Meta(min_length=1)],
        Meta(
            description=(
                "Which fields to import: `*`, a field name, `!name` to exclude a field, or a list "
                "of these, e.g. `['*', '!refunds']`."
            )
        ),
    ]


class Role(Governed, frozen=True, kw_only=True):
    """A qualitative property that describes metrics - metrics can be sliced
    and diced by roles.

    Each dataset contributing to a constellation can assign fields to a role.
    """

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    datatype: Annotated[
        DataType | None,
        Meta(
            description=(
                "A physical data type, or `REF(<name>)` for a reference to an entity or dataset, "
                "in which case datasets must implement the role with a relationship."
            )
        ),
    ] = None


class Metric(Governed, frozen=True, kw_only=True):
    """An aggregatable measurement.

    Metrics are typically quantitative, but they can be any aggregatable
    value. Metrics can span multiple datasets.
    """

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    expr: Annotated[
        SqlExpr,
        Meta(
            description=(
                "A SQL expression, where qualified columns reference fields of the "
                "constellation's facts, by alias, e.g. `orders.revenue`, and unqualified columns "
                "reference other metrics or roles."
            )
        ),
    ]
    datatype: Annotated[
        DataType | None,
        Meta(description="Optionally define the datatype. If left null, this will be inferred."),
    ] = None


class Assignment(_Labeled, frozen=True, kw_only=True):
    """Defines how a dataset provides a role.

    This is akin to "dimension conforming" in traditional dimensional
    modeling, allowing cross-table analysis - queries reference roles, and the
    physical location of roles are resolved per dataset.
    """

    name: Annotated[str, Meta(description="The name of the role, unique among the fact's roles.")]
    expr: Annotated[
        SqlExpr,
        Meta(description="A SQL expression, where columns resolve relative to the dataset."),
    ]


class Fact(_Model, frozen=True, kw_only=True):
    """A dataset of the constellation, and the roles it provides."""

    dataset: Annotated[str, Meta(description="The name of the dataset.")]
    alias: Annotated[
        str | None,
        Meta(
            description=(
                "The name metrics read the dataset by, e.g. `AGG(visits.count)`, unique among "
                "the constellation's facts. Defaults to the dataset's name."
            )
        ),
    ] = None
    roles: Annotated[
        list[Assignment | str],
        Meta(
            description=(
                "How the dataset provides each role. A name, e.g. `status`, assigns the "
                "dataset's field of that name to the role of that name, which the constellation "
                "declares if no fragment does."
            )
        ),
    ] = field(default_factory=list)

    @property
    def name(self) -> str:
        """The alias, else the dataset's name."""
        return self.alias if self.alias is not None else self.dataset

    def __post_init__(self) -> None:
        _check_unique((_member_name(assignment) for assignment in self.roles), f"{self.name}.roles")


class Constellation(Governed, frozen=True, kw_only=True):
    """A group of fact tables connected by conformed dimensions.

    Constellations capture higher-order business domains and enable
    multi-fact queries. Constellations can include configuration from other
    constellations.
    """

    name: Annotated[str, Meta(description=_NAME_DESCRIPTION)]
    imports: Annotated[
        list[Import], Meta(description="Other constellations to import fields from.")
    ] = field(default_factory=list)
    roles: Annotated[list[Role], Meta(description="Roles of the constellation.")] = field(
        default_factory=list
    )
    metrics: Annotated[list[Metric], Meta(description="Metrics of the constellation.")] = field(
        default_factory=list
    )
    facts: Annotated[
        list[Fact],
        Meta(description="The datasets of the constellation, and the roles they provide."),
    ] = field(default_factory=list)

    def __post_init__(self) -> None:
        super().__post_init__()
        where = f"constellations.{self.name}"
        _check_unique((role.name for role in self.roles), f"{where}.roles")
        _check_unique((metric.name for metric in self.metrics), f"{where}.metrics")
        _check_unique((fact.name for fact in self.facts), f"{where}.facts")


class Page(_Labeled, frozen=True, kw_only=True):
    """A markdown wiki page, or with a glob `path`, one for each markdown file it matches.

    Links to other objects are markdown links with a reference as the URL, e.g.
    `[revenue](metric:sales:revenue)` or `[onboarding](page:guides/onboarding)`. A relative link
    to another page's markdown file, e.g. `[onboarding](guides/onboarding.md)`, becomes a
    reference to that page.

    A markdown file may start with YAML frontmatter setting the page's `name`, `label`,
    `description` and `meta`, e.g. `---\nlabel: Onboarding\n---`.
    """

    name: Annotated[
        str | None,
        Meta(
            description=(
                f"{_NAME_DESCRIPTION} Required with `content`. With a file `path`, it defaults to "
                "its frontmatter's, else the file's name without `.md`, e.g. `onboarding` for "
                "`wiki/onboarding.md`."
            )
        ),
    ] = None
    content: Annotated[
        str | None, Meta(description="The page's markdown, inline. Exclusive with `path`.")
    ] = None
    path: Annotated[
        str | None,
        Meta(
            description=(
                "Path to a markdown file holding the page's content, relative to this fragment "
                "file within its bundle. Or a glob, as dbt's `path:` selector: a page for each "
                "`.md` file it matches, or that's under a directory it matches, e.g. `wiki` or "
                "`wiki/**/*.md`. Each is named by its path within the glob's directory, its "
                "leading names without wildcards, without `.md`, e.g. `guides/onboarding` for "
                "`wiki/guides/onboarding.md`, unless its frontmatter names it; then the page "
                "sets no `name`, `label` or `description`. Exclusive with `content`."
            )
        ),
    ] = None

    def __post_init__(self) -> None:
        if (self.content is None) == (self.path is None):
            raise ValueError("A page requires exactly one of `content` or `path`")
        if self.content is not None and self.name is None:
            raise ValueError("A page with `content` requires a `name`")


class DocumentIndex(_Labeled, frozen=True, kw_only=True, tag_field="type", tag="document_index"):
    """Makes a dataset's rows searchable as documents, e.g. pages, tickets or call transcripts.

    Each row is a document, whose `id`, `title`, `content` and `url` are fields of the dataset,
    e.g. `{type: document_index, source: notion_page, title: page_title, content: content, url:
    page_url}`. A dataset has at most one document index.
    """

    source: Annotated[
        str,
        Meta(
            description=(
                "The dataset whose rows are the documents, by name, as a relationship's `target` "
                "names one. It can be declared in this bundle or published by another bundle "
                "in the same environment."
            )
        ),
    ]
    id: Annotated[
        str | None,
        Meta(
            description=(
                "The field identifying each document. Defaults to the dataset's `primary_key`, which "
                "must then be a single field."
            )
        ),
    ] = None
    title: Annotated[str, Meta(description="The field holding each document's title.")]
    content: Annotated[str, Meta(description="The field holding each document's text.")]
    url: Annotated[str, Meta(description="The field holding a link to each document.")]


class Fragment(
    _Model,
    frozen=True,
    kw_only=True,
    tag_field="schema_version",
    tag="v1",
):
    """
    A piece of a bundle's semantic graph: the fragments of a bundle are merged into it.

    Datasets, entities and constellations are named like a warehouse's tables: `sales.orders` is
    `orders` in the `sales` namespace, and a name without a namespace is in `public`. A reference
    without a namespace, e.g. a relationship's `entity: customer`, is in the namespace of the
    object that declares it. A dataset and a constellation can't share a name.
    """

    bundle: Annotated[
        str,
        Meta(
            description="The name of the bundle this fragment is part of, e.g. a dbt project's "
            "name. Every fragment in a bundle has the same one: it identifies the bundle when "
            "it's published. It's a segment of the bundle's URL, so it can't contain a `/`.",
            min_length=1,
            pattern=r"^[^/]+$",
        ),
    ]
    dialect: Annotated[
        str, Meta(description="The default SQL dialect used to parse expressions and datatypes.")
    ]
    generation_meta: Annotated[
        FragmentMetadata, Meta(description="Header describing the production of this fragment.")
    ] = field(default_factory=FragmentMetadata)
    datasets: Annotated[list[Dataset], Meta(description="Datasets.")] = field(default_factory=list)
    entities: Annotated[list[Entity], Meta(description="Entities.")] = field(default_factory=list)
    constellations: Annotated[list[Constellation], Meta(description="Constellations.")] = field(
        default_factory=list
    )
    pages: Annotated[list[Page], Meta(description="Wiki pages.")] = field(default_factory=list)
    policies: Annotated[
        list[Policy],
        Meta(description="Permissions reused by name, by any fragment of the bundle."),
    ] = field(default_factory=list)
    indexes: Annotated[
        list[DocumentIndex],
        Meta(description="Indexes built from datasets for document search."),
    ] = field(default_factory=list)

    def __post_init__(self) -> None:
        _check_unique((dataset.name for dataset in self.datasets), "datasets")
        _check_unique((entity.name for entity in self.entities), "entities")
        _check_unique(
            (constellation.name for constellation in self.constellations), "constellations"
        )
        _check_unique((policy.name for policy in self.policies), "policies")
        # A page with a `path` may be named by its file, so only names given are checked.
        _check_unique((page.name for page in self.pages if page.name is not None), "pages")
