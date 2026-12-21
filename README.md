# MetricFlow v2
<sub>The next version of MetricFlow - still a work in progress!</sub>

MetricFlow is a semantic layer that enables simplified and trustworthy access to your data.

You model your data once, mapping higher-order concepts (metrics, entities, relationships, etc.) to raw data (tables, columns). 
Then you integrate it everywhere (AI agents, BI tools, etc.), ensuring everyone uses the data correctly.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/architecture-dark.svg">
  <img alt="Clients send MetricFlow SQL; MetricFlow compiles it, using its datasets, entities and constellations, to SQL the warehouse runs." src="docs/img/architecture-light.svg" width="100%">
</picture>

## Documentation

- [Getting started](docs/getting_started.md): set up MetricFlow and run your first query
- [Concepts](docs/concepts.md): how MetricFlow models data
- [MetricFlow v1 vs v2](docs/from_v1.md): for v1 users
- [Common patterns](docs/common_patterns.md): how to model specific problems
- [dbt](docs/dbt.md): using MetricFlow in a dbt project
- [Example](examples/jaffle-shop): a complete dbt project
- Reference
  - [YAML schema](docs/yaml_schema.md)
  - [SQL extensions](docs/sql_extensions.md)

## Contributing

Pull requests go to `v2`. It's mirrored from our internal repository, so a maintainer brings your change
in there, and it comes back to `v2` under your name.

## Community

MetricFlow v2 is evolving rapidly. Join the conversation!

- Ask questions and share ideas in [GitHub Discussions](https://github.com/dbt-labs/metricflow/discussions).
- Chat with other users in the [dbt Community Slack](https://www.getdbt.com/community/join-the-community).

## License

Apache 2.0: see [LICENSE](LICENSE).
