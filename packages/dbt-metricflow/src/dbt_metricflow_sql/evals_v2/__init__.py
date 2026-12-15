"""
Evals of data agents, defined in a dbt project: a port of dbt v2's
`crates/dbt-eval`, whose code and tests are its spec.

An eval asks agents questions about the project (its cases) and grades their answers with
assertions. Agents and evals are defined under `agents:` and `evals:` in properties files.
"""
