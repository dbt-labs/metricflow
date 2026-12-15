"""An HTTP server that compiles semantic SQL, e.g. for dbt-metricflow-sql's models, and serves
the JSON API reading its objects.

It requires the `server` extra (`metricflow-sql[server]`), except `errors` and `serde`.
"""
