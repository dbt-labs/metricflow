# dbt Semantic Layer v2 Tableau Connector

Tableau connector for the MetricFlow SQL server using the Trino JDBC driver.

## Setup

1. Place the [Trino JDBC driver](https://trino.io/docs/current/client/jdbc.html) jar where Tableau can find it:

    - Windows: `C:\Program Files\Tableau\Drivers`
    - Mac: `~/Library/Tableau/Drivers`, `/Library/JDBC` or `~/Library/JDBC`
    - Linux: `/opt/tableau/tableau_driver/jdbc`

   more details on JDBC drivers and Tableau [here](https://help.tableau.com/current/pro/desktop/en-us/jdbc_tableau.htm)
2. Run Tableau from the command-line:

    ```
    <path-to-tableau> -DDisableVerifyConnectorPluginSignature=true -DConnectPluginsPath=<path-to-checkout>/packages/metricflow/integrations/tableau
    ```

    - Update `<path-to-tableau>`. For Mac, this may look like `/Applications/Tableau\ Desktop\ 2023.2.app/Contents/MacOS/Tableau`
    - On a Mac, `./open-tableau.sh` runs this command.

3. After opening Tableau, click `dbt Semantic Layer v2` in the connect pane on the left.
4. In the sign-in popup, fill in the fields with your connection information:

    - Host: your account's Semantic Layer host, e.g. `ab123.semantic-layer.us1.dbt.com`
    - Environment Name: the environment to query, e.g. `prod`. Leave it empty for the account's default.
    - Token: a dbt platform token

5. To aggregate a metric, use `AGG([Metric])` in a calculated field.

## TACO file

A TACO file is the connector packaged as one file, which is how a Tableau connector is passed on.

1. Build it:

    ```
    ./build-taco.sh
    ```

    - It needs `uv`, `git` and a JDK, for its `jar` tool.
    - It runs Tableau's [connector packager](https://tableau.github.io/connector-plugin-sdk/docs/package-sign) on `dbt_semantic_layer_v2/` and writes `packages/metricflow/build/tableau/dbt_semantic_layer_v2.taco`.
    - The first run fetches the packager, at a pinned commit, into `~/.cache/metricflow-sql`. To use your own checkout of [connector-plugin-sdk](https://github.com/tableau/connector-plugin-sdk) instead, set `TABLEAU_SDK_DIR` to it.
    - `./build-taco.sh --validate-only` checks the connector's files and builds nothing.

2. Run Tableau with it. The file isn't signed, so Tableau loads it only with signature checks off:

    ```
    <path-to-tableau> -DDisableVerifyConnectorPluginSignature=true -DConnectPluginsPath=<path-to-repo>/packages/metricflow/build/tableau
    ```

    - On a Mac, `./open-tableau.sh --taco` runs this command.
    - Tableau also loads a TACO file from `My Tableau Repository/Connectors` in your Documents folder, where it needs only the first option. Take the file out before you go back to the connector's folder: of a TACO file and a folder with the same connector and version, Tableau loads only one, so changes to the folder's files may not show.

3. The driver and the sign-in are the same as in Setup.

## Logs

Tableau logs can be found in `~/Documents/My Tableau Repository` for Mac. The log names what Tableau loaded the connector from: `Successfully loaded connector for class dbt_semantic_layer_v2, … from connector plugin <path>`.
