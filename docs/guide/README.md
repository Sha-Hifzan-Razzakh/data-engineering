# User guides

Guides for installing, running, operating and extending the data-engineering platform. Start
with [Getting started](getting-started.md), then read the guide for the pipeline you work on.

| Read this | When you want to |
|---|---|
| [Getting started](getting-started.md) | install the repo, run P1 locally on the fixture bank, open the inspector, run the tests |
| [Architecture](architecture.md) | see how the parts fit: layers, the `ctl` schema, the run lifecycle, orchestration, lakehouse, streaming |
| [Pipelines](pipelines/README.md) | learn one pipeline line in depth (P1 to P6) |
| [Operations manual](operations-manual.md) | run the platform day to day: monitoring, retries and resume, quarantine, backfills, drift, recovery |
| [Pipeline Inspector user guide](inspector-user-guide.md) | read runs, entities, quarantine and backfills in the web app |
| [Assist user guide](assist-user-guide.md) | ask questions about the pipelines and their data and get cited, timestamped answers; run analytics recipes |
| [CLI reference](cli-reference.md) | look up any `engine` or `de-inspect` command, `python -m` tool or Makefile target |
| [Configuration reference](configuration-reference.md) | look up any key in `pipeline.yaml`, contracts, quality profiles, DAG specs, bundles, Terraform, or an environment variable |
| [Control schema reference](control-schema-reference.md) | look up any `ctl`, quarantine or `gov` table and column, return code or step name |
| [Developer guide](developer-guide.md) | add a pipeline, entity, rule, migration, DAG or gold table; tests and CI |
| [Troubleshooting](troubleshooting.md) | go from a symptom or error message to its fix |
| [Glossary](glossary.md) | look up a term |
| [Known issues](known-issues.md) | see the open problems found while these guides were written |

Other docs: [Epic 1 data dictionary](../e1/data_dictionary.md), runbooks for
[backfills](../e1/runbooks/backfill.md) and [release and rollback](../e1/runbooks/release_and_rollback.md),
and the [Pipeline Inspector spec](../inspector/SPEC.md).
