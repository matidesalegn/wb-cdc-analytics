# Documentation

Where to find each part of the design. Start with the question you have.

| Question | Read |
|---|---|
| What did this project have to do, and what was left out? | [`SCOPE.md`](SCOPE.md): the scope contract, requirements, deliverables and what is out of scope |
| How is it built, and how does data move? | [`design-report.md`](design-report.md), with the [architecture diagram](../diagrams/exports/architecture.svg) and the [data flow](design-report.md#data-flow-explanation) |
| What tables and columns exist, and what do they mean? | [`data_catalog.md`](data_catalog.md) |
| How is the data modelled? | [The data model section](design-report.md#data-model-and-schema-documentation) and the [ERD](../diagrams/exports/erd.svg) |
| How should a new table, column or alert be named? | [`naming_conventions.md`](naming_conventions.md) |
| What exactly does a change event look like? | [`cdc-wire-format.md`](cdc-wire-format.md) |
| How does the World Bank API behave? | [`source-api-notes.md`](source-api-notes.md) |
| What does CI prove? | [`ci-cd-evidence.md`](ci-cd-evidence.md) |

The diagram sources are Mermaid files in [`diagrams/src`](../diagrams/src); the exports sit
next to them in [`diagrams/exports`](../diagrams/exports).
