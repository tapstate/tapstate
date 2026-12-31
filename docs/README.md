---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs
---

# Documentation

**The canonical user documentation is at `https://tapstate.dev/docs`.** What is in this
directory is written alongside the implementation and has not been through documentation
review: engineering drafts, executable samples, and material tied to a particular version.
Read a page here as an engineer's draft, and the published site as the documentation.

Every page here says which of the two it is, in a header at the top of the file - a draft
headed for publication, or a pointer to the published page that replaced it. The shapes,
and what a contributor does with them, are in
[CONTRIBUTING.md](../CONTRIBUTING.md#documentation). Anything under this directory that is
not a page - sample data, workspace files, scripts - carries no header: it belongs with the
code and is read by running it.


The demo (`install.tapstate.dev/demo`) is the starting point for everyone. It ends with three
ways in - the web application the server ships with, an AI agent connected over MCP, and the
CLI - and the published quickstart walks through the browser one. The pages below are the
CLI's: the path for scripts, CI, and machines without a browser or an AI assistant.

| Start here | |
|---|---|
| [Quickstart](quickstart-online.md) | The full demo: sample databases, the server, and a live object assembled from two engines - and the same flow by hand, verb by verb, from the CLI. |
| [First run](first-run/) | The CLI's guided path: answer a few questions and bring a workspace to running - the contract every step is held to. |
| [Storage setup and recovery](storage/) | OP installation and first administrator, Cloud re-entry, TLS, explicit recovery, configuration transfer and backups. |
| [Running on your own databases](running-on-your-own-databases.md) | Run the server as a process on your machine, against a MySQL and a MongoDB you already have. |
| [Tutorials](tutorials/) | Worked scenarios, each with its own sample data, run end to end. |

| Features | |
|---|---|
| [Aggregate](aggregate/) | Keep one row per group current, with counts, sums and extremes over the group's rows. |
| [Filter](filter/) | Keep matching rows in a live view, including removals and source before-image requirements. |
| [Join](join/) | SQL subset, dimension-key uniqueness, output keys, and usage requirements. |
| [Nest](nest/) | Assemble one document out of many tables and keep it current. |
| [Shared change logs](srs/) | Configure retention, check replay limits and estimate storage for shared changes. |
| [Soft delete](soft-delete/) | Keep a deleted row in the target, or a deleted child in its document, marked deleted instead of removed. |
| [Unwind](unwind/) | Expand array elements into individually keyed rows and keep them current. |
| [Reserved row field](reserved-field/) | The one field Tapstate adds to rows, what a target receives under it, how to strip it, and how a source column of the same name is renamed. |
| [Observability](observability/) | Read current state, bounded output-rate and lag history, and one shared evidence-backed explanation. |
| [Error diagnostics](diagnostics/) | Candidate request-error definitions, translations, compatibility boundaries and contract checks. |
| [Start checks](start-checks/) | What a start looks at before it writes anything, how its questions are answered from each client, and how a new check is added. |
| [Connectors](connectors/) | How the bundled connector catalog is generated, what has to be rebuilt when something moves upstream, and how this repository declares what a connector can do. |
| [Cluster preview](cluster/) | Deploy on hosts or Kubernetes, configure the cluster safety profile, and read membership, capacity and pipeline recovery through REST or the CLI. |

## How this directory is laid out

Two shelves, because a reader arrives with one of two questions.

- **"Teach me"** goes to `tutorials/` - one directory per tutorial, holding the walkthrough and
  everything it needs. See [its README](tutorials/README.md) for what a new one has to do.
- **"I am using X and need to know Y"** goes to `<feature>/` - one directory per feature, with a
  `README.md` that says what the feature is and which page answers what.

A page's directory is what scopes it, so filenames do not repeat the feature name: it is
`nest/throughput-limits.md`, not `nest/nest-throughput-limits.md`. Anything that would sit loose at
this level either belongs to a feature or is a starting point, and there are only ever a few of
those.
