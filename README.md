# Tapstate

Tapstate is an open-source operational data engine for building and maintaining live views of data across multiple databases.

For example, you have orders in MySQL, shipments in PostgreSQL, and you want a MongoDB collection where each order document contains its shipment details. Tapstate builds these documents and keeps them updated as the underlying data changes.

It handles the initial load, change data capture (CDC), incremental transformations and writes to the target database. You don't need to set up Kafka or Flink for this.

[Quickstart](#try-it-in-minutes) · [Cloud](https://cloud.tapstate.com) · [Documentation](https://tapstate.dev/docs)

![Tapstate architecture](docs/assets/operational-state-layer.svg)

MongoDB is currently the supported state store. Applications can query the resulting collections directly. The serving interfaces shown in the diagram are conceptual; dedicated state APIs and push delivery are not yet available.

## Try it in minutes

### Local installation

**Requirements:** Docker with Compose and `jq`.

Run from an empty directory:

```sh
curl -fsSL https://install.tapstate.dev/demo | sh
```

This starts Tapstate, MySQL, PostgreSQL and MongoDB with a preconfigured pipeline and sample data.

1. Open http://127.0.0.1:8080 and log in with the admin account created during installation.
2. Explore the running pipeline: MySQL orders + PostgreSQL shipments → MongoDB documents.
3. Change a source record and watch the MongoDB document update.

Using an AI coding assistant? Connect it to Tapstate with the generated `tapstate-demo/tapstate-mcp.json`.

[Full quickstart](https://tapstate.dev/docs/overview/quickstart) · [Standalone installation](deploy/op/README.md)

> The playground is for local evaluation only. MongoDB authentication is disabled, and control-plane data is accessible to authenticated Tapstate users through source declarations. Do not use sensitive data or expose it to untrusted networks.

### Try Tapstate Cloud

If you don't want to install anything locally, you can also use [Tapstate Cloud](https://cloud.tapstate.com).

It's currently in public preview. You'll need your own MongoDB Atlas cluster. Self-managed MongoDB is supported in the local version but not yet in the cloud.

## Why we built Tapstate

We've been working on CDC and real-time data integration at TapData for several years. One requirement that keeps coming up is building a combined view of business data from multiple source systems.

A customer profile, for instance, might contain information from a CRM database, an order system, a payment system and a loyalty program. Applications need to read that profile frequently, and the data needs to be reasonably up to date.

It's easy enough to write a join. Keeping the result of that join up to date as records in different databases are inserted, updated or deleted takes considerably more work.

A common approach is to use CDC connectors, Kafka, Flink and a database to store the results. We've seen this architecture at quite a few companies. It works, but there are a lot of components to deploy, monitor and troubleshoot.

We wanted something simpler for this particular workload.

![Traditional streaming stack vs. Tapstate](docs/assets/stack-comparison.png)

Tapstate is designed specifically for maintaining materialized business entities from operational databases. If you're doing general-purpose event streaming, complex event processing or window-based analytics, Kafka and Flink may still be the better tools.

[Tapstate vs. a traditional streaming stack](https://tapstate.dev/docs/overview/vs-streaming-stack)

## How it works

Tapstate reads the existing data from your source databases and then follows their change logs.

You define how the data should be transformed and how records from different tables relate to each other. The engine processes changes incrementally and updates the affected documents in the state store.

One of the operators we use quite a lot is `Nest`. It lets you build documents with nested objects and arrays from related records, including records coming from different databases.

For example, a customer document might contain:

```json
{
  "customer_id": 1001,
  "name": "Alice",
  "loyalty_level": "gold",
  "orders": [
    {
      "order_id": 501,
      "amount": 120,
      "status": "shipped"
    },
    {
      "order_id": 502,
      "amount": 85,
      "status": "pending"
    }
  ]
}
```

When the status of order 502 changes, Tapstate updates the corresponding customer document. Your application doesn't have to query the order database and join the results again.

You can read more about [how Nest works](docs/nest/README.md).

## Keeping the data correct

One of the harder problems we've encountered with CDC pipelines is knowing whether the data at the destination is actually correct.

A pipeline can be running with no errors, yet some records may be missing. A missed source change, a failed write or an issue during recovery can leave the destination out of sync for a long time without anyone noticing.

This is particularly difficult when the destination contains documents assembled from several source tables.

An area we're actively working on is verifying the materialized state against the original data, identifying discrepancies and repairing the affected records where it is safe to do so.

Some basic validation capabilities are already in place. Continuous verification and repair of more complex joined and nested views are still under development.

We consider this an important part of the engine, especially for applications where incorrect data can affect actual business decisions.

## What people can use it for

- Customer profiles built from CRM, orders, payments and loyalty systems.
- Order tracking across sales, warehouse and shipping databases.
- Inventory views across stores and warehouses.
- Read models for applications that currently query several backend systems.
- Providing current business data to AI agents.

The last one has become increasingly interesting to us. An AI agent handling a customer inquiry often needs information from several operational systems. Giving it access to an already assembled customer document can save a lot of database queries and tool calls.

We refer to this shared collection of live business data as an Operational State Layer.

## Current status

Tapstate is still in alpha. Here is what is available today.

| | Supported |
|---|---|
| Source databases | MySQL, PostgreSQL, Oracle, SQL Server, MongoDB |
| Preview connectors | Db2 LUW, IBM i (AS/400) |
| Transformations | Filter, map, join (including N:1), unwind, nest |
| Target database | MongoDB and MongoDB Atlas |
| Pipeline configuration | Web UI, YAML (`.tap.yml`), CLI and MCP |
| Monitoring | Pipeline status, metrics and logs |

Some things we haven't finished yet:

- Production-grade high availability.
- Exactly-once delivery. The current engine uses at-least-once delivery.
- Advanced state verification and repair.
- A dedicated API and subscription mechanism for consuming materialized state.
- Support for additional state stores.

For now, applications should read the materialized data directly from MongoDB. The MCP server is used to configure and operate Tapstate itself.

## Documentation

- [Quickstart](https://tapstate.dev/docs/overview/quickstart)
- [Architecture](https://tapstate.dev/docs/overview/architecture)
- [Connectors](https://tapstate.dev/docs/connectors)
- [Pipeline definition and DSL](https://tapstate.dev/docs/concepts/dsl)
- [Transformation operators](https://tapstate.dev/docs/reference/transforms)
- [Storage configuration](docs/storage/README.md)
- [Monitoring pipelines](https://tapstate.dev/docs/guides/observe-a-pipeline)
- [MCP integration](https://tapstate.dev/docs/reference/mcp)

## Contributing

We're still relatively early in the development of Tapstate, and there are quite a few areas where we'd appreciate feedback, particularly around CDC, incremental computation and data consistency.

If you've built something similar using Kafka, Flink or other streaming systems, we'd be interested in hearing about your experience.

Feel free to open an issue if you run into a problem or have an idea. See [CONTRIBUTING.md](CONTRIBUTING.md) if you'd like to contribute code, and [SECURITY.md](SECURITY.md) for reporting security issues.

## License

Apache License 2.0.

Tapstate is developed by the team behind [TapData](https://tapdata.io).
