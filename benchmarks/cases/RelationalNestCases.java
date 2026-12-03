package io.tapstate.benchmarks.cases;

import io.tapstate.benchmarks.PerfCase;

@PerfCase(
        id = "nest.snapshot.banking.deep",
        version = 1,
        description = "Load twelve related PostgreSQL tables into customer documents with four levels of nesting.",
        group = "nest", operators = {"nest"},
        phase = "snapshot", mode = "snapshot", profile = "standard", profileVersion = 1,
        source = "postgres", target = "mongodb", environments = {"single-node-op"},
        purposes = {"throughput"}, workload = "finite-batch",
        dataFeatures = {"multi-input", "stateful", "deep-nesting"}, tags = {"manual-only"},
        spec = "specs/nest-relational-snapshot.json"
)
@PerfCase(
        id = "nest.live.customer360.sustained",
        version = 1,
        description = "Measure sustained PostgreSQL and MySQL CDC across six customer tables, including backlog and drain.",
        group = "nest", operators = {"nest"},
        phase = "cdc", mode = "live-latency", profile = "standard", profileVersion = 1,
        source = "postgres", target = "mongodb", environments = {"single-node-op"},
        purposes = {"throughput", "latency"}, workload = "fixed-arrival-rate",
        dataFeatures = {"multi-input", "stateful", "fanout"}, tags = {"manual-only"},
        spec = "specs/nest-relational-cdc.json"
)
final class RelationalNestCases {}
