package io.tapstate.benchmarks.cases;

import io.tapstate.benchmarks.PerfCase;

@PerfCase(
        id = "nest.live.player360.step",
        version = 1,
        description = "Step PostgreSQL and MySQL CDC through a nested, rolled-up player document, drain a burst and verify it.",
        group = "nest", operators = {"filter", "map", "nest"},
        phase = "cdc", mode = "live-latency", profile = "standard", profileVersion = 1,
        source = "postgres", target = "mongodb", environments = {"single-node-op"},
        purposes = {"throughput", "latency", "correctness"}, workload = "stepped-arrival-rate",
        dataFeatures = {"multi-input", "stateful", "fanout", "rollup", "soft-delete", "key-move"},
        spec = "specs/nest-player360-step.json"
)
final class Player360Cases {}
