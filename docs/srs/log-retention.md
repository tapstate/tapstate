---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/srs/log-retention
---

# Shared log retention

Acknowledging yesterday's changes leaves them in the shared log today.
By default, the durable log keeps each event for seven days from its source
timestamp. An event that arrives late may already be old enough to
expire. Acknowledgements record consumer progress and never shorten the window.

The longest applicable Source `srs.retention` setting wins for each shared table. For example,
if two Sources request three and seven days for the same table, the table
keeps seven days. The running capture picks up changes during reconciliation.
Shortening the effective window can make existing events eligible for cleanup
as soon as the new policy takes effect. Extending it protects remaining events.
It cannot restore history already deleted, including before an upgrade.

Cleanup checks for expiry about once a minute when caught up. It removes
expired events in sequence order and stops at the first unexpired event,
even when a later event has an older timestamp. Cleanup continues in bounded
rounds during a backlog and can also run with no consumers or after capture
stops. A paused or slow consumer cannot prevent expiry. Legacy events with
a zero timestamp can expire as soon as they reach the head of the log.

Retention alone does not guarantee replay from an arbitrary time. Resume
requires a valid starting point and continuous history. If a required sequence
has been removed, resume reports an expired window. Check the retained history
before choosing a new starting point or planning a fresh load.

## Estimate CACHE space

For each physical table, multiply events per second by average stored bytes
per event and by the effective window in seconds. Sum across tables, counting
shared events once. At 100 events per second and 1 KiB per event, seven days
of fully acknowledged traffic still needs about 57.7 GiB before compression.
Allow extra space for indexes, replication, retained models, traffic spikes,
out-of-order timestamps and cleanup lag.
