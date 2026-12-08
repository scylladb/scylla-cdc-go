# scylla-cdc-go

Package scyllacdc is a library that helps develop applications that react
to changes from Scylla's CDC.

It is recommended to get familiar with the Scylla CDC documentation first
in order to understand the concepts used in the documentation of scyllacdc:
https://docs.scylladb.com/using-scylla/cdc/

## Documentation

For an explanation how to use the library, please look at the [godoc documenation](https://godoc.org/github.com/scylladb/scylla-cdc-go).

This repository also includes two [example programs](examples).

## Choosing the confidence window

See [AdvancedReaderConfig.ConfidenceWindowSize](https://pkg.go.dev/github.com/scylladb/scylla-cdc-go#AdvancedReaderConfig.ConfidenceWindowSize)
for how the reader uses this window and how to size it. Before shortening it,
account for past-dated explicit write timestamps as well as the base-table
write timeout and clock skew. The timeout helps bound visibility only when
write and reader consistency levels overlap in the reader's DC (W + R > RF);
otherwise late replica writes can remain invisible beyond the timeout.

## Tables migrated from vnodes to tablets

ScyllaDB can migrate a keyspace from vnodes to tablets. After the migration is
finalized, each CDC table of the keyspace switches to its own tablet streams:
its changes before the switch are in the streams of the vnode-based CDC
generations, and later ones in its tablet streams. The switch is the table's
first timestamp in `system.cdc_timestamps` after a timestamp at the unix epoch.

A `Reader` of a single table follows the table through the migration. It reads
the vnode-based generations up to the switch, and then the tablet streams, the
way it moves from one generation to the next. This works whether the reader
runs during the migration or starts after it, from saved progress or from a
start time before the switch. Once the switch is older than the table's CDC
TTL, the server can stop listing the timestamp at the unix epoch, and a reader
started then reads only the tablet streams.

Such a reader looks the table up in `system.cdc_timestamps` at each generation
fetch. On servers that have this table, until the switch has started, a reader
of tables that use or used vnodes takes a new generation only once the
generation has started, so that it sees the switch before the generations after
it. This doesn't delay reading as long as generation fetches succeed,
`PostGenerationFetchDelay` plus the time a fetch takes is shorter than
`ConfidenceWindowSize`, as with the defaults, and the reader's clock is in sync
with the cluster.

A `Reader` of several tables reads only the vnode-based generations. When one
of its tables is migrated, it stops with `ErrTableMigratedToTablets`, and
`NewReader` refuses to create it again. Before migrating a keyspace, read each
of its CDC tables with a `Reader` of its own, with progress saved apart from
the other readers. The documentation of `ErrTableMigratedToTablets` describes
how to split a reader that has already stopped.

If a generation or the switch becomes visible to the reader only after it has
moved past it, for example because the node that answers lags behind the
cluster, the reader stops with `ErrGenerationBoundaryMissed` instead of
skipping changes. Its documentation describes how to resume.

## Replicator consistency

The `replicator`, `replicator-aws-sns`, and `replicator-gcp-pub` examples default
`--read-consistency` and `--write-consistency` to `local_quorum`. They also accept
`one`, `quorum`, and `all`, case-insensitively. An empty or unsupported value uses
`local_quorum`; unsupported values produce a warning. To retain the previous
replicator defaults, explicitly pass `--read-consistency=one` and
`--write-consistency=one`.

In the ordinary replicator, `--write-consistency` controls destination data
writes. In the SNS and Pub/Sub examples, it controls reads and writes of the CQL
progress table; it does not configure the cloud service. The ordinary replicator's
progress table inherits its destination session's consistency instead.

`LOCAL_QUORUM` refers to the coordinator's datacenter. These example programs do
not pin source, destination, or progress sessions to a datacenter. Before using
them with multiple datacenters, configure each session's host-selection policy
for the intended datacenter and disable cross-datacenter failover, for example:

```go
cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(
    gocql.DCAwareRoundRobinPolicy(localDC, gocql.HostPolicyOptionDisableDCFailover),
)
```

Choose `localDC` separately for each cluster from the deployment configuration,
and ensure the queried keyspaces have replicas there. Reads and writes that
require overlapping local quorums must use the same datacenter. Disabling
cross-datacenter failover trades availability during a local outage for a fixed
local consistency scope. Explicit `quorum` uses a cross-datacenter quorum when
that behavior is required. A driver update that changes session defaults also
affects inherited progress-table and direct metadata queries.
