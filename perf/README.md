# Performance benchmarks

The benchmarks run a vshard cluster on a single Linux host, with separate
Tarantool processes for storages, routers, and load generators. They measure
requests per second (RPS) and request latency for five operations:

* `callro_get`: read a tuple by its primary key through `vshard.router.callro`.
* `callrw_get`: read the same tuple through `vshard.router.callrw`.
* `callrw_replace`: replace a tuple through `vshard.router.callrw`.
* `callro_echo`: return the supplied key through `vshard.router.callro`.
* `callrw_echo`: return the supplied key through `vshard.router.callrw`.

Echo operations do not access a space. Their requests and responses contain
the key, without a tuple payload.

## Running benchmarks

Run the commands below from the repository root with Tarantool 2.11.0 or newer
in `PATH`. Use the same Tarantool version when comparing results. The runner
loads vshard from the checkout; no installation is needed.

```sh
tarantool --version
tarantool perf/run.lua --help
tarantool perf/run.lua
```

Cluster and workload parameters are command-line options:

| Option | Default | Description |
| ------ | ------- | ----------- |
| `--replicasets N` | 2 | Number of storage replica sets. |
| `--instances-per-replicaset N` | 1 | Storages per replica set, including the master. |
| `--routers N` | 1 | Number of router processes. |
| `--generators N` | 1 | Number of load generator processes. |
| `--fibers-per-generator N` | 256 | Concurrent fibers in each generator. |
| `--bucket-count N` | 3000 | Total number of buckets in the cluster. |
| `--payload-bytes N` | 128 | Size of the tuple's payload field in bytes. |
| `--rows N` | 100000 | Total number of rows in the cluster. |
| `--memtx-memory N` | Tarantool default | Memtx memory in bytes per storage instance. |
| `--duration-seconds N` | 20 | Duration of each measurement in seconds. |
| `--repeat N` | 1 | Measurements per operation. |
| `--seed N` | 1 | Base random seed; each generator adds its zero-based index. |
| `--startup-timeout-seconds N` | 60 | Timeout for setup, warmup, and sync calls. |
| `--rpc-timeout-seconds N` | 5 | Timeout for each workload request. |
| `--operation NAME` | All five operations | Operation to run; repeat to select several. |
| `--no-warmup` | Warmup enabled | Skip requests that warm up every bucket. |
| `--output FILE` | Unique path under `perf/output/` | Final JSON result file. |

Durations and timeouts accept positive fractional seconds. Counts must be
positive integers; payload size and seed can also be zero. The bucket count
must be at least the number of replica sets and no greater than the row count.

`--memtx-memory` accepts a positive integer and applies to all storages, including
replicas. Without it, storages use Tarantool's default memory limit. The dataset
and indexes must fit in storage memory; increasing the payload or row count
may require more memory. For example, to give a storage 1 GiB:

```sh
tarantool perf/run.lua --operation callrw_replace \
  --replicasets 1 --payload-bytes 4096 --memtx-memory 1073741824
```

The total number of storage processes is `replicasets * instances-per-replicaset`.
Each generator uses 256 fibers by default and sends requests to all routers.
Instance addresses are Unix domain socket paths in a unique temporary directory
for each cluster. The directory is removed when the cluster stops. Socket paths
are kept separate from results to avoid the Unix socket path length limit.
Run benchmarks sequentially when comparing performance to avoid competing for
host resources.

Examples of cluster configurations:

```sh
# Router pressure: four storages, one router, four generators.
tarantool perf/run.lua --replicasets 4 --routers 1 --generators 4 \
  --output perf/output/router-pressure.json

# Storage pressure: one storage, four routers, sixteen generators.
tarantool perf/run.lua --replicasets 1 --routers 4 --generators 16 \
  --output perf/output/storage-pressure.json
```

Add `--repeat 3` to measure each operation three times and report mean RPS.
Use `--operation` to select operations in the order they should run. Without
this option, all five operations run in the default order shown above. Unknown
operations and duplicate selections are rejected before starting the cluster.
For example:

```sh
tarantool perf/run.lua \
  --operation callrw_replace --operation callro_get \
  --duration-seconds 60 --fibers-per-generator 128 \
  --rows 500000 --repeat 3
```

The output file and the matching directory without the `.json` suffix must not
already exist. Omit `--output` to get a new output directory for each invocation.

## Measurements

Each operation and repetition starts a fresh cluster and preloads the configured
number of rows (100,000 by default).
By default, each generator warms up routing by sending one request per bucket
through every router, using the operation being measured and `key = bucket_id`.
This touches one key per bucket rather than scanning all rows. The reported
warmup count is the total number of completed requests across all generators.
For example, 3000 buckets, four routers, and one generator produce 12,000 warmup
requests to 3000 distinct keys. The runner waits for replication before measuring.

All generators share a measurement window set by `--duration-seconds` (20 seconds
by default). RPS is the number of successful requests completed within that
window, summed across generators, divided by its duration. Cluster startup,
preloading, warmup, and shutdown are outside the measurement window. Request
errors fail the run.

For repeated measurements, the final result is the arithmetic mean of their
RPS values. Individual measurements are also saved.

Latency is measured in each generator around the request call, including the
round trip through the router and storage and processing the response in the
generator. Only successful requests completed within the measurement window
are included, as with RPS; warmup, errors, and late responses are excluded.
Latencies are rounded to the nearest microsecond and counted in a histogram.
The runner reports min, max, p50, p75, and p99.
Histograms are merged across generators and repetitions before calculating
percentiles; individual percentiles are not averaged. This measures latency
under the configured concurrency: each fiber waits for a response before
sending its next request.

## Results

The runner prints the cluster configuration, progress, and RPS to the console.
At the end, it repeats the cluster configuration and prints a summary table
with RPS and latency in microseconds for every operation and repetition.
For multiple repetitions, `all` rows show mean RPS and latency statistics
for all requests across repetitions.

The final JSON file contains `context` with the configuration and versions, and
`benchmarks` with one entry per operation. `items_per_second` is RPS; `iterations`
and `real_time` are totals across repetitions, with time expressed in seconds.
`items_per_second_min` and `items_per_second_max` are the lowest and highest
RPS across repetitions of that operation. For a single repetition, both equal
`items_per_second`.
The `latency_min_us`, `latency_max_us`, `latency_p50_us`, `latency_p75_us`, and
`latency_p99_us` fields contain latency statistics in microseconds. Histograms
are kept in memory during the run and are not written to the result files.

For `--output perf/output/router-pressure.json`, detailed results are saved in
`perf/output/router-pressure/`:

* `results.json`: run status and results, including failure details if any.
* `controller.log`: runner logs.
* `<operation>/<repetition>/`: individual results, cluster configuration, and
  instance logs.

Successful measurements remove instance data directories and keep the logs.
On failure, the runner prints the error and the last lines of the logs.

SIGTERM may terminate the runner with exit code 0. When automating runs, also
check that the final JSON result was created and can be parsed successfully.

To compare two result files collected with the same configuration:

```sh
tarantool perf/tools/compare.lua \
  --base perf/output/base.json --head perf/output/head.json
```

The comparison shows mean RPS and the min-to-max range of repetitions for both
revisions. The comparator fails if mean base RPS is at least 5% higher than mean
head RPS for any operation.
Reports with an explicit status other than `complete` or benchmark rows with
nonzero errors are rejected. Final reports without these fields are accepted.

All input reports must contain `context.config` and `context.tarantool_version`.
The comparator rejects differences in the Tarantool version or configuration.
The `cases` and `repetitions` configuration fields are excluded because operations
and repetitions can be split across files. The operation names and total number
of repetitions per operation must match between base and head. Dates, branches,
and commit IDs may differ.
