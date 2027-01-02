# Benchmark results (2027-01-02T02:15:15+00:00)

Commit `8b936efdd309` · Apple M4 Pro · macOS-27.2.1-arm64-arm-64bit-Mach-O · Docker 29.6.1 (14 CPUs, 8320954368 bytes) · Compose: coordinator (RelWithDebInfo) + 3 workers, 5 slots in total.

Exact nearest-rank percentiles from raw samples, in **milliseconds**. With fewer than 100 samples, p99 is the maximum. Method: [../README.md](../README.md).

## Idle (one job at a time)

| Metric | n | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| Queue wait | 50 | 0.00 | 0.00 | 0.00 | 0.00 |
| Dispatch | 50 | 1.12 | 1.98 | 4.05 | 4.05 |
| Start, cached image | 50 | 139.56 | 150.33 | 174.69 | 174.69 |

## Burst (100 jobs submitted at 436.3/s onto 5 slots)

| Metric | n | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| Queue wait | 100 | 4445.70 | 8875.21 | 9272.79 | 9316.79 |
| Dispatch | 100 | 1.27 | 2.97 | 4.24 | 4.42 |
| Start, cached image | 100 | 5006.55 | 9302.13 | 9648.97 | 9842.45 |

## Cold start (image removed before each job)

| Metric | n | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| Queue wait | 10 | 0.00 | 0.00 | 0.00 | 0.00 |
| Dispatch | 10 | 1.30 | 1.81 | 1.81 | 1.81 |
| Start, pulled image | 10 | 3071.81 | 3258.26 | 3258.26 | 3258.26 |

## Worker crash (`docker kill`: socket closes)

| Metric | n | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| Time to detect (node `dead`) | 5 | 109.88 | 134.16 | 134.16 | 134.16 |
| Time to reassign (attempt 2 sent) | 5 | 110.76 | 135.50 | 135.50 | 135.50 |
| (docker command itself) | 5 | 108.54 | 132.49 | 132.49 | 132.49 |

## Worker hang (`docker pause`: only heartbeats stop)

| Metric | n | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| Time to detect (node `dead`) | 5 | 4816.99 | 4822.80 | 4822.80 | 4822.80 |
| Time to reassign (attempt 2 sent) | 5 | 4817.95 | 4824.19 | 4824.19 | 4824.19 |
| (docker command itself) | 5 | 30.89 | 31.77 | 31.77 | 31.77 |

Failover times are measured by this script from just before the docker command, polling the API every 10 ms, so they include the docker CLI's own latency (last row) and up to one polling interval. Every failover job completed on another worker.
