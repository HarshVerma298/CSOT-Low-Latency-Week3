# Week 3 — Parallel Tick Aggregator

My submission for the Week-3 challenge: a parallel `aggregator.cpp` that reduces a binary tick stream into a per-symbol aggregate table. The exact fields and semantics are defined in `[AGG_SPEC.md](./AGG_SPEC.md)`; my job was to make the reduction fast across multiple cores without breaking correctness or determinism.

I started from `[samples/aggregator.stub.cpp](./samples/aggregator.stub.cpp)`, which is a correct single-threaded version, and turned it into a parallel map-reduce.

---

## Approach

The core idea is straightforward — split the stream, reduce locally on each thread, merge at the end:

```text
on_init:
    allocate T partial tables (alignas 64)
    reserve thread storage

run:
    reset partials
    spawn T workers
        worker k: pin to core k
                  reduce ticks[n*k/T .. n*(k+1)/T)
                  write into partials[k]
    join
    merge partials into out
```

**Partitioning.** Each thread gets a contiguous chunk of the stream using `lo = n*k/T` and `hi = n*(k+1)/T`. Every tick is handled exactly once.

**Per-thread partials.** Each worker writes only to its own table. That way there is no shared mutable state during the reduce and no data races. The partial tables are wrapped in `alignas(64)` so they do not false-share across cache lines.

**Pinning.** At the start of each worker I call `sched_setaffinity` through a small `pin_to_core(k)` helper, pinning worker `k` to CPU `k`. This keeps the reduction on fixed cores and cuts down scheduler jitter.

**Merge.** After all threads finish, I merge the partial tables into `out` on the main thread. `merge_row` checks `count == 0` before combining min/max so empty rows do not corrupt real values.

I did not use a thread pool — workers are spawned with `std::jthread` at the start of each `run()` and joined before the merge.

---

## What I changed from the stub


|                  | Stub                       | My version                                         |
| ---------------- | -------------------------- | -------------------------------------------------- |
| Threading        | One loop                   | `T` workers via `std::jthread`                     |
| Where results go | Directly into `out`        | Per-thread `partials[k]`, merged at the end        |
| Memory           | Only `num_symbols_` stored | `T` padded partial tables allocated in `on_init()` |
| Pinning          | None                       | `pin_to_core(k)` per worker                        |
| Helpers          | Logic inline in the loop   | `accumulate_tick`, `merge_row`, `pin_to_core`      |


`accumulate_tick` handles the per-tick update on the hot path. `merge_row` combines two symbol rows on the cold path. Both are marked `inline` so the compiler can fold them in at `-O3`.

---

## Build & run

```bash
cmake -B build -DCSOT_AGG_SRC=aggregator.cpp
cmake --build build -j

diff <(./build/agg_runner data/tiny.ticks 2>/dev/null) data/tiny.agg.json

python3 data/gen_ticks.py --accesses 5000000 --seed 42 --out data/large.ticks
./build/agg_runner data/large.ticks
```

To match the judge toolchain:

```bash
cmake -B build-judge -DCSOT_JUDGE_BUILD=ON -DCSOT_AGG_SRC=aggregator.cpp
cmake --build build-judge -j
```

---

## Hardware

- **CPU:** Intel Core Ultra 7 255H
- **Logical CPUs:** 16
- **Judge box:** `c7i.xlarge` (4 vCPUs)

Thread count comes from `std::thread::hardware_concurrency()`, so I get 16 threads locally but the judge will use 4. Laptop numbers are useful for debugging; the board is graded on the judge machine.

---

## Numbers

Tested on `data/large.ticks` (5M ticks, seed 42).

**My parallel aggregator**


| Run | Time     | Throughput      |
| --- | -------- | --------------- |
| 1   | 7.12 ms  | 701.9 M ticks/s |
| 2   | 6.31 ms  | 792.5 M ticks/s |
| 3   | 10.55 ms | 473.7 M ticks/s |
| 4   | 7.07 ms  | 707.0 M ticks/s |
| 5   | 8.41 ms  | 594.4 M ticks/s |


Best local run was ~792 M ticks/s. With judge flags (`CSOT_JUDGE_BUILD=ON`) I saw ~697 M ticks/s. There is noticeable variance between runs on 16 threads — oversubscription on a machine with more logical CPUs than the judge has.

**Single-threaded stub (baseline)**


| Run | Time    | Throughput      |
| --- | ------- | --------------- |
| 1   | 21.3 ms | 234.6 M ticks/s |
| 2   | 21.8 ms | 229.3 M ticks/s |
| 3   | 22.2 ms | 224.8 M ticks/s |


Roughly **3× speedup** over the stub on this machine.

`tiny.ticks` matches `data/tiny.agg.json`. I also ran both streams multiple times and got the same checksum every time, so the output looks deterministic.