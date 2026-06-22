// ============================================================================
//  aggregator.cpp — Week-3 parallel tick aggregator
// ============================================================================

#include "aggregate.hpp"

#include <algorithm>
#include <cstdint>
#include <sched.h>
#include <thread>
#include <vector>

namespace {

inline void pin_to_core(int core) {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(core, &set);
    sched_setaffinity(0, sizeof(set), &set);
}

inline void accumulate_tick(csot::SymbolAgg& row, const csot::AggTick& tick) {
    if (row.count == 0) {
        row.min_price = tick.price;
        row.max_price = tick.price;
    } else {
        if (tick.price < row.min_price) {
            row.min_price = tick.price;
        }
        if (tick.price > row.max_price) {
            row.max_price = tick.price;
        }
    }
    row.count += 1;
    row.sum_price += tick.price;
    row.sum_qty += tick.qty;
}

inline void merge_row(csot::SymbolAgg& dst, const csot::SymbolAgg& src) {
    if (src.count == 0) {
        return;
    }
    if (dst.count == 0) {
        dst = src;
        return;
    }
    dst.count += src.count;
    dst.sum_price += src.sum_price;
    dst.sum_qty += src.sum_qty;
    if (src.min_price < dst.min_price) {
        dst.min_price = src.min_price;
    }
    if (src.max_price > dst.max_price) {
        dst.max_price = src.max_price;
    }
}

struct alignas(64) PartialTable {
    std::vector<csot::SymbolAgg> rows;

    void init(std::uint32_t num_symbols) {
        rows.assign(num_symbols, csot::SymbolAgg{0, 0, 0, 0, 0});
    }

    void reset() {
        std::fill(rows.begin(), rows.end(), csot::SymbolAgg{0, 0, 0, 0, 0});
    }
};

class ParallelAggregator final : public csot::Aggregator {
    std::uint32_t num_symbols_ = 0;
    unsigned num_threads_ = 0;
    std::vector<PartialTable> partials_;
    std::vector<std::jthread> threads_;

public:
    void on_init(std::uint32_t num_symbols) override {
        num_symbols_ = num_symbols;

        num_threads_ = std::thread::hardware_concurrency();
        if (num_threads_ == 0) {
            num_threads_ = 4;
        }

        partials_.resize(num_threads_);
        for (PartialTable& partial : partials_) {
            partial.init(num_symbols_);
        }

        threads_.reserve(num_threads_);
    }

    void run(const csot::AggTick* ticks, std::size_t n,
             csot::SymbolAgg* out) override {
        for (PartialTable& partial : partials_) {
            partial.reset();
        }

        threads_.clear();
        for (unsigned k = 0; k < num_threads_; ++k) {
            const std::size_t lo = n * k / num_threads_;
            const std::size_t hi = n * (k + 1) / num_threads_;
            if (lo >= hi) {
                continue;
            }

            threads_.emplace_back([this, k, ticks, lo, hi]() {
                pin_to_core(static_cast<int>(k));

                csot::SymbolAgg* partial = partials_[k].rows.data();
                for (std::size_t i = lo; i < hi; ++i) {
                    const csot::AggTick& tick = ticks[i];
                    accumulate_tick(partial[tick.symbol_id], tick);
                }
            });
        }

        threads_.clear();

        for (std::uint32_t s = 0; s < num_symbols_; ++s) {
            out[s] = csot::SymbolAgg{0, 0, 0, 0, 0};
        }

        for (const PartialTable& partial : partials_) {
            for (std::uint32_t s = 0; s < num_symbols_; ++s) {
                merge_row(out[s], partial.rows[s]);
            }
        }
    }
};

}  // namespace

extern "C" csot::Aggregator* create_aggregator() {
    return new ParallelAggregator();
}
