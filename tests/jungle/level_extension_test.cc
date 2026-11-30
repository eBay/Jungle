/************************************************************************
Copyright 2017-2019 eBay Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
**************************************************************************/

#include "jungle_test_common.h"

#include "internal_helper.h"
#include "table_file.h"

#include <algorithm>
#include <fstream>
#include <numeric>
#include <random>

#include <stdio.h>

namespace level_extension_test {

int flushed_tombstone_bloom_filter_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 1;
    config.nextLevelExtension = true;
    config.bloomFilterBitsPerUnit = 10;
    config.autoLogFlush = false;

    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, filename, config));
    jungle::SizedBuf key("victim"), old_value("old value");
    jungle::FlushOptions flush;
    flush.beyondLastSync = true;
    CHK_Z(db->set(jungle::KV(key, old_value)));
    CHK_Z(db->flushLogs(flush));
    CHK_Z(db->compactL0(jungle::CompactOptions(), 0));
    CHK_Z(db->del(key));

    auto check_deleted = [&]() -> int {
        jungle::SizedBuf value;
        jungle::SizedBuf::Holder h_value(value);
        CHK_EQ(jungle::Status::KEY_NOT_FOUND, db->get(key, value).getValue());
        jungle::Record rec;
        jungle::Record::Holder h_rec(rec);
        CHK_EQ(jungle::Status::KEY_NOT_FOUND, db->getRecordByKey(key, rec).getValue());
        CHK_Z(db->getRecordByKey(key, rec, true));
        CHK_TRUE(rec.isDel());
        return 0;
    };
    CHK_Z(check_deleted());
    CHK_Z(db->flushLogs(flush)); // The tombstone is in L0, its insertion in L1.
    CHK_Z(check_deleted());
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(check_deleted());

    jungle::DBStatsOptions stats_opts;
    stats_opts.getTableHierarchy = true;
    jungle::DBStats stats;
    CHK_Z(db->getStats(stats, stats_opts));
    CHK_EQ(1, stats.tableHierarchy[0].size());
    std::string filter = jungle::TableFile::getTableFileName(
        filename, 0, stats.tableHierarchy[0].front().tableIdx) + ".bf";
    CHK_Z(jungle::DB::close(db));

    // A version 0 filter for a table containing only a tombstone had no bits set.
    {
        jungle::SizedBuf legacy(2 * sizeof(uint32_t) + 1);
        jungle::SizedBuf::Holder h_legacy(legacy);
        jungle::RwSerializer writer(legacy);
        CHK_Z(writer.putU32(0));
        CHK_Z(writer.putU32(1));
        CHK_Z(writer.putU8(0));
        std::ofstream out(filter, std::ios::binary | std::ios::trunc);
        out.write(reinterpret_cast<const char*>(legacy.data), legacy.size);
        out.close();
        CHK_TRUE(out.good());
    }
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(check_deleted());
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int next_level_basic_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    const char V_FMT[] = "v%0100zu";

    // Write even numbers.
    CHK_Z(_set_keys(db, 0, NUM, 2, "k%06zu", V_FMT));

    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Do L0 compaction.
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Write odd numbers.
    CHK_Z(_set_keys(db, 1, NUM, 2, "k%06zu", V_FMT));

    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Point query check.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));

    // Range query check.
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    // Compact more.
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        TestSuite::setInfo("ii=%zu", ii);
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Check again.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    // Close and re-open.
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Check again.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    // Now L1 compaction (split).
    CHK_Z( db->splitLevel(c_opt, 1) );

    // Check again.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

struct WorkerArgs : TestSuite::ThreadArgs {
    enum CompactionType {
        INTERLEVEL = 0x0,
        INPLACE = 0x1,
        SPLIT = 0x2,
        MERGE = 0x3,
        L0 = 0x4,
    };

    WorkerArgs()
        : db(nullptr)
        , type(INTERLEVEL)
        , hashNum(0)
        , ignoreThreshold(false)
        {}
    jungle::DB* db;
    CompactionType type;
    size_t hashNum;
    bool ignoreThreshold;
    jungle::Status expResult;
};

int compaction_worker(TestSuite::ThreadArgs* t_args) {
    WorkerArgs* args = static_cast<WorkerArgs*>(t_args);
    jungle::CompactOptions c_opt;
    c_opt.ignoreThreshold = args->ignoreThreshold;
    jungle::Status s;
    switch (args->type) {
    case WorkerArgs::INTERLEVEL:
        s = args->db->compactLevel(c_opt, 1);
        break;
    case WorkerArgs::INPLACE:
        s = args->db->compactInplace(c_opt, 1);
        break;
    case WorkerArgs::SPLIT:
        s = args->db->splitLevel(c_opt, 1);
        break;
    case WorkerArgs::MERGE:
        s = args->db->mergeLevel(c_opt, 1);
        break;
    case WorkerArgs::L0:
        s = args->db->compactL0(c_opt, args->hashNum);
        break;
    default: break;
    }

    CHK_EQ( args->expResult, s );
    return 0;
}

int interlevel_compaction_cancel_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    const char V_FMT_ORIG[] = "vo%0100zu";
    const char V_FMT[] = "v%0100zu";

    // Write KVs.
    CHK_Z(_set_keys(db, 0, NUM, 1, "k%06zu", V_FMT_ORIG));

    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Do L0 compaction.
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Do initial interlevel compaction to extend level.
    CHK_Z( db->compactLevel(c_opt, 1) );

    // Write more keys.
    CHK_Z(_set_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Set delay for split.
    jungle::DebugParams d_params;
    // 150 ms per record.
    d_params.compactionDelayUs = 150*1000;
    jungle::setDebugParams(d_params);

    // Inter-level compaction.
    WorkerArgs w_args;
    w_args.db = db;
    w_args.type = WorkerArgs::INTERLEVEL;
    w_args.expResult = jungle::Status::COMPACTION_CANCELLED;
    TestSuite::ThreadHolder h(&w_args, compaction_worker, nullptr);
    TestSuite::sleep_sec(1, "wait for worker to start");

    // Close DB, it should cancel the split.
    CHK_Z(jungle::DB::close(db));
    h.join();
    CHK_Z(h.getResult());

    CHK_Z(jungle::DB::open(&db, filename, config));

    // Check.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    // Again, set delay to 2nd phase at this time.
    d_params.compactionDelayUs = 0;
    d_params.compactionItrScanDelayUs = 150*1000;
    jungle::setDebugParams(d_params);

    w_args.db = db;
    w_args.type = WorkerArgs::INTERLEVEL;
    w_args.expResult = jungle::Status::COMPACTION_CANCELLED;
    TestSuite::ThreadHolder h2(&w_args, compaction_worker, nullptr);
    TestSuite::sleep_sec(1, "wait for worker to start");

    // Close DB, it should cancel the split.
    CHK_Z(jungle::DB::close(db));
    h2.join();
    CHK_Z(h2.getResult());

    CHK_Z(jungle::DB::open(&db, filename, config));

    // Check.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    // Inter-level compaction should succeed even after cancel.
    d_params.compactionItrScanDelayUs = 0; // Cancel delay.
    jungle::setDebugParams(d_params);
    CHK_Z( db->compactLevel(c_opt, 1) );

    // Check again.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int inplace_compaction_cancel_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    config.minFileSizeToCompact = 128 * 1024;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    const char V_FMT[] = "v%0100zu";

    // Write KVs.
    CHK_Z(_set_keys(db, 0, NUM, 1, "k%06zu", V_FMT));

    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Do L0 compaction.
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Write more KVs, flush, and compact to L1,
    // in order to make stale data for in-place compaction.
    CHK_Z(_set_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) CHK_Z(db->compactL0(c_opt, ii));

    // Set delay for split.
    jungle::DebugParams d_params;
    // 150 ms per record.
    d_params.compactionDelayUs = 150*1000;
    jungle::setDebugParams(d_params);

    // Inter-level compaction.
    WorkerArgs w_args;
    w_args.db = db;
    w_args.type = WorkerArgs::INPLACE;
    w_args.expResult = jungle::Status::COMPACTION_CANCELLED;
    TestSuite::ThreadHolder h(&w_args, compaction_worker, nullptr);
    TestSuite::sleep_sec(1, "wait for worker to start");

    // Close DB, it should cancel the split.
    CHK_Z(jungle::DB::close(db));
    h.join();
    CHK_Z(h.getResult());

    // NOTE: In-place compaction doesn't have 2nd phase iteration.

    CHK_Z(jungle::DB::open(&db, filename, config));

    // Check.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    // In-place compaction should succeed even after cancel.
    d_params.compactionDelayUs = 0; // Cancel delay.
    jungle::setDebugParams(d_params);
    CHK_Z( db->compactInplace(c_opt, 1) );

    // Check again.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int split_cancel_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    const char V_FMT[] = "v%0100zu";

    // Write KVs.
    CHK_Z(_set_keys(db, 0, NUM, 1, "k%06zu", V_FMT));

    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Do L0 compaction.
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Set delay for split.
    jungle::DebugParams d_params;
    d_params.compactionDelayUs = 0;
    d_params.compactionItrScanDelayUs = 150*1000;
    jungle::setDebugParams(d_params);

    WorkerArgs w_args;
    w_args.db = db;
    w_args.type = WorkerArgs::SPLIT;
    w_args.expResult = jungle::Status::COMPACTION_CANCELLED;
    TestSuite::ThreadHolder h2(&w_args, compaction_worker, nullptr);
    TestSuite::sleep_sec(1, "wait for worker to start");

    // Close DB, it should cancel the split.
    CHK_Z(jungle::DB::close(db));
    h2.join();
    CHK_Z(h2.getResult());

    CHK_Z(jungle::DB::open(&db, filename, config));

    // Check.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    // Split should succeed even after cancel.
    d_params.compactionItrScanDelayUs = 0; // Cancel delay.
    jungle::setDebugParams(d_params);
    CHK_Z( db->splitLevel(c_opt, 1) );

    // Check again.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int merge_cancel_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.minFileSizeToCompact = 64 * 1024;
    config.maxL0TableSize = 64 * 1024;
    config.maxL1TableSize = 64 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    const char V_FMT[] = "v%0250zu";

    // Write KVs.
    CHK_Z(_set_keys(db, 0, NUM, 1, "k%06zu", V_FMT));

    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Do L0 compaction.
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Delete KVs.
    CHK_Z(_del_keys(db, 0, NUM/2, 1, "k%06zu"));

    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Do L0 compaction.
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // L1 in-place compaction.
    for (size_t ii=0; ii<4; ++ii) {
        db->compactInplace(c_opt, 1);
    }

    // Check.
    CHK_Z(_non_existing_keys(db, 0, NUM/2, 1, "k%06zu"));
    CHK_Z(_get_keys(db, NUM/2, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, NUM/2, NUM-1, 1, "k%06zu", V_FMT));

    // Set delay for merge.
    jungle::DebugParams d_params;
    d_params.compactionItrScanDelayUs = 500*1000;
    d_params.forceMerge = true;
    jungle::setDebugParams(d_params);

    // Merge.
    WorkerArgs w_args;
    w_args.db = db;
    w_args.type = WorkerArgs::MERGE;
    w_args.expResult = jungle::Status::COMPACTION_CANCELLED;
    TestSuite::ThreadHolder h(&w_args, compaction_worker, nullptr);
    TestSuite::sleep_ms(200, "wait for worker to start");

    // Close DB, it should cancel the merge.
    CHK_Z(jungle::DB::close(db));
    h.join();
    CHK_Z(h.getResult());

    CHK_Z(jungle::DB::open(&db, filename, config));

    // Check.
    CHK_Z(_non_existing_keys(db, 0, NUM/2, 1, "k%06zu"));
    CHK_Z(_get_keys(db, NUM/2, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, NUM/2, NUM-1, 1, "k%06zu", V_FMT));

    // Merge should succeed even after cancel.
    d_params.compactionItrScanDelayUs = 0; // Cancel delay.
    jungle::setDebugParams(d_params);
    CHK_Z( db->mergeLevel(c_opt, 1) );

    // Check again.
    CHK_Z(_non_existing_keys(db, 0, NUM/2, 1, "k%06zu"));
    CHK_Z(_get_keys(db, NUM/2, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, NUM/2, NUM-1, 1, "k%06zu", V_FMT));

    // Merge should fail if we clear force flag.
    d_params.forceMerge = false;
    jungle::setDebugParams(d_params);
    CHK_GT( 0, db->mergeLevel(c_opt, 1) );

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int single_file_compaction_cancel_mode_change_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB with non-level-extension mode.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = false;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    const char V_FMT[] = "v%0100zu";

    // Write KVs.
    CHK_Z(_set_keys(db, 0, NUM, 1, "k%06zu", V_FMT));

    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Set delay for split.
    jungle::DebugParams d_params;
    // 10 ms per record.
    d_params.compactionDelayUs = 10*1000;
    jungle::setDebugParams(d_params);

    // L0 compaction.
    WorkerArgs w_args;
    w_args.db = db;
    w_args.type = WorkerArgs::L0;
    w_args.expResult = jungle::Status::COMPACTION_CANCELLED;
    TestSuite::ThreadHolder h(&w_args, compaction_worker, nullptr);
    TestSuite::sleep_sec(1, "wait for worker to start");

    // Close DB, it should cancel the split.
    CHK_Z(jungle::DB::close(db));
    h.join();
    CHK_Z(h.getResult());

    // Open DB with level-extension mode.
    config.nextLevelExtension = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Check.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    // Remove delay.
    d_params.compactionDelayUs = 0;
    jungle::setDebugParams(d_params);

    // Inter-level compaction should succeed even after cancel.
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z( db->compactL0(c_opt, ii) );
    }

    // Check again.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    // Close & reopen.
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Check again.
    CHK_Z(_get_keys(db, 0, NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, NUM-1, 1, "k%06zu", V_FMT));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int dual_file_compaction_cancel_mode_change_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB with non-level-extension mode.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = false;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 5000;
    const char V_FMT[] = "v%0100zu";

    // Write KVs.
    CHK_Z(_set_keys(db, 0, NUM, 1, "k%06zu", V_FMT));

    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Do L0 compaction.
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Write more KVs.
    CHK_Z(_set_keys(db, NUM, 2*NUM, 1, "k%06zu", V_FMT));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Set delay for split.
    jungle::DebugParams d_params;
    // 10 ms per record.
    d_params.compactionDelayUs = 10*1000;
    jungle::setDebugParams(d_params);

    // L0 compaction.
    WorkerArgs w_args;
    w_args.db = db;
    w_args.type = WorkerArgs::L0;
    w_args.expResult = jungle::Status::COMPACTION_CANCELLED;
    TestSuite::ThreadHolder h(&w_args, compaction_worker, nullptr);
    TestSuite::sleep_sec(1, "wait for worker to start");

    // Close DB, it should cancel the split.
    CHK_Z(jungle::DB::close(db));
    h.join();
    CHK_Z(h.getResult());

    // Open DB with level-extension mode.
    config.nextLevelExtension = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Check.
    CHK_Z(_get_keys(db, 0, 2*NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, 2*NUM-1, 1, "k%06zu", V_FMT));

    // Remove delay.
    d_params.compactionDelayUs = 0;
    jungle::setDebugParams(d_params);

    // Inter-level compaction should succeed even after cancel.
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z( db->compactL0(c_opt, ii) );
    }

    // Check again.
    CHK_Z(_get_keys(db, 0, 2*NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, 2*NUM-1, 1, "k%06zu", V_FMT));

    // Close & reopen.
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Check again.
    CHK_Z(_get_keys(db, 0, 2*NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, 2*NUM-1, 1, "k%06zu", V_FMT));

    // Compact L0.
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z( db->compactL0(c_opt, ii) );
    }

    // Check again.
    CHK_Z(_get_keys(db, 0, 2*NUM, 1, "k%06zu", V_FMT));
    CHK_Z(_iterate_keys(db, 0, 2*NUM-1, 1, "k%06zu", V_FMT));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int seq_itr_test(bool with_opened_itr) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB with non-level-extension mode.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 2000;
    const char K_FMT[] = "k%06zu";
    const char V_FMT[] = "%08zu_v%0100zu";

    std::vector<size_t> key_arr(NUM);
    std::iota(key_arr.begin(), key_arr.end(), 0);

    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(key_arr.begin(), key_arr.end(), g);

    // Write KVs.
    size_t seqnum = 0;
    char key_raw[256];
    char val_raw[256];
    for (size_t ii=0; ii<NUM; ++ii) {
        size_t idx = key_arr[ii];
        sprintf(key_raw, K_FMT, idx);
        sprintf(val_raw, V_FMT, ++seqnum, idx);
        db->set( jungle::KV(key_raw, val_raw) );
        if (ii % (NUM / 10) == 0) {
            CHK_Z(db->sync(false));
        }
    }
    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Open an iterator and keep it to block table file removal.
    jungle::Iterator initial_itr;
    if (with_opened_itr) {
        CHK_Z(initial_itr.initSN(db));
    }

    auto initial_itr_check = [&s, NUM, &initial_itr]() -> int {
        size_t count = 0;
        initial_itr.gotoBegin();
        do {
            jungle::Record rec;
            jungle::Record::Holder h(rec);
            s = initial_itr.get(rec);
            if (!s) break;

            count++;
            std::string val_seq = rec.kv.value.toString().substr(0, 8);
            uint64_t cur_seq = std::atol(val_seq.c_str());
            CHK_EQ(count, cur_seq);
        } while (initial_itr.next().ok());
        CHK_EQ(NUM, count);
        return 0;
    };
    if (with_opened_itr) {
        CHK_Z(initial_itr_check());
    }

    // L0 -> L1 compaction.
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }
    if (with_opened_itr) {
        CHK_Z(initial_itr_check());
    }

    // Write more KVs (even numbers).
    for (size_t ii=0; ii<NUM; ii+=2) {
        size_t idx = key_arr[ii];
        sprintf(key_raw, K_FMT, idx);
        sprintf(val_raw, V_FMT, ++seqnum, idx);
        db->set( jungle::KV(key_raw, val_raw) );
        if (ii % (NUM / 10) == 0) {
            CHK_Z(db->sync(false));
        }
    }
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    if (with_opened_itr) {
        CHK_Z(initial_itr_check());
    }

    {   // Do seq iteration.
        jungle::Iterator itr;
        itr.initSN(db);
        size_t count = 0;
        do {
            jungle::Record rec;
            jungle::Record::Holder h(rec);
            s = itr.get(rec);
            if (!s) break;

            count++;
            std::string val_seq = rec.kv.value.toString().substr(0, 8);
            uint64_t cur_seq = std::atol(val_seq.c_str());
            CHK_EQ(count, cur_seq);

        } while (itr.next().ok());
        CHK_Z(itr.close());
        CHK_EQ( NUM * 3 / 2, count );
    }

    // Write more KVs (odd numbers).
    for (size_t ii=1; ii<NUM; ii+=2) {
        size_t idx = key_arr[ii];
        sprintf(key_raw, K_FMT, idx);
        sprintf(val_raw, V_FMT, ++seqnum, idx);
        db->set( jungle::KV(key_raw, val_raw) );
    }
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    if (with_opened_itr) {
        CHK_Z(initial_itr_check());
    }

    auto seq_check = [&s, NUM, db]() -> int {
        jungle::Iterator itr;
        itr.initSN(db);
        uint64_t prev_seq = 0;
        size_t count = 0;
        do {
            jungle::Record rec;
            jungle::Record::Holder h(rec);
            s = itr.get(rec);
            if (!s) break;

            count++;
            std::string val_seq = rec.kv.value.toString().substr(0, 8);
            uint64_t cur_seq = std::atol(val_seq.c_str());
            CHK_GT(cur_seq, prev_seq);
            prev_seq = cur_seq;
        } while (itr.next().ok());
        CHK_Z(itr.close());
        CHK_GTEQ(count, NUM);
        return 0;
    };

    // Do L0 -> L1 compaction, and check in between.
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(seq_check());
        CHK_Z(db->compactL0(c_opt, ii));
        if (with_opened_itr) {
            CHK_Z(initial_itr_check());
        }
    }
    // Final check.
    CHK_Z(seq_check());

    if (with_opened_itr) {
        CHK_Z(initial_itr.close());
    }
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int snapshot_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db = nullptr;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB with non-level-extension mode.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 2000;
    const char K_FMT[] = "k%06zu";
    const char V_FMT[] = "%08zu_v%0100zu";

    std::vector<size_t> key_arr(NUM);
    std::iota(key_arr.begin(), key_arr.end(), 0);

    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(key_arr.begin(), key_arr.end(), g);

    // Write KVs.
    size_t seqnum = 0;
    char key_raw[256];
    char val_raw[256];
    for (size_t ii=0; ii<NUM; ++ii) {
        size_t idx = key_arr[ii];
        sprintf(key_raw, K_FMT, idx);
        sprintf(val_raw, V_FMT, ++seqnum, idx);
        db->set( jungle::KV(key_raw, val_raw) );
    }
    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // L0 -> L1 compaction.
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Write more KVs (even numbers).
    for (size_t ii=0; ii<NUM; ii+=2) {
        size_t idx = key_arr[ii];
        sprintf(key_raw, K_FMT, idx);
        sprintf(val_raw, V_FMT, ++seqnum, idx);
        db->set( jungle::KV(key_raw, val_raw) );
    }
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Open a snapshot (latest one).
    jungle::DB* snap = nullptr;
    CHK_Z(db->openSnapshot(&snap));

    auto snap_check = [&s, NUM, snap]() -> int {
        jungle::Iterator itr;
        itr.initSN(snap);
        size_t count = 0;
        do {
            jungle::Record rec;
            jungle::Record::Holder h(rec);
            s = itr.get(rec);
            if (!s) break;

            count++;
            std::string val_seq = rec.kv.value.toString().substr(0, 8);
            uint64_t cur_seq = std::atol(val_seq.c_str());
            CHK_EQ(count, cur_seq);

        } while (itr.next().ok());
        CHK_Z(itr.close());
        CHK_EQ( NUM * 3 / 2, count );
        return 0;
    };
    CHK_Z(snap_check());

    // Write more KVs (odd numbers).
    for (size_t ii=1; ii<NUM; ii+=2) {
        size_t idx = key_arr[ii];
        sprintf(key_raw, K_FMT, idx);
        sprintf(val_raw, V_FMT, ++seqnum, idx);
        db->set( jungle::KV(key_raw, val_raw) );
    }
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    CHK_Z(snap_check());

    // Do L0 -> L1 compaction, and check in between.
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(snap_check());
        CHK_Z(db->compactL0(c_opt, ii));
    }
    // Final check.
    CHK_Z(snap_check());

    CHK_Z(jungle::DB::close(snap));
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int unbalanced_split_test(bool reversed) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    const char V_FMT[] = "v%0800zu";

    // Write KVs.
    CHK_Z(_set_keys(db, 0, NUM, 1, "k%06zu", V_FMT));

    // Sync & flush.
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // Do L0 compaction.
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Overwrite keys with very small value in range between R1 and R2, and
    // put very big values in range R3 and R4.
    size_t R1 = 0, R2 = 600, R3 = 1000, R4 = 1200;
    if (reversed) {
        R3 = 0;
        R4 = 200;
        R1 = 600;
        R2 = 1200;
    }

    char small_value_str[10];
    jungle::SizedBuf small_value(small_value_str);
    jungle::SizedBuf big_value(5*1024);
    jungle::SizedBuf::Holder h_big_value(big_value);
    char key_str[MAX_TEST_LEN];

    for (size_t ii=R1; ii<R2; ++ii) {
        sprintf(key_str, "k%06zu", ii);
        jungle::SizedBuf key_buf(key_str);
        CHK_Z( db->set( jungle::KV(key_buf, small_value) ) );
    }

    for (size_t ii=R3; ii<R4; ++ii) {
        sprintf(key_str, "k%06zu", ii);
        jungle::SizedBuf key_buf(key_str);
        CHK_Z( db->set( jungle::KV(key_buf, big_value) ) );
    }

    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    CHK_Z(db->splitLevel(c_opt, 1));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int split_cancel_restart_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.numCompactorThreads = 1;
    g_config.numTableWriters = 1;
    g_config.flusherMinRecordsToTrigger = 1000;
    g_config.compactorSleepDuration_ms = 1000;
    jungle::init(g_config);

    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.maxL0TableSize = 1024*1024;
    config.maxL1TableSize = 1024*1024;
    config.minFileSizeToCompact = 128*1024;
    config.compactionFactor = 120;
    config.bloomFilterBitsPerUnit = 10;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    std::string value_str(1000, 'c');
    const size_t NUM = 10000;

    for (size_t ii=0; ii<NUM; ++ii) {
        std::string key = "k" + std::to_string(ii);
        CHK_Z( db->set( jungle::KV(key, value_str) ) );
    }

    // Sync & flush.
    db->sync(false);
    db->flushLogs();

    TestSuite::sleep_sec(3, "wait for L0 -> L1 compaction");

    CHK_Z( jungle::DB::close(db) );

    config.maxL1TableSize = 512*1024;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    // Set delay for compaction.
    jungle::DebugParams d_params;
    d_params.compactionItrScanDelayUs = 100*1000;
    jungle::setDebugParams(d_params);

    TestSuite::sleep_sec(2, "wait for split");

    // Sync & flush.
    db->sync(false);
    db->flushLogs();

    CHK_Z( jungle::DB::close(db) );

    jungle::init(g_config);
    CHK_Z( jungle::DB::open(&db, filename, config) );

    TestSuite::sleep_sec(2, "wait for split");

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int split_prescan_retry_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.numCompactorThreads = 1;
    g_config.numTableWriters = 1;
    g_config.flusherMinRecordsToTrigger = 1000;
    g_config.compactorSleepDuration_ms = 1000;
    jungle::init(g_config);

    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.maxL0TableSize = 1024*1024;
    config.maxL1TableSize = 1024*1024;
    config.minFileSizeToCompact = 128*1024;
    config.compactionFactor = 120;
    config.bloomFilterBitsPerUnit = 10;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    std::string value_str(1000, 'c');
    const size_t NUM = 10000;

    for (size_t ii=0; ii<NUM; ++ii) {
        std::string key = "k" + std::to_string(ii);
        CHK_Z( db->set( jungle::KV(key, value_str) ) );
    }

    // Sync & flush.
    db->sync(false);
    db->flushLogs();

    TestSuite::sleep_sec(3, "wait for L0 -> L1 compaction");

    CHK_Z( jungle::DB::close(db) );

    config.maxL1TableSize = 512*1024;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    // Set debug param.
    jungle::DebugParams d_params;
    d_params.disruptSplit = true;
    jungle::setDebugParams(d_params);

    TestSuite::sleep_sec(3, "wait for split");

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

} using namespace level_extension_test;

int purge_tables_basic_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    size_t NUM_LOG = 100;
    const char K_FMT[] = "k%06zu";
    const char V_FMT[] = "v%0100zu";
    const char V_FMT_NEW[] = "n%0100zu";

    // [0, NUM): L1.
    CHK_Z(_set_keys(db, 0, NUM, 1, K_FMT, V_FMT));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // [NUM, 2*NUM): L0.
    CHK_Z(_set_keys(db, NUM, 2*NUM, 1, K_FMT, V_FMT));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));

    // [2*NUM, 2*NUM + NUM_LOG): log section.
    CHK_Z(_set_keys(db, 2*NUM, 2*NUM + NUM_LOG, 1, K_FMT, V_FMT));
    CHK_Z(db->sync(false));

    // Open an iterator before purge.
    jungle::Iterator itr;
    CHK_Z(itr.init(db));

    // Purge tables.
    CHK_Z(db->purgeTables());

    // Data in tables should be gone, but data in log section should remain.
    CHK_Z(_non_existing_keys(db, 0, 2*NUM, 1, K_FMT));
    CHK_Z(_get_keys(db, 2*NUM, 2*NUM + NUM_LOG, 1, K_FMT, V_FMT));
    CHK_Z(_iterate_keys(db, 2*NUM, 2*NUM + NUM_LOG - 1, 1, K_FMT, V_FMT));

    // The iterator opened before purge should see all the old data.
    {
        char key_str[MAX_TEST_LEN];
        char val_str[MAX_TEST_LEN];
        size_t idx = 0;
        do {
            jungle::Record rec_out;
            jungle::Record::Holder h(rec_out);
            s = itr.get(rec_out);
            if (!s) break;

            TestSuite::setInfo("idx=%zu", idx);
            sprintf(key_str, K_FMT, idx);
            sprintf(val_str, V_FMT, idx);
            CHK_EQ(jungle::SizedBuf(key_str), rec_out.kv.key);
            CHK_EQ(jungle::SizedBuf(val_str), rec_out.kv.value);
            idx++;
        } while (itr.next().ok());
        CHK_EQ(2*NUM + NUM_LOG, idx);
        CHK_Z(itr.close());
    }

    // Flush log section into the new tables.
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    CHK_Z(_non_existing_keys(db, 0, 2*NUM, 1, K_FMT));
    CHK_Z(_get_keys(db, 2*NUM, 2*NUM + NUM_LOG, 1, K_FMT, V_FMT));

    // Write new data (even numbers only), and compact it.
    CHK_Z(_set_keys(db, 0, NUM, 2, K_FMT, V_FMT_NEW));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    auto check_after_purge = [&]() -> int {
        CHK_Z(_get_keys(db, 0, NUM, 2, K_FMT, V_FMT_NEW));
        CHK_Z(_non_existing_keys(db, 1, NUM, 2, K_FMT));
        CHK_Z(_non_existing_keys(db, NUM, 2*NUM, 1, K_FMT));
        CHK_Z(_get_keys(db, 2*NUM, 2*NUM + NUM_LOG, 1, K_FMT, V_FMT));
        CHK_Z(_iterate_keys(db, 0, NUM-2, 2, K_FMT, V_FMT_NEW));
        return 0;
    };
    CHK_Z(check_after_purge());

    // Close and re-open.
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(check_after_purge());

    // Purge again, everything should be gone (log section is empty now).
    CHK_Z(db->purgeTables());
    CHK_Z(_non_existing_keys(db, 0, 2*NUM + NUM_LOG, 1, K_FMT));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(_non_existing_keys(db, 0, 2*NUM + NUM_LOG, 1, K_FMT));

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int purge_tables_during_compaction_test(int type_num) {
    WorkerArgs::CompactionType type = (WorkerArgs::CompactionType)type_num;

    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.minFileSizeToCompact = 64 * 1024;
    config.maxL0TableSize = 64 * 1024;
    config.maxL1TableSize = 64 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    const char K_FMT[] = "k%06zu";
    const char V_FMT[] = "v%0250zu";
    const char V_FMT_NEW[] = "n%0250zu";

    jungle::CompactOptions c_opt;
    CHK_Z(_set_keys(db, 0, NUM, 1, K_FMT, V_FMT));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }
    if (type == WorkerArgs::INTERLEVEL) {
        // Migrate L1 to L2, so that L1 is not the last level.
        CHK_Z(db->compactLevel(c_opt, 1));
    }

    // Write the same keys again, to make stale data.
    CHK_Z(_set_keys(db, 0, NUM, 1, K_FMT, V_FMT));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    if (type != WorkerArgs::L0) {
        for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
            CHK_Z(db->compactL0(c_opt, ii));
        }
    }

    // Set delay.
    jungle::DebugParams d_params;
    switch (type) {
    case WorkerArgs::L0:
        d_params.compactionDelayUs = 1000;
        break;
    case WorkerArgs::SPLIT:
        d_params.compactionDelayUs = 100;
        break;
    case WorkerArgs::MERGE:
        d_params.compactionItrScanDelayUs = 5000;
        d_params.forceMerge = true;
        break;
    default:
        d_params.compactionDelayUs = 5000;
        break;
    }
    jungle::setDebugParams(d_params);

    // Do compaction, and purge tables in the middle.
    WorkerArgs w_args;
    w_args.db = db;
    w_args.type = type;
    w_args.hashNum = 0;
    // For in-place compaction, pick the biggest table as a victim.
    w_args.ignoreThreshold = (type == WorkerArgs::INPLACE);
    // Merge writes to an existing table, which will be just discarded.
    w_args.expResult = (type == WorkerArgs::MERGE)
                       ? jungle::Status::OK
                       : jungle::Status::COMPACTION_CANCELLED;
    TestSuite::ThreadHolder h(&w_args, compaction_worker, nullptr);
    TestSuite::sleep_ms(200, "wait for worker to start");

    CHK_Z(db->purgeTables());
    h.join();
    CHK_Z(h.getResult());

    jungle::setDebugParams(jungle::DebugParams());

    // Purged data should not be resurrected.
    CHK_Z(_non_existing_keys(db, 0, NUM, 1, K_FMT));

    // Write new data (even numbers only), and compact it.
    CHK_Z(_set_keys(db, 0, NUM, 2, K_FMT, V_FMT_NEW));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    auto check_after_purge = [&]() -> int {
        CHK_Z(_get_keys(db, 0, NUM, 2, K_FMT, V_FMT_NEW));
        CHK_Z(_non_existing_keys(db, 1, NUM, 2, K_FMT));
        CHK_Z(_iterate_keys(db, 0, NUM-2, 2, K_FMT, V_FMT_NEW));
        return 0;
    };
    CHK_Z(check_after_purge());

    // Close and re-open.
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(check_after_purge());

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int remove_migrated_tables_with_readers_test(bool do_purge) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    const char K_FMT[] = "k%06zu";
    const char V_FMT[] = "v%0100zu";

    // Write data to L1 (the last level).
    CHK_Z(_set_keys(db, 0, NUM, 1, K_FMT, V_FMT));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Open a snapshot and an iterator.
    jungle::DB* snap = nullptr;
    CHK_Z(db->openSnapshot(&snap));
    jungle::Iterator itr;
    CHK_Z(itr.init(db));

    // Migrate L1 to L2. Tables in L2 share files with the tables in L1,
    // which are still referred to by the snapshot and the iterator.
    CHK_Z(db->compactLevel(c_opt, 1));

    // Remove the migrated tables in L2.
    if (do_purge) {
        CHK_Z(db->purgeTables());
    } else {
        c_opt.ignoreThreshold = true;
        for (size_t ii=0; ii<4; ++ii) {
            CHK_Z(db->compactInplace(c_opt, 2));
        }
        c_opt.ignoreThreshold = false;
    }

    // The iterator and snapshot should still see all the data.
    {
        char key_str[MAX_TEST_LEN];
        char val_str[MAX_TEST_LEN];
        size_t idx = 0;
        do {
            jungle::Record rec_out;
            jungle::Record::Holder h(rec_out);
            s = itr.get(rec_out);
            if (!s) break;

            TestSuite::setInfo("idx=%zu", idx);
            sprintf(key_str, K_FMT, idx);
            sprintf(val_str, V_FMT, idx);
            CHK_EQ(jungle::SizedBuf(key_str), rec_out.kv.key);
            CHK_EQ(jungle::SizedBuf(val_str), rec_out.kv.value);
            idx++;
        } while (itr.next().ok());
        CHK_EQ(NUM, idx);
        CHK_Z(itr.close());
    }
    CHK_Z(_get_keys(snap, 0, NUM, 1, K_FMT, V_FMT));
    CHK_Z(_iterate_keys(snap, 0, NUM-1, 1, K_FMT, V_FMT));
    CHK_Z(jungle::DB::close(snap));

    auto check_db = [&]() -> int {
        if (do_purge) {
            CHK_Z(_non_existing_keys(db, 0, NUM, 1, K_FMT));
        } else {
            CHK_Z(_get_keys(db, 0, NUM, 1, K_FMT, V_FMT));
            CHK_Z(_iterate_keys(db, 0, NUM-1, 1, K_FMT, V_FMT));
        }
        return 0;
    };
    CHK_Z(check_db());

    // Close and re-open.
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(check_db());

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int inplace_compaction_victim_migrated_and_purged_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    // Disable background threads.
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    config.numL0Partitions = 4;
    config.nextLevelExtension = true;
    config.maxL1TableSize = 1024 * 1024;
    config.bloomFilterBitsPerUnit = 10.0;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t NUM = 10000;
    const char K_FMT[] = "k%06zu";
    const char V_FMT[] = "v%0100zu";
    const char V_FMT_NEW[] = "n%0100zu";

    // Write data to L1 (the last level).
    CHK_Z(_set_keys(db, 0, NUM, 1, K_FMT, V_FMT));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    jungle::CompactOptions c_opt;
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    // Right before in-place compaction locks its victim in L1,
    // migrate L1 to L2, and then purge tables.
    bool cb_invoked = false;
    jungle::Status s_migrate, s_purge;
    jungle::DebugParams d_params;
    d_params.inPlaceCompactionBeforeLockCb =
        [&](const jungle::DebugParams::GenericCbParams& pp) {
        if (cb_invoked) return;
        cb_invoked = true;
        s_migrate = db->compactLevel(c_opt, 1);
        s_purge = db->purgeTables();
    };
    jungle::setDebugParams(d_params);
    jungle::DB::enableDebugCallbacks(true);
    DebugCbGuard cb_guard;

    // In-place compaction should be cancelled, as the victim has been
    // migrated and purged.
    jungle::CompactOptions c_opt_inplace;
    c_opt_inplace.ignoreThreshold = true;
    CHK_EQ(jungle::Status::COMPACTION_CANCELLED,
           db->compactInplace(c_opt_inplace, 1).getValue());
    CHK_TRUE(cb_invoked);
    CHK_Z(s_migrate);
    CHK_Z(s_purge);

    jungle::DB::enableDebugCallbacks(false);
    jungle::setDebugParams(jungle::DebugParams());

    // Purged data should not be resurrected.
    CHK_Z(_non_existing_keys(db, 0, NUM, 1, K_FMT));

    // Write new data, and compact it.
    CHK_Z(_set_keys(db, 0, NUM, 2, K_FMT, V_FMT_NEW));
    CHK_Z(db->sync(false));
    CHK_Z(db->flushLogs(jungle::FlushOptions()));
    for (size_t ii=0; ii<config.numL0Partitions; ++ii) {
        CHK_Z(db->compactL0(c_opt, ii));
    }

    auto check_db = [&]() -> int {
        CHK_Z(_get_keys(db, 0, NUM, 2, K_FMT, V_FMT_NEW));
        CHK_Z(_non_existing_keys(db, 1, NUM, 2, K_FMT));
        CHK_Z(_iterate_keys(db, 0, NUM-2, 2, K_FMT, V_FMT_NEW));
        return 0;
    };
    CHK_Z(check_db());

    // Close and re-open.
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(check_db());

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    //ts.options.printTestMessage = true;
    ts.doTest("next level basic test",
              next_level_basic_test);

    ts.doTest("flushed tombstone bloom filter test",
              flushed_tombstone_bloom_filter_test);

    ts.doTest("interlevel compaction cancel test",
              interlevel_compaction_cancel_test);

    ts.doTest("inplace compaction cancel test",
              inplace_compaction_cancel_test);

    ts.doTest("split cancel test",
              split_cancel_test);

    ts.doTest("merge cancel test",
              merge_cancel_test);

    ts.doTest("single file compaction cancel with mode change test",
              single_file_compaction_cancel_mode_change_test);

    ts.doTest("dual file compaction cancel with mode change test",
              dual_file_compaction_cancel_mode_change_test);

    ts.doTest("sequence iterator test",
              seq_itr_test,
              TestRange<bool>({false, true}));

    ts.doTest("snapshot test",
              snapshot_test);

    ts.doTest("unbalanced split test",
              unbalanced_split_test,
              TestRange<bool>({false, true}));

    ts.doTest("split cancel and restart test",
              split_cancel_restart_test);

    ts.doTest("split prescan retry test",
              split_prescan_retry_test);

    ts.doTest("purge tables basic test",
              purge_tables_basic_test);

    ts.doTest("purge tables during compaction test",
              purge_tables_during_compaction_test,
              TestRange<int>({ WorkerArgs::INTERLEVEL,
                               WorkerArgs::INPLACE,
                               WorkerArgs::SPLIT,
                               WorkerArgs::MERGE,
                               WorkerArgs::L0 }));

    ts.doTest("remove migrated tables with readers test",
              remove_migrated_tables_with_readers_test,
              TestRange<bool>({true, false}));

    ts.doTest("inplace compaction victim migrated and purged test",
              inplace_compaction_victim_migrated_and_purged_test);

    return 0;
}

