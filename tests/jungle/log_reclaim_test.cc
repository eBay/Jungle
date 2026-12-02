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

#include "crc32.h"
#include "jungle_test_common.h"

#include "internal_helper.h"
#include "libjungle/params.h"

#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <vector>

#include <stdio.h>

namespace log_reclaim_test {

TestSuite::Msg mm;
static const size_t WAIT_MS = 10 * 1000;

int basic_log_reclaim_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t num = 1000;
    _set_keys(db, 0, num, 1, "k%06zu", "v%06zu");

    // Sync.
    CHK_Z(db->sync(false));

    TestSuite::sleep_sec(3, "waiting for reclaiming");

    // Purge.
    CHK_Z( db->flushLogs(jungle::FlushOptions(), 500) );

    // Get min seq number.
    uint64_t min_seqnum = 0;
    CHK_Z(db->getMinSeqNum(min_seqnum));
    CHK_EQ(501, min_seqnum);

    // Point query something.
    for (size_t ii=501; ii<=1000; ii+=171) {
        char key_str[256];
        char val_str[256];
        jungle::KV kv_out;
        CHK_Z(db->getSN(ii, kv_out));

        sprintf(key_str, "k%06zu", ii-1);
        sprintf(val_str, "v%06zu", ii-1);
        jungle::SizedBuf key(key_str);
        jungle::SizedBuf val(val_str);
        CHK_EQ(key, kv_out.key);
        CHK_EQ(val, kv_out.value);
        kv_out.free();
    }

    // Seq iterator.
    jungle::Iterator itr;
    CHK_Z( itr.initSN(db, 751, 900) );
    size_t idx = 750;
    do {
        jungle::Record rec_out;
        s = itr.get(rec_out);
        if (!s) break;

        char key_str[256];
        char val_str[256];
        sprintf(key_str, "k%06zu", idx);
        sprintf(val_str, "v%06zu", idx);
        jungle::SizedBuf key(key_str);
        jungle::SizedBuf val(val_str);
        CHK_EQ(key, rec_out.kv.key);
        CHK_EQ(val, rec_out.kv.value);
        rec_out.free();
        idx++;
    } while (itr.next().ok());
    itr.close();

    TestSuite::sleep_sec(3, "waiting for reclaiming");

    // Purge more.
    CHK_Z( db->flushLogs(jungle::FlushOptions(), 700) );

    // Get min seq number.
    min_seqnum = 0;
    CHK_Z(db->getMinSeqNum(min_seqnum));
    CHK_EQ(701, min_seqnum);

    CHK_Z(jungle::DB::close(db));

    // Offline checking if it is log section mode.
    CHK_TRUE( jungle::DB::isLogSectionMode(filename) );

    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int multi_instances_reclaim_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    std::vector<jungle::DB*> dbs(10);

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    g_config.numTableWriters = 0;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 50;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;

    size_t count = 0;
    for (auto& entry: dbs) {
        jungle::DB*& db = entry;
        CHK_Z( jungle::DB::open( &db,
                                 filename + "_" + std::to_string(count++),
                                 config) );
    }

    size_t num = 1000;
    for (auto& entry: dbs) {
        jungle::DB*& db = entry;
        _set_keys(db, 0, num, 1, "k%06zu", "v%06zu");
    }

    // Sync.
    for (auto& entry: dbs) {
        jungle::DB*& db = entry;
        CHK_Z( db->sync(false) );
    }

    TestSuite::sleep_sec(3, "waiting for reclaiming");

    // Purge.
    for (auto& entry: dbs) {
        jungle::DB*& db = entry;
        CHK_Z( db->flushLogs(jungle::FlushOptions(), 500) );
    }

    // Get min seq number.
    for (auto& entry: dbs) {
        jungle::DB*& db = entry;
        uint64_t min_seqnum = 0;
        CHK_Z(db->getMinSeqNum(min_seqnum));
        CHK_EQ(501, min_seqnum);
    }

    // Point query something.
    for (size_t ii=501; ii<=1000; ii+=171) {
        for (size_t jj=0; jj<10; ++jj) {
            jungle::DB*& db = dbs[jj];
            char key_str[256];
            char val_str[256];
            jungle::KV kv_out;
            jungle::KV::Holder h_kv_out(kv_out);
            if (ii == 843 && jj == 9) {
                int bp = 0; (void)bp;
            }
            s = db->getSN(ii, kv_out);
            if (!s) {
                int bp = 0; (void)bp;
            }

            sprintf(key_str, "k%06zu", ii-1);
            sprintf(val_str, "v%06zu", ii-1);
            jungle::SizedBuf key(key_str);
            jungle::SizedBuf val(val_str);
            CHK_EQ(key, kv_out.key);
            CHK_EQ(val, kv_out.value);
        }
    }

    // Seq iterator.
    for (auto& entry: dbs) {
        jungle::DB*& db = entry;
        jungle::Iterator itr;
        CHK_Z( itr.initSN(db, 751, 900) );
        size_t idx = 750;
        do {
            jungle::Record rec_out;
            s = itr.get(rec_out);
            if (!s) break;

            char key_str[256];
            char val_str[256];
            sprintf(key_str, "k%06zu", idx);
            sprintf(val_str, "v%06zu", idx);
            jungle::SizedBuf key(key_str);
            jungle::SizedBuf val(val_str);
            CHK_EQ(key, rec_out.kv.key);
            CHK_EQ(val, rec_out.kv.value);
            rec_out.free();
            idx++;
        } while (itr.next().ok());
        itr.close();
    }

    TestSuite::sleep_sec(3, "waiting for reclaiming");

    // Purge more.
    for (auto& entry: dbs) {
        jungle::DB*& db = entry;
        CHK_Z( db->flushLogs(jungle::FlushOptions(), 700) );
    }

    // Get min seq number.
    for (auto& entry: dbs) {
        jungle::DB*& db = entry;
        uint64_t min_seqnum = 0;
        CHK_Z(db->getMinSeqNum(min_seqnum));
        CHK_EQ(701, min_seqnum);
    }

    for (auto& entry: dbs) {
        jungle::DB*& db = entry;
        CHK_Z(jungle::DB::close(db));
    }
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int reload_log_in_reclaim_mode_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t num = 1000;
    _set_keys(db, 0, num, 1, "k%06zu", "v%06zu");

    // Sync.
    CHK_Z(db->sync(false));

    // Purge.
    CHK_Z( db->flushLogs(jungle::FlushOptions(), 500) );

    // Close and re-open.
    CHK_Z(jungle::DB::close(db));

    // Offline checking if it is log section mode.
    CHK_TRUE( jungle::DB::isLogSectionMode(filename) );

    CHK_Z(jungle::DB::open(&db, filename, config));

    // Get min seq number.
    uint64_t min_seqnum = 0;
    CHK_Z(db->getMinSeqNum(min_seqnum));
    CHK_EQ(501, min_seqnum);

    // Point query something.
    for (size_t ii=501; ii<=1000; ii+=171) {
        char key_str[256];
        char val_str[256];
        jungle::KV kv_out;
        CHK_Z(db->getSN(ii, kv_out));

        sprintf(key_str, "k%06zu", ii-1);
        sprintf(val_str, "v%06zu", ii-1);
        jungle::SizedBuf key(key_str);
        jungle::SizedBuf val(val_str);
        CHK_EQ(key, kv_out.key);
        CHK_EQ(val, kv_out.value);
        kv_out.free();
    }

    // Seq iterator.
    jungle::Iterator itr;
    CHK_Z( itr.initSN(db, 751, 900) );
    size_t idx = 750;
    do {
        jungle::Record rec_out;
        s = itr.get(rec_out);
        if (!s) break;

        char key_str[256];
        char val_str[256];
        sprintf(key_str, "k%06zu", idx);
        sprintf(val_str, "v%06zu", idx);
        jungle::SizedBuf key(key_str);
        jungle::SizedBuf val(val_str);
        CHK_EQ(key, rec_out.kv.key);
        CHK_EQ(val, rec_out.kv.value);
        rec_out.free();
        idx++;
    } while (itr.next().ok());
    itr.close();

    TestSuite::sleep_sec(3, "waiting for reclaiming");

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int reload_with_empty_files_test_create() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10000;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t num = 100;
    _set_keys(db, 0, num, 1, "k%06zu", "v%06zu");

    // Sync.
    CHK_Z(db->sync(false));

    // Close and re-open.
    CHK_Z(jungle::DB::close(db));

    // Offline checking if it is log section mode.
    CHK_TRUE( jungle::DB::isLogSectionMode(filename) );

    CHK_Z(jungle::DB::open(&db, filename, config));

    _set_keys(db, 0, num, 1, "k%06zu", "v%06zu");

    TestSuite::sleep_sec(60, "kill me now");

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int reload_with_empty_files_test_load() {
    std::string filename = "./bed";

    jungle::Status s;
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10000;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;
    CHK_Z(jungle::DB::open(&db, filename, config));

    uint64_t seq_num_out = 0;
    db->getMaxSeqNum(seq_num_out);
    CHK_EQ(100, seq_num_out);

    size_t num = 100;
    _set_keys(db, 0, num, 1, "k%06zu", "v%06zu");

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    return 0;
}

void async_callback(bool* invoked,
                    EventAwaiter* ea,
                    jungle::Status s,
                    void* ctx)
{
    if (invoked) *invoked = true;
    ea->invoke();
}

int async_sync_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    g_config.numCompactorThreads = 0;
    g_config.numTableWriters = 0;
    g_config.compactorSleepDuration_ms = 1000; // 1 second
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    size_t num = 100;
    _set_keys(db, 0, num, 1, "k%06zu", "v%06zu");

    // Async sync.
    jungle::FlushOptions f_opt;
    f_opt.syncOnly = true;
    f_opt.callFsync = true;

    bool callback_invoked = false;
    EventAwaiter ea;
    CHK_Z( db->flushLogsAsync
               ( f_opt,
                 std::bind( async_callback,
                            &callback_invoked,
                            &ea,
                            std::placeholders::_1,
                            std::placeholders::_2 ),
                 nullptr ) );

    ea.wait_ms(1000 * 5);
    CHK_TRUE( callback_invoked );

    uint64_t seq_num_out = 0;
    CHK_Z( db->getLastSyncedSeqNum(seq_num_out) );
    CHK_EQ( num, seq_num_out );

    // Put more keys.
    _set_keys(db, num, 2 * num, 1, "k%06zu", "v%06zu");

    // They are not synced.
    seq_num_out = 0;
    CHK_Z( db->getLastSyncedSeqNum(seq_num_out) );
    CHK_EQ( num, seq_num_out );

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int crash_after_adding_new_log_file_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    _set_keys(db, 0, 5, 1, "k%06zu", "v%06zu");
    CHK_Z( db->sync(false) );

    _set_keys(db, 5, 25, 1, "k%06zu", "v%06zu");

    // Copy files somewhere.
    jungle::FileMgr::mkdir(filename + "/backup");
    jungle::FileMgr::copy(filename + "/log0000_*", filename + "/backup");

    CHK_Z( jungle::DB::close(db) );

    // Restore and re-open.
    jungle::FileMgr::copy(filename + "/backup/log0000_*", filename + "/");
    CHK_Z( jungle::DB::open(&db, filename, config) );

    uint64_t seq_num_out = 0;
    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( 5, seq_num_out );
    _set_keys(db, 5, 15, 1, "k%06zu", "v%06zu");

    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( 15, seq_num_out );

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::DB::open(&db, filename, config) );

    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( 15, seq_num_out );

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int log_rollback_basic_test(bool sync_before_rollback) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    const size_t N1 = 8, N2 = 15, ROLLBACK = 5;
    _set_keys(db, 0, N1, 1, "k%06zu", "v%06zu");

    if (sync_before_rollback) {
        CHK_Z( db->sync(false) );
    }

    _get_keys(db, 0, N1, 1, "k%06zu", "v%06zu");

    CHK_Z( db->rollback(ROLLBACK) );

    jungle::KV kv_out;
    uint64_t seq_num_out = 0;

    // Check rollback.
    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( ROLLBACK, seq_num_out );
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    for (size_t ii=ROLLBACK+1; ii<=N1; ++ii) CHK_FALSE( db->getSN(ii, kv_out) );

    CHK_Z( db->sync(false) );

    // Even after sync, the results should be the same.
    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( ROLLBACK, seq_num_out );
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    for (size_t ii=ROLLBACK+1; ii<=N1; ++ii) CHK_FALSE( db->getSN(ii, kv_out) );

    // Put more KVs.
    _set_keys(db, ROLLBACK, N2, 1, "k%06zu", "v2_%06zu");

    // Old KVs (rolled-back) shouldn't be visible.
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    _get_keys(db, ROLLBACK, N2, 1, "k%06zu", "v2_%06zu");

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::DB::open(&db, filename, config) );

    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( N2, seq_num_out );
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    _get_keys(db, ROLLBACK, N2, 1, "k%06zu", "v2_%06zu");

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int log_rollback_multi_files_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    const size_t N1 = 55, N2 = 95, ROLLBACK = 25;
    _set_keys(db, 0, N1, 1, "k%06zu", "v%06zu");
    CHK_Z( db->sync(false) );
    _get_keys(db, 0, N1, 1, "k%06zu", "v%06zu");

    CHK_Z( db->rollback(ROLLBACK) );

    jungle::KV kv_out;
    uint64_t seq_num_out = 0;

    // Check rollback.
    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( ROLLBACK, seq_num_out );
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    for (size_t ii=ROLLBACK+1; ii<=N1; ++ii) CHK_FALSE( db->getSN(ii, kv_out) );

    CHK_Z( db->sync(false) );

    // Even after sync, the results should be the same.
    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( ROLLBACK, seq_num_out );
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    for (size_t ii=ROLLBACK+1; ii<=N1; ++ii) CHK_FALSE( db->getSN(ii, kv_out) );

    // Put more KVs.
    _set_keys(db, ROLLBACK, N2, 1, "k%06zu", "v2_%06zu");

    // Old KVs (rolled-back) shouldn't be visible.
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    _get_keys(db, ROLLBACK, N2, 1, "k%06zu", "v2_%06zu");

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::DB::open(&db, filename, config) );

    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( N2, seq_num_out );
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    _get_keys(db, ROLLBACK, N2, 1, "k%06zu", "v2_%06zu");

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int log_rollback_and_reclaim_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    const size_t N1 = 99, N2 = 105, ROLLBACK = 98;
    _set_keys(db, 0, N1, 1, "k%06zu", "v%06zu");

    CHK_Z( db->sync(false) );

    _get_keys(db, 0, N1, 1, "k%06zu", "v%06zu");

    CHK_Z( db->rollback(ROLLBACK) );

    jungle::KV kv_out;
    uint64_t seq_num_out = 0;

    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( ROLLBACK, seq_num_out );
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    for (size_t ii=ROLLBACK+1; ii<=N1; ++ii) CHK_FALSE( db->getSN(ii, kv_out) );

    // Put more KVs.
    _set_keys(db, ROLLBACK, N2, 1, "k%06zu", "v2_%06zu");
    CHK_Z( db->sync(false) );

    // Old KVs (rolled-back) shouldn't be visible.
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    _get_keys(db, ROLLBACK, N2, 1, "k%06zu", "v2_%06zu");

    // Wait for reclaim of old log.
    TestSuite::sleep_ms(1500, "wait for reclaim");

    // Wait one more time.
    TestSuite::sleep_ms(1500, "wait for reclaim");

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int log_rollback_with_concurrent_write_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    const size_t N1 = 99, N2 = 105, ROLLBACK = 98;
    _set_keys(db, 0, N1, 1, "k%06zu", "v%06zu");

    CHK_Z( db->sync(false) );

    _get_keys(db, 0, N1, 1, "k%06zu", "v%06zu");

    // Set delay for compaction.
    jungle::DebugParams d_params;
    d_params.rollbackDelayUs = 1000000; // 1 second delay.
    jungle::setDebugParams(d_params);

    std::thread t_rollback
        ( [db, ROLLBACK]() {
            (void)ROLLBACK;
            db->rollback(ROLLBACK);
        } );

    TestSuite::sleep_us(d_params.rollbackDelayUs / 2, "wait for rollback");

    // Write operations should fail.
    {
        char key_str[256];
        char val_str[256];
        for (size_t ii=ROLLBACK; ii<N2; ii++) {
            sprintf(key_str, "k%06zu", ii);
            sprintf(val_str, "v2_%06zu", ii);
            jungle::SizedBuf key(key_str);
            jungle::SizedBuf val(val_str);
            CHK_FALSE( db->set(jungle::KV(key, val)) );
        }
    }
    CHK_FALSE( db->sync(false) );
    CHK_FALSE( db->syncNoWait(false) );
    CHK_FALSE( db->flushLogsAsync(jungle::FlushOptions(), nullptr, nullptr) );

    if (t_rollback.joinable()) t_rollback.join();

    // After rollback is done, they should succeed.
    // Put more KVs.
    _set_keys(db, ROLLBACK, N2, 1, "k%06zu", "v2_%06zu");
    CHK_Z( db->sync(false) );

    // Old KVs (rolled-back) shouldn't be visible.
    _get_keys(db, 0, ROLLBACK, 1, "k%06zu", "v%06zu");
    _get_keys(db, ROLLBACK, N2, 1, "k%06zu", "v2_%06zu");

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int urgent_reclaim_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 3600;
    config.maxKeepingMemtables = 5;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    const size_t N1  = 200;
    _set_keys(db, 0, N1, 1, "k%06zu", "v%06zu");
    CHK_Z( db->sync(false) );

    _get_keys(db, 0, N1, 1, "k%06zu", "v%06zu");

    TestSuite::sleep_sec(2, "wait for reclaiming..");

    // Read from the beginning, may cause reload and re-purge.
    uint64_t cur_seq = 1;
    for (size_t ii=0; ii<N1; ii++) {
        TestSuite::setInfo("ii=%zu", ii);
        jungle::KV kv_out;
        jungle::KV::Holder h_kv_out(kv_out);
        CHK_Z(db->getSN(cur_seq, kv_out));

        char key_str[256], val_str[256];
        sprintf(key_str, "k%06zu", ii);
        sprintf(val_str, "v%06zu", ii);
        jungle::SizedBuf key_exp(key_str);
        jungle::SizedBuf val_exp(val_str);
        CHK_EQ(key_exp, kv_out.key);
        CHK_EQ(val_exp, kv_out.value);
        cur_seq++;
    }

    TestSuite::sleep_sec(2, "wait for reclaiming..");

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int log_flush_zero_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 60;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    const size_t N1 = 100;
    _set_keys(db, 0, N1, 1, "k%06zu", "v%06zu");
    CHK_Z( db->sync(false) );

    // Flush with 0, should do nothing.
    db->flushLogs(jungle::FlushOptions(), 0);

    uint64_t seq_num_out = 0;
    CHK_Z( db->getMaxSeqNum(seq_num_out) );
    CHK_EQ( N1, seq_num_out );

    // Should fail.
    CHK_NEQ(0, db->getLastFlushedSeqNum(seq_num_out));

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int moving_to_next_log_without_sync_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxLogFileSize = 1024*1024;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 60;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    std::string val_payload(1024, 'x');
    const size_t NUM = 2000;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string key_str = TestSuite::lzStr(6, ii);
        CHK_Z( db->setSN(ii+1, jungle::KV(key_str, val_payload)) );
    }
    // No sync to file, but `log0000_00000001` file should exist.
    CHK_TRUE( TestSuite::exist( filename + "/log0000_00000001" ) );

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int immediate_log_purging_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    g_config.flusherSleepDuration_ms = 3600 * 1000;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.maxKeepingMemtables = 8;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 3600;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    // Create 200 log files.
    const size_t NUM = 2000;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string key_str = TestSuite::lzStr(6, ii);
        std::string val_str = TestSuite::lzStr(6, ii);
        CHK_Z( db->setSN(ii+1, jungle::KV(key_str, val_str)) );
        if (ii % config.maxEntriesInLogFile == 0) {
            CHK_Z( db->sync(false) );
        }
    }

    // Truncate half.
    CHK_Z( db->flushLogs(jungle::FlushOptions(), 1000) );

    // Scan all logs which will cause burst memtable load.
    {
        TestSuite::WorkloadGenerator wg(1000);
        for (size_t ii=1001; ii<NUM; ++ii) {
            jungle::KV kv_out;
            jungle::KV::Holder h(kv_out);
            CHK_Z( db->getSN(ii+1, kv_out) );

            size_t todo = wg.getNumOpsToDo();
            if (!todo) {
                TestSuite::sleep_ms(1);
            }
            wg.addNumOpsDone(1);
        }
    }

    jungle::DBStats stats;
    db->getStats(stats);
    // Number of open Memtables shouldn't exceed `numKeepingMemtables`.
    // But considering some timing issues, we will allow up to 2x.
    TestSuite::_msg("open memtables: %zu\n", stats.numOpenMemtables);
    CHK_SM(stats.numOpenMemtables, 2 * config.maxKeepingMemtables);

    // Close and reopen.
    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::DB::open(&db, filename, config) );

    // Do the same thing.
    {
        TestSuite::WorkloadGenerator wg(1000);
        for (size_t ii=1001; ii<NUM; ++ii) {
            jungle::KV kv_out;
            jungle::KV::Holder h(kv_out);
            CHK_Z( db->getSN(ii+1, kv_out) );

            size_t todo = wg.getNumOpsToDo();
            if (!todo) {
                TestSuite::sleep_ms(1);
            }
            wg.addNumOpsDone(1);
        }
    }

    db->getStats(stats);
    TestSuite::_msg("open memtables: %zu\n", stats.numOpenMemtables);
    CHK_SM(stats.numOpenMemtables, 2 * config.maxKeepingMemtables);

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int frequent_sync_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    g_config.flusherSleepDuration_ms = 3600 * 1000;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.maxKeepingMemtables = 8;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 3600;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    // Create 200 log files, and sync everytime.
    const size_t NUM = 2000;
    for (size_t ii=0; ii<NUM/2; ++ii) {
        std::string key_str = TestSuite::lzStr(6, ii);
        std::string val_str = TestSuite::lzStr(6, ii);
        CHK_Z( db->setSN(ii+1, jungle::KV(key_str, val_str)) );
        CHK_Z( db->sync( (ii % 100 == 0) ) );
    }

    // Close and reopen.
    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::DB::open(&db, filename, config) );

    // Check logs.
    for (size_t ii=0; ii<NUM/2; ++ii) {
        jungle::KV kv_out;
        jungle::KV::Holder h(kv_out);
        CHK_Z( db->getSN(ii+1, kv_out) );
    }

    for (size_t ii=NUM/2; ii<NUM; ++ii) {
        std::string key_str = TestSuite::lzStr(6, ii);
        std::string val_str = TestSuite::lzStr(6, ii);
        CHK_Z( db->setSN(ii+1, jungle::KV(key_str, val_str)) );
        CHK_Z( db->sync( (ii % 100 == 0) ) );
    }

    // Truncate half.
    CHK_Z( db->flushLogs(jungle::FlushOptions(), 1000) );

    // Close and reopen.
    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::DB::open(&db, filename, config) );

    // Check logs.
    for (size_t ii=1001; ii<NUM; ++ii) {
        jungle::KV kv_out;
        jungle::KV::Holder h(kv_out);
        CHK_Z( db->getSN(ii+1, kv_out) );
    }

    for (size_t ii=NUM; ii<NUM*2; ++ii) {
        std::string key_str = TestSuite::lzStr(6, ii);
        std::string val_str = TestSuite::lzStr(6, ii);
        CHK_Z( db->setSN(ii+1, jungle::KV(key_str, val_str)) );
        CHK_Z( db->sync( (ii % 100 == 0) ) );
    }
    CHK_Z( db->sync( true ) );

    // Close and reopen.
    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::DB::open(&db, filename, config) );

    // Check logs.
    for (size_t ii=1001; ii<NUM*2; ++ii) {
        jungle::KV kv_out;
        jungle::KV::Holder h(kv_out);
        CHK_Z( db->getSN(ii+1, kv_out) );
    }

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int overwrite_seq_multi_log_files_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.maxLogFileSize = 1024;
    config.logSectionOnly = true;
    config.allowOverwriteSeqNum = true;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    const size_t NUM = 1000;
    for (size_t ii=0; ii<NUM; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii+1, jungle::KV(key_str, val_str) ) );
    }
    CHK_Z( db->sync(false) );

    // Even with `allowOverwriteSeqNum` option,
    // there should be no problem with creating new log files.
    jungle::DBStats stats_out;
    CHK_Z( db->getStats(stats_out) );
    CHK_NEQ(-1, stats_out.minLogIndex);
    CHK_NEQ(-1, stats_out.maxLogIndex);
    CHK_GT(stats_out.maxLogIndex, stats_out.minLogIndex);

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

enum class ManifestSeqField : size_t {
    MIN = 1,
    SYNCED = 3,
};

// Overwrite the 64-bit field at `offset` of a log manifest with
// `num_log_files` entries, and fix up its CRC.
int patch_manifest_u64(const std::string& path,
                       size_t num_log_files,
                       size_t offset,
                       uint64_t value) {
    std::ifstream input(path, std::ios::binary);
    CHK_TRUE(input.good());
    std::vector<char> buffer((std::istreambuf_iterator<char>(input)),
                             std::istreambuf_iterator<char>());

    const size_t HEADER_SIZE = 3 * sizeof(uint64_t) + sizeof(uint32_t);
    const size_t ENTRY_SIZE = 4 * sizeof(uint64_t);
    const size_t TRAILER_SIZE = sizeof(uint64_t) + 2 * sizeof(uint32_t);
    CHK_EQ(HEADER_SIZE + num_log_files * ENTRY_SIZE + TRAILER_SIZE,
           buffer.size());

    uint64_t encoded = _enc64(value);
    std::memcpy(buffer.data() + offset, &encoded, sizeof(encoded));
    uint32_t crc = _enc32(crc32_8(
        reinterpret_cast<const unsigned char*>(buffer.data()),
        buffer.size() - sizeof(uint32_t), 0));
    std::memcpy(buffer.data() + buffer.size() - sizeof(crc),
                &crc, sizeof(crc));

    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    CHK_TRUE(output.good());
    output.write(buffer.data(), buffer.size());
    CHK_TRUE(output.good());
    return 0;
}

int patch_manifest_seq(const std::string& path,
                       size_t num_log_files,
                       size_t entry_index,
                       ManifestSeqField field,
                       uint64_t seq) {
    CHK_TRUE(entry_index < num_log_files);
    const size_t HEADER_SIZE = 3 * sizeof(uint64_t) + sizeof(uint32_t);
    const size_t ENTRY_SIZE = 4 * sizeof(uint64_t);
    size_t seq_offset = HEADER_SIZE + entry_index * ENTRY_SIZE +
                        static_cast<size_t>(field) * sizeof(uint64_t);
    return patch_manifest_u64(path, num_log_files, seq_offset, seq);
}

int patch_manifest_last_flushed_log(const std::string& path,
                                    size_t num_log_files,
                                    uint64_t log_num) {
    // Header: max log file, last flushed log, last synced log, # files.
    return patch_manifest_u64(path, num_log_files, sizeof(uint64_t), log_num);
}

int patch_manifest_tail_min_seq(const std::string& path,
                                size_t num_log_files,
                                uint64_t min_seq) {
    CHK_TRUE(num_log_files > 0);
    return patch_manifest_seq(path, num_log_files, num_log_files - 1,
                              ManifestSeqField::MIN, min_seq);
}

// Steps (valid_minseq = false, log2 NIL/NIL):
//   1. sync(true) through 450.
//   2. setSN(451) rolls over to log2. addNewLogFile() stores the manifest
//      before 451 is in log2, so log2 is NIL/NIL.
//   3. sync(true) flushes and fsyncs log2 (451..455).
//   4. Crash before that sync's manifest store.
// valid_minseq = true (log2 451/NIL): between steps 2 and 3, another
// manifest store runs after 451 is in log2's memtable, e.g. a concurrent
// sync() that started before the rollover and covers only log1.
// Needs: rollover (maxEntriesInLogFile / maxLogFileSize). 451/NIL also
// needs sync() running concurrently with writes.
// Realism: high. Rollover is part of normal operation, and the crash window
// is the whole first sync() after it.
int inconsistent_manifest_recovery_test(bool valid_minseq) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    //config.maxLogFileSize = 10;
    config.logFileTtl_sec = 1;
    config.maxEntriesInLogFile = 10;
    config.maxKeepingMemtables = 1;
    config.logSectionOnly = true;
    config.allowOverwriteSeqNum = true;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    for (size_t ii = 431; ii <= 450; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii, jungle::KV(key_str, val_str) ) );
    }
    CHK_Z( db->sync(true) );

    for (size_t ii = 451; ii <= 455; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii, jungle::KV(key_str, val_str) ) );
    }
    // Make backup of log manifest file.
    TestSuite::copyfile(filename + "/log0000_manifest",
                        filename + "/log0000_manifest_backup");

    CHK_Z( jungle::DB::close(db) );

    if (valid_minseq) {
        CHK_Z(patch_manifest_tail_min_seq(
            filename + "/log0000_manifest_backup", 3, 451));
    }

    TestSuite::copyfile(filename + "/log0000_manifest_backup",
                        filename + "/log0000_manifest");

    CHK_Z( jungle::DB::open(&db, filename, config) );

    // Even though manifest is inconsistent, 431 to 455 should be retrievable.
    for (size_t ii = 431; ii <= 455; ++ii) {
        TestSuite::setInfo("ii = %zu", ii);
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        jungle::KV kv_out;
        jungle::KV::Holder h(kv_out);
        CHK_Z( db->getSN( ii, kv_out ) );
    }

    // Read 431 to 450 to allow the reclaimer to purge older memtables.
    for (size_t ii = 431; ii <= 450; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        jungle::KV kv_out;
        jungle::KV::Holder h(kv_out);
        CHK_Z( db->getSN( ii, kv_out ) );
    }

    // Sleep to allow log reclaimer to run.
    std::this_thread::sleep_for(std::chrono::seconds(2));

    for (size_t ii = 451; ii <= 460; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii, jungle::KV(key_str, val_str) ) );
    }
    CHK_Z( db->sync(true) );

    // All 30 records should be there.
    for (size_t ii = 431; ii <= 460; ++ii) {
        TestSuite::setInfo("ii = %zu", ii);
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        jungle::KV kv_out;
        jungle::KV::Holder h(kv_out);
        CHK_Z( db->getSN( ii, kv_out ) );
    }

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::DB::open(&db, filename, config) );

    // All 30 records should be there.
    for (size_t ii = 431; ii <= 460; ++ii) {
        TestSuite::setInfo("ii = %zu", ii);
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        jungle::KV kv_out;
        jungle::KV::Holder h(kv_out);
        CHK_Z( db->getSN( ii, kv_out ) );
    }

    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int write_log_seq_range(jungle::DB* db, uint64_t first, uint64_t last) {
    for (uint64_t seq = first; seq <= last; ++seq) {
        CHK_Z(db->setSN(seq, jungle::KV(std::to_string(seq), "v")));
    }
    return 0;
}

struct ManifestEntry {
    uint64_t min;
    uint64_t synced;
};

int read_manifest_entries(const std::string& path,
                          std::vector<ManifestEntry>& entries_out) {
    std::ifstream input(path, std::ios::binary);
    CHK_TRUE(input.good());
    std::vector<char> buffer((std::istreambuf_iterator<char>(input)),
                             std::istreambuf_iterator<char>());

    const size_t HEADER_SIZE = 3 * sizeof(uint64_t) + sizeof(uint32_t);
    const size_t ENTRY_SIZE = 4 * sizeof(uint64_t);
    const size_t TRAILER_SIZE = sizeof(uint64_t) + 2 * sizeof(uint32_t);
    CHK_GTEQ(buffer.size(), HEADER_SIZE + TRAILER_SIZE);

    uint32_t num_files = 0;
    std::memcpy(&num_files, buffer.data() + 3 * sizeof(uint64_t),
                sizeof(num_files));
    num_files = _dec32(num_files);
    CHK_EQ(HEADER_SIZE + num_files * ENTRY_SIZE + TRAILER_SIZE,
           buffer.size());

    auto read64 = [&](size_t offset) {
        uint64_t v = 0;
        std::memcpy(&v, buffer.data() + offset, sizeof(v));
        return _dec64(v);
    };
    entries_out.clear();
    for (size_t ii = 0; ii < num_files; ++ii) {
        size_t base = HEADER_SIZE + ii * ENTRY_SIZE;
        entries_out.push_back({read64(base + sizeof(uint64_t)),
                               read64(base + 3 * sizeof(uint64_t))});
    }
    return 0;
}

int check_manifest_entries(const std::string& path,
                           const std::vector<ManifestEntry>& expected) {
    std::vector<ManifestEntry> actual;
    CHK_Z(read_manifest_entries(path, actual));
    CHK_EQ(expected.size(), actual.size());
    for (size_t ii = 0; ii < expected.size(); ++ii) {
        TestSuite::setInfo("%s, entry %zu", path.c_str(), ii);
        CHK_EQ(expected[ii].min, actual[ii].min);
        CHK_EQ(expected[ii].synced, actual[ii].synced);
    }
    return 0;
}

std::string log_file_path(const std::string& db_path, size_t file_num) {
    char name[32];
    snprintf(name, sizeof(name), "/log0000_%08zu", file_num);
    return db_path + name;
}

struct SeqRange {
    uint64_t first;
    uint64_t last;
};

int check_seq_ranges(jungle::DB* db, const std::vector<SeqRange>& ranges) {
    for (const SeqRange& range : ranges) {
        for (uint64_t seq = range.first; seq <= range.last; ++seq) {
            TestSuite::setInfo("seq %llu", static_cast<unsigned long long>(seq));
            jungle::KV kv_out;
            jungle::KV::Holder h(kv_out);
            CHK_Z(db->getSN(seq, kv_out));
        }
    }
    return 0;
}

struct DBCloser {
    jungle::DB*& db;
    ~DBCloser() {
        if (db) jungle::DB::close(db);
        db = nullptr;
    }
};

jungle::DBConfig manifest_crash_config() {
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.logSectionOnly = true;
    config.logFileTtl_sec = 600;
    config.allowOverwriteSeqNum = true;
    config.maxEntriesInLogFile = 6;
    return config;
}

int init_manifest_crash_test() {
    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    g_config.numTableWriters = 0;
    CHK_Z(jungle::init(g_config));
    return 0;
}

// Put back the manifest captured at the crash point. The data files
// were fsynced after it was captured, but its update never made it.
int restore_crash_manifest(const std::string& db_path,
                           const std::string& snapshot) {
    CHK_Z(TestSuite::copyfile(snapshot, db_path + "/log0000_manifest"));
    CHK_Z(TestSuite::copyfile(snapshot, db_path + "/log0000_manifest.bak"));
    return 0;
}

// Recovery must keep every log file with records, return all fsynced records,
// persist a manifest aligned with the log files, and keep accepting writes.
int verify_manifest_crash_recovery(const std::string& db_path,
                                   const jungle::DBConfig& config,
                                   size_t num_log_files,
                                   const std::vector<SeqRange>& expected_seqs,
                                   uint64_t expected_max,
                                   const std::vector<ManifestEntry>& expected_manifest) {
    jungle::DB* db = nullptr;
    DBCloser closer{db};
    CHK_Z(jungle::DB::open(&db, db_path, config));

    for (size_t ii = 0; ii < num_log_files; ++ii) {
        CHK_TRUE(TestSuite::exist(log_file_path(db_path, ii)));
    }
    uint64_t max_seq = 0;
    CHK_Z(db->getMaxSeqNum(max_seq));
    CHK_EQ(expected_max, max_seq);
    CHK_Z(check_seq_ranges(db, expected_seqs));
    for (const char* suffix : {"", ".bak"}) {
        CHK_Z(check_manifest_entries(db_path + "/log0000_manifest" + suffix,
                                     expected_manifest));
    }

    CHK_Z(write_log_seq_range(db, expected_max + 1, expected_max + 3));
    CHK_Z(db->sync(true));
    CHK_Z(jungle::DB::close(db));
    db = nullptr;

    CHK_Z(jungle::DB::open(&db, db_path, config));
    std::vector<SeqRange> all_seqs = expected_seqs;
    all_seqs.push_back({expected_max + 1, expected_max + 3});
    CHK_Z(check_seq_ranges(db, all_seqs));
    CHK_Z(db->getMaxSeqNum(max_seq));
    CHK_EQ(expected_max + 3, max_seq);
    return 0;
}

// Crash after fsyncing the last log file but before its manifest update.
// Steps:
//   1. sync(true) through 453. Manifest has log1 451/453.
//   2. setSN(454..456), no rollover.
//   3. sync(true) flushes and fsyncs log1 through 456.
//   4. Crash before that sync's manifest store.
// Needs: nothing beyond defaults.
// With skipManifestSync = true, step 3 skips the manifest store, so this is
// the normal on-disk state until the next rollover or close.
// Realism: high with skipManifestSync. Otherwise medium: the crash must hit
// the window between the file fsync and the manifest write inside one sync().
int manifest_crash_stale_synced_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    const jungle::DBConfig config = manifest_crash_config();
    const std::string snapshot = filename + "/crash_manifest";
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(write_log_seq_range(db, 445, 450));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 451, 453));
        CHK_Z(db->sync(true));
        CHK_Z(TestSuite::copyfile(filename + "/log0000_manifest", snapshot));
        CHK_Z(write_log_seq_range(db, 454, 456));
        CHK_Z(db->sync(true));
    }
    CHK_Z(check_manifest_entries(snapshot, {{445, 450}, {451, 453}}));
    CHK_Z(restore_crash_manifest(filename, snapshot));

    CHK_Z(verify_manifest_crash_recovery(
        filename, config, 2, {{445, 456}}, 456,
        {{445, 450}, {451, 456}}));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// Rollover to log2 persists the manifest with log1's stale in-memory synced seq.
// Crash after fsyncing log1 and log2 but before the manifest update.
// Steps:
//   1. sync(true) through 453. Manifest has log1 451/453.
//   2. setSN(454..456) fills log1. setSN(457) rolls over to log2, and
//      addNewLogFile() stores the manifest (no fsync) with log1 still at
//      451/453 and log2 NIL/NIL.
//   3. setSN(458..460).
//   4. sync(true) flushes and fsyncs log1 (454..456) and log2 (457..460).
//   5. Crash before that sync's manifest store.
// Needs: rollover (maxEntriesInLogFile / maxLogFileSize) with no sync between
// the last write to log1 and the rollover, and skipManifestSync = false (with
// true, step 2 stores nothing and log2 is missing from the manifest).
// Realism: high. Every rollover writes this manifest, and the crash window
// is the whole first sync() after it, including the fsync of both files.
int manifest_crash_stale_before_data_tail_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    const jungle::DBConfig config = manifest_crash_config();
    const std::string snapshot = filename + "/crash_manifest";
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(write_log_seq_range(db, 445, 450));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 451, 453));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 454, 457));
        CHK_Z(TestSuite::copyfile(filename + "/log0000_manifest", snapshot));
        CHK_Z(write_log_seq_range(db, 458, 460));
        CHK_Z(db->sync(true));
    }
    CHK_Z(check_manifest_entries(
        snapshot, {{445, 450}, {451, 453},
                   {jungle::NOT_INITIALIZED, jungle::NOT_INITIALIZED}}));
    CHK_Z(restore_crash_manifest(filename, snapshot));

    CHK_Z(verify_manifest_crash_recovery(
        filename, config, 3, {{445, 460}}, 460,
        {{445, 450}, {451, 456}, {457, 460}}));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// Same as above, but crash after fsyncing log1 and before flushing log2.
// Steps:
//   1-3. Same as above, up to the rollover to log2.
//   4.   sync(true) flushes and fsyncs log1 (454..456).
//   5.   Crash before it flushes log2, so log2 has only its header.
// zero_length_last = true: log2's header never reached the disk either.
// create() does not fsync the header, so this needs power loss; after a
// process kill the header is already in the page cache.
// Needs: same as above.
// Realism: high. Same trigger as above; the crash lands earlier in the same
// sync(). Zero-length: medium, power loss only.
int manifest_crash_stale_before_empty_tail_test(bool zero_length_last) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    const jungle::DBConfig config = manifest_crash_config();
    const std::string snapshot = filename + "/crash_manifest";
    const std::string last_log = log_file_path(filename, 2);
    const std::string empty_last_log = filename + "/crash_last_log";
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(write_log_seq_range(db, 445, 450));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 451, 453));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 454, 457));
        CHK_Z(TestSuite::copyfile(filename + "/log0000_manifest", snapshot));
        CHK_Z(TestSuite::copyfile(last_log, empty_last_log));
        CHK_Z(db->sync(true));
    }
    CHK_Z(check_manifest_entries(
        snapshot, {{445, 450}, {451, 453},
                   {jungle::NOT_INITIALIZED, jungle::NOT_INITIALIZED}}));
    CHK_Z(restore_crash_manifest(filename, snapshot));
    CHK_Z(TestSuite::copyfile(empty_last_log, last_log));
    if (zero_length_last) {
        std::ofstream empty_file(last_log, std::ios::binary | std::ios::trunc);
        CHK_TRUE(empty_file.good());
    }

    // The empty log2 is removed: the next write rolls over to a new file
    // starting at 457, which would otherwise share its start seq.
    CHK_Z(verify_manifest_crash_recovery(
        filename, config, 2, {{445, 456}}, 456,
        {{445, 450}, {451, 456}}));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// Two rollovers between syncs leave two stale entries before the tail.
// Steps:
//   1. sync(true) through 453.
//   2. setSN(454..463) with no sync. The rollover to log2 at 457 stores
//      log1 451/453, log2 NIL/NIL. The rollover to log3 at 463 stores
//      log1 451/453, log2 457/NIL (min from its memtable), log3 NIL/NIL.
//   3. setSN(464..465).
//   4. sync(true) flushes and fsyncs log1..log3.
//   5. Crash before that sync's manifest store.
// Needs: more than one log file's worth of writes between two syncs, e.g. a
// large append batch or a sync() stalled on a slow fsync.
// Realism: medium. Depends on file size vs. sync frequency; rarer with
// larger log files.
int manifest_crash_stale_across_rollovers_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    const jungle::DBConfig config = manifest_crash_config();
    const std::string snapshot = filename + "/crash_manifest";
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(write_log_seq_range(db, 445, 450));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 451, 453));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 454, 463));
        CHK_Z(TestSuite::copyfile(filename + "/log0000_manifest", snapshot));
        CHK_Z(write_log_seq_range(db, 464, 465));
        CHK_Z(db->sync(true));
    }
    CHK_Z(check_manifest_entries(
        snapshot, {{445, 450}, {451, 453}, {457, jungle::NOT_INITIALIZED},
                   {jungle::NOT_INITIALIZED, jungle::NOT_INITIALIZED}}));
    CHK_Z(restore_crash_manifest(filename, snapshot));

    CHK_Z(verify_manifest_crash_recovery(
        filename, config, 4, {{445, 465}}, 465,
        {{445, 450}, {451, 456}, {457, 462}, {463, 465}}));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// Overwriting without rollback appends a lower seq, so the last
// record in the file is not the highest seq.
// Steps (unsynced_log = false, log1 451/453):
//   1. sync(true) through 453.
//   2. setSN(454..456), then setSN(453) again without rollback.
//   3. sync(true) appends 453', 454..456 to log1 and fsyncs it.
//   4. Crash before that sync's manifest store.
// unsynced_log = true (log1 NIL/NIL): the rollover to log1 stores NIL/NIL.
// 451..456 and the overwrite of 453 are all flushed by one sync(true), so
// the file has 451..456 with the new 453. Crash before its manifest store.
// Needs: allowOverwriteSeqNum = true and a caller that overwrites without
// rolling back first.
// Realism: low. A caller usually calls rollback() before overwriting, which
// truncates the file. The rollback may be skipped if getMaxSeqNum() is below
// the overwritten seq, e.g. when a stale manifest hides synced records.
int manifest_crash_overwrite_test(bool unsynced_log) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    const jungle::DBConfig config = manifest_crash_config();
    const std::string snapshot = filename + "/crash_manifest";
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(write_log_seq_range(db, 445, 450));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 451, 453));
        if (!unsynced_log) {
            CHK_Z(db->sync(true));
            CHK_Z(TestSuite::copyfile(filename + "/log0000_manifest", snapshot));
        }
        CHK_Z(write_log_seq_range(db, 454, 456));
        CHK_Z(db->setSN(453, jungle::KV("453", "overwritten")));
        if (unsynced_log) {
            CHK_Z(TestSuite::copyfile(filename + "/log0000_manifest", snapshot));
        }
        CHK_Z(db->sync(true));
    }
    if (unsynced_log) {
        CHK_Z(check_manifest_entries(
            snapshot, {{445, 450},
                       {jungle::NOT_INITIALIZED, jungle::NOT_INITIALIZED}}));
    } else {
        CHK_Z(check_manifest_entries(snapshot, {{445, 450}, {451, 453}}));
    }
    CHK_Z(restore_crash_manifest(filename, snapshot));

    CHK_Z(verify_manifest_crash_recovery(
        filename, config, 2, {{445, 456}}, 456,
        {{445, 450}, {451, 456}}));

    jungle::DB* db = nullptr;
    DBCloser closer{db};
    CHK_Z(jungle::DB::open(&db, filename, config));
    jungle::KV kv_out;
    jungle::KV::Holder h(kv_out);
    CHK_Z(db->getSN(453, kv_out));
    CHK_EQ(std::string("overwritten"), kv_out.value.toString());
    CHK_Z(jungle::DB::close(db));
    db = nullptr;
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// Seq numbers may skip at rollover (e.g. a log compaction marker),
// so log2's first seq does not prove where log1 ends.
// Steps:
//   1. sync(true) through 453.
//   2. setSN(454..456) fills log1. setSN(470) skips 457..469 and rolls over
//      to log2 (start seq 457). The rollover stores log1 451/453, log2 NIL/NIL.
//   3. setSN(471..473). sync(true) flushes and fsyncs log1 and log2.
//   4. Crash before that sync's manifest store.
// Needs: rollover plus a caller that skips seqs, e.g. one that writes a
// marker at a higher seq to catch up with a snapshot, then calls sync(true)
// and purges the logs up to that marker.
// Realism: low. The skip must land on a file boundary, and the logs before
// the marker are usually purged right after the sync. The test mainly checks
// that a gap is not treated as corruption.
int manifest_crash_seq_gap_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    const jungle::DBConfig config = manifest_crash_config();
    const std::string snapshot = filename + "/crash_manifest";
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(write_log_seq_range(db, 445, 450));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 451, 453));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 454, 456));
        CHK_Z(write_log_seq_range(db, 470, 470));
        CHK_Z(TestSuite::copyfile(filename + "/log0000_manifest", snapshot));
        CHK_Z(write_log_seq_range(db, 471, 473));
        CHK_Z(db->sync(true));
    }
    CHK_Z(check_manifest_entries(
        snapshot, {{445, 450}, {451, 453},
                   {jungle::NOT_INITIALIZED, jungle::NOT_INITIALIZED}}));
    CHK_Z(restore_crash_manifest(filename, snapshot));

    CHK_Z(verify_manifest_crash_recovery(
        filename, config, 3, {{445, 456}, {470, 473}}, 473,
        {{445, 450}, {451, 456}, {470, 473}}));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int manifest_crash_missing_synced_prefix_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    g_config.numTableWriters = 0;
    CHK_Z(jungle::init(g_config));

    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.logSectionOnly = true;
    config.logFileTtl_sec = 600;
    config.allowOverwriteSeqNum = true;
    config.maxEntriesInLogFile = 6;

    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(write_log_seq_range(db, 445, 450));
    CHK_Z(db->sync(true));
    CHK_Z(write_log_seq_range(db, 451, 453));
    CHK_Z(db->sync(true));

    const std::string last_log = filename + "/log0000_00000001";
    const std::string short_log = filename + "/log_through_453";
    CHK_Z(TestSuite::copyfile(last_log, short_log));
    CHK_Z(write_log_seq_range(db, 454, 456));
    CHK_Z(db->sync(true));
    CHK_Z(jungle::DB::close(db));

    CHK_Z(TestSuite::copyfile(short_log, last_log));
    const jungle::Status recovery = jungle::DB::open(&db, filename, config);
    CHK_EQ(jungle::Status::FILE_CORRUPTION, recovery.getValue());
    CHK_TRUE(TestSuite::exist(last_log));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// A partial record after the last complete one in the last log file.
// Steps (stale_manifest = true, log1 451/NIL):
//   1. sync(true) through 450. setSN(451..456) rolls over to log1 at 451.
//   2. A manifest store runs after 451 is in log1's memtable (see
//      inconsistent manifest test).
//   3. sync(true) is killed while flushing log1: 451..456 are written, and
//      the bytes after them (e.g. the flush marker) are cut short. No
//      manifest store follows.
// stale_manifest = false (log1 451/456): 451..456 were synced and the
// manifest was stored. A later flush into log1 (not yet full) is cut short.
// Needs: a partial write. With direct I/O off, each record field is a
// separate pwrite, so a process kill mid-flush can leave one. Power loss can
// leave one in the unfsynced tail. With direct I/O on, writes go out in
// aligned buffer chunks; whether a kill leaves a partial record is unverified.
// Realism: medium. Power loss with an unfsynced tail: high.
int manifest_crash_incomplete_tail_test(bool stale_manifest) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 0;
    g_config.numCompactorThreads = 0;
    g_config.numTableWriters = 0;
    CHK_Z(jungle::init(g_config));

    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    // Direct-I/O padding would hide the deliberately incomplete trailing byte.
    config.directIoOpt.enabled = false;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 600;
    config.allowOverwriteSeqNum = true;
    config.maxEntriesInLogFile = 6;

    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(write_log_seq_range(db, 445, 450));
    CHK_Z(db->sync(true));
    CHK_Z(write_log_seq_range(db, 451, 456));
    const std::string old_manifest = filename + "/manifest_before_tail_sync";
    CHK_Z(TestSuite::copyfile(filename + "/log0000_manifest", old_manifest));
    CHK_Z(db->sync(true));
    CHK_Z(jungle::DB::close(db));

    const size_t HEADER_SIZE = 3 * sizeof(uint64_t) + sizeof(uint32_t);
    const size_t ENTRY_SIZE = 4 * sizeof(uint64_t);
    std::ifstream saved_manifest(old_manifest, std::ios::binary);
    CHK_TRUE(saved_manifest.good());
    saved_manifest.seekg(HEADER_SIZE + ENTRY_SIZE + sizeof(uint64_t));
    uint64_t min_seq = 0;
    uint64_t synced_seq = 0;
    saved_manifest.read(reinterpret_cast<char*>(&min_seq), sizeof(min_seq));
    saved_manifest.seekg(sizeof(uint64_t), std::ios::cur);
    saved_manifest.read(reinterpret_cast<char*>(&synced_seq),
                        sizeof(synced_seq));
    CHK_TRUE(saved_manifest.good());
    saved_manifest.close();
    CHK_EQ(jungle::NOT_INITIALIZED, min_seq);
    CHK_EQ(jungle::NOT_INITIALIZED, synced_seq);

    if (stale_manifest) {
        CHK_Z(patch_manifest_tail_min_seq(old_manifest, 2, 451));
        CHK_Z(TestSuite::copyfile(old_manifest, filename + "/log0000_manifest"));
        CHK_Z(TestSuite::copyfile(old_manifest, filename + "/log0000_manifest.bak"));
    }
    const std::string log_file = filename + "/log0000_00000001";
    std::ofstream tail(log_file, std::ios::binary | std::ios::app);
    CHK_TRUE(tail.good());
    tail.put('\0');
    tail.close();
    CHK_TRUE(tail.good());

    jungle::Status recovery = jungle::DB::open(&db, filename, config);
    bool readable = true;
    if (recovery) {
        for (uint64_t seq = 451; seq <= 456; ++seq) {
            jungle::KV kv_out;
            jungle::KV::Holder h(kv_out);
            if (!db->getSN(seq, kv_out)) {
                readable = false;
                break;
            }
        }
        CHK_Z(jungle::DB::close(db));
    }
    const bool log_file_present = TestSuite::exist(log_file);
    CHK_Z(jungle::shutdown());

    TestSuite::setInfo("recovery status %d, log file present %d, readable %d",
                       static_cast<int>(recovery), log_file_present, readable);
    CHK_TRUE(log_file_present);
    CHK_TRUE(!recovery || readable);
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int read_file(const std::string& path, std::vector<char>& data_out) {
    std::ifstream input(path, std::ios::binary);
    CHK_TRUE(input.good());
    data_out.assign(std::istreambuf_iterator<char>(input),
                    std::istreambuf_iterator<char>());
    return 0;
}

int write_file(const std::string& path, const char* data, size_t size) {
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    CHK_TRUE(output.good());
    output.write(data, size);
    output.close();
    CHK_TRUE(output.good());
    return 0;
}

// Crash during recovery, between persisting the aligned manifest and
// truncating the last log file that ends with a partial record.
// Steps:
//   1. sync(true) through 456. Manifest has log1 451/456.
//   2. Power loss drops the end of log1, leaving 451..453 and a partial 454.
//   3. Recovery aligns log1 to 451/453 and stores the manifest.
//   4. Crash before log1 is truncated.
// Truncating before step 3 would leave log1 ending cleanly at 453 with the
// manifest still promising 456, so the next open would fail.
int manifest_crash_during_recovery_truncation_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    jungle::DBConfig config = manifest_crash_config();
    // Direct-I/O padding would hide the partial record.
    config.directIoOpt.enabled = false;

    const std::string log1 = log_file_path(filename, 1);
    const std::string manifest = filename + "/log0000_manifest";
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(write_log_seq_range(db, 445, 450));
    CHK_Z(db->sync(true));
    CHK_Z(write_log_seq_range(db, 451, 453));
    CHK_Z(db->sync(true));
    std::vector<char> log1_upto_453;
    CHK_Z(read_file(log1, log1_upto_453));
    CHK_Z(write_log_seq_range(db, 454, 456));
    CHK_Z(db->sync(true));
    CHK_Z(jungle::DB::close(db));
    CHK_Z(check_manifest_entries(manifest, {{445, 450}, {451, 456}}));

    std::vector<char> log1_data;
    CHK_Z(read_file(log1, log1_data));
    const size_t torn_size = log1_upto_453.size() + 5;
    CHK_GT(log1_data.size(), torn_size);
    CHK_Z(write_file(log1, log1_data.data(), torn_size));

    // Capture the files at the crash point.
    const std::string snapshot = filename + "/crash_";
    int num_cb_calls = 0;
    int cb_status = 0;
    jungle::DebugParams dp;
    dp.logRecoveryTruncateCb =
        [&](const jungle::DebugParams::GenericCbParams&) {
            num_cb_calls++;
            for (const std::string& name : {log1, manifest,
                                            manifest + ".bak"}) {
                std::string dst = snapshot + name.substr(filename.size() + 1);
                cb_status |= TestSuite::copyfile(name, dst);
            }
        };
    jungle::DB::setDebugParams(dp);
    jungle::DB::enableDebugCallbacks(true);
    jungle::Status s = jungle::DB::open(&db, filename, config);
    jungle::DB::enableDebugCallbacks(false);
    CHK_Z(s);
    CHK_EQ(1, num_cb_calls);
    CHK_Z(cb_status);
    CHK_Z(check_seq_ranges(db, {{445, 453}}));
    CHK_Z(jungle::DB::close(db));

    // The aligned manifest was persisted before truncation.
    std::vector<char> snapshot_log1;
    CHK_Z(read_file(snapshot + "log0000_00000001", snapshot_log1));
    CHK_EQ(torn_size, snapshot_log1.size());
    for (const char* suffix : {"", ".bak"}) {
        CHK_Z(check_manifest_entries(snapshot + "log0000_manifest" + suffix,
                                     {{445, 450}, {451, 453}}));
    }

    // Recover again from the crash point.
    CHK_Z(TestSuite::copyfile(snapshot + "log0000_00000001", log1));
    CHK_Z(TestSuite::copyfile(snapshot + "log0000_manifest", manifest));
    CHK_Z(TestSuite::copyfile(snapshot + "log0000_manifest.bak",
                              manifest + ".bak"));
    CHK_Z(verify_manifest_crash_recovery(filename, config, 2,
                                         {{445, 453}}, 453,
                                         {{445, 450}, {451, 453}}));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// Log files that cannot be aligned with the manifest without losing synced
// records. By default, the open fails and leaves the files as they are.
// With `truncateInconsecutiveLogs`, the corrupted file and all later files
// are dropped, and the rest is recovered.
int verify_corrupted_log_recovery(const std::string& db_path,
                                  bool drop_corrupted,
                                  size_t num_log_files,
                                  size_t num_kept_files,
                                  const std::vector<SeqRange>& kept_seqs,
                                  uint64_t kept_max,
                                  const std::vector<ManifestEntry>& kept_manifest) {
    jungle::DBConfig config = manifest_crash_config();
    config.directIoOpt.enabled = false;
    if (!drop_corrupted) {
        jungle::DB* db = nullptr;
        jungle::Status s = jungle::DB::open(&db, db_path, config);
        CHK_EQ(jungle::Status::FILE_CORRUPTION, s.getValue());
        for (size_t ii = 0; ii < num_log_files; ++ii) {
            CHK_TRUE(TestSuite::exist(log_file_path(db_path, ii)));
        }
        return 0;
    }

    config.truncateInconsecutiveLogs = true;
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, db_path, config));
        for (size_t ii = num_kept_files; ii < num_log_files; ++ii) {
            CHK_FALSE(TestSuite::exist(log_file_path(db_path, ii)));
        }
    }
    CHK_Z(verify_manifest_crash_recovery(db_path, config, num_kept_files,
                                         kept_seqs, kept_max, kept_manifest));
    return 0;
}

// The last log file lost synced records, but ends cleanly.
// Manifest: log1 451/456. Physical log: log1 451..453.
int corrupted_log_lost_synced_test(bool drop_corrupted) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    jungle::DBConfig config = manifest_crash_config();
    config.directIoOpt.enabled = false;

    const std::string log1 = log_file_path(filename, 1);
    const std::string short_log = filename + "/log_through_453";
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(write_log_seq_range(db, 445, 450));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 451, 453));
        CHK_Z(db->sync(true));
        CHK_Z(TestSuite::copyfile(log1, short_log));
        CHK_Z(write_log_seq_range(db, 454, 456));
        CHK_Z(db->sync(true));
    }
    CHK_Z(TestSuite::copyfile(short_log, log1));

    CHK_Z(verify_corrupted_log_recovery(filename, drop_corrupted, 2, 1,
                                        {{445, 450}}, 450, {{445, 450}}));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// A log file is torn before the end of the log.
// Manifest: log1 451/453, log2 NIL/NIL (stored at the rollover).
// Physical log: log1 451..453 and a partial 454, log2 457..460.
int corrupted_log_torn_before_end_test(bool drop_corrupted) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    jungle::DBConfig config = manifest_crash_config();
    config.directIoOpt.enabled = false;

    const std::string log1 = log_file_path(filename, 1);
    const std::string snapshot = filename + "/crash_manifest";
    std::vector<char> log1_upto_453;
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(write_log_seq_range(db, 445, 450));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 451, 453));
        CHK_Z(db->sync(true));
        CHK_Z(read_file(log1, log1_upto_453));
        CHK_Z(write_log_seq_range(db, 454, 457));
        CHK_Z(TestSuite::copyfile(filename + "/log0000_manifest", snapshot));
        CHK_Z(write_log_seq_range(db, 458, 460));
        CHK_Z(db->sync(true));
    }
    CHK_Z(restore_crash_manifest(filename, snapshot));
    std::vector<char> log1_data;
    CHK_Z(read_file(log1, log1_data));
    const size_t torn_size = log1_upto_453.size() + 5;
    CHK_GT(log1_data.size(), torn_size);
    CHK_Z(write_file(log1, log1_data.data(), torn_size));

    CHK_Z(verify_corrupted_log_recovery(filename, drop_corrupted, 3, 1,
                                        {{445, 450}}, 450, {{445, 450}}));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// The next log file starts before the end of the previous one.
// Manifest: log1 451/456, log2 457/460.
// Physical log: log1 451..456, log2 455..460 (copied from another DB).
// The next file does not follow, so it is the one dropped.
int corrupted_log_overlap_test(bool drop_corrupted) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    jungle::DBConfig config = manifest_crash_config();
    config.directIoOpt.enabled = false;

    const std::string other = filename + "_other";
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, other, config));
        CHK_Z(write_log_seq_range(db, 443, 460));
        CHK_Z(db->sync(true));
    }
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(write_log_seq_range(db, 445, 460));
        CHK_Z(db->sync(true));
    }
    CHK_Z(check_manifest_entries(filename + "/log0000_manifest",
                                 {{445, 450}, {451, 456}, {457, 460}}));
    CHK_Z(check_manifest_entries(other + "/log0000_manifest",
                                 {{443, 448}, {449, 454}, {455, 460}}));
    CHK_Z(TestSuite::copyfile(log_file_path(other, 2),
                              log_file_path(filename, 2)));

    CHK_Z(verify_corrupted_log_recovery(filename, drop_corrupted, 3, 2,
                                        {{445, 456}}, 456,
                                        {{445, 450}, {451, 456}}));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// The only log file lost synced records: every log file is dropped,
// and recovery starts from an empty log, same as the old behavior.
// Manifest: log0 445/450. Physical log: log0 445..448.
int corrupted_log_drop_all_test(bool drop_corrupted) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    jungle::DBConfig config = manifest_crash_config();
    config.directIoOpt.enabled = false;

    const std::string log0 = log_file_path(filename, 0);
    const std::string short_log = filename + "/log_through_448";
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(write_log_seq_range(db, 445, 448));
        CHK_Z(db->sync(true));
        CHK_Z(TestSuite::copyfile(log0, short_log));
        CHK_Z(write_log_seq_range(db, 449, 450));
        CHK_Z(db->sync(true));
    }
    CHK_Z(TestSuite::copyfile(short_log, log0));

    if (!drop_corrupted) {
        CHK_Z(verify_corrupted_log_recovery(filename, false, 1, 0, {}, 0, {}));
    } else {
        config.truncateInconsecutiveLogs = true;
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        // Empty log.
        uint64_t max_seq = 0;
        CHK_EQ(jungle::Status::LOG_NOT_EXIST,
               db->getMaxSeqNum(max_seq).getValue());
        jungle::KV kv_out;
        jungle::KV::Holder h(kv_out);
        CHK_FALSE(db->getSN(445, kv_out));

        CHK_Z(write_log_seq_range(db, 1, 3));
        CHK_Z(db->sync(true));
        CHK_Z(jungle::DB::close(db));
        db = nullptr;
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_Z(check_seq_ranges(db, {{1, 3}}));
    }
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// Writes 445..456 over log0 and log1 (log1 is the last flushed log),
// and cuts log1 back to 451..453 so that it lost synced records.
// flush = true: flush through 452, which removes log0 from the manifest.
// flush = false: keep log0 in the manifest, and only set the last flushed
// log to log1, as if log0 were left behind.
int prepare_lost_synced_flushed_log(const std::string& db_path,
                                    const jungle::DBConfig& config,
                                    bool flush) {
    const std::string log1 = log_file_path(db_path, 1);
    const std::string short_log = db_path + "/log_through_453";
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, db_path, config));
        CHK_Z(write_log_seq_range(db, 445, 450));
        CHK_Z(db->sync(true));
        CHK_Z(write_log_seq_range(db, 451, 453));
        CHK_Z(db->sync(true));
        CHK_Z(TestSuite::copyfile(log1, short_log));
        CHK_Z(write_log_seq_range(db, 454, 456));
        CHK_Z(db->sync(true));
        if (flush) {
            CHK_Z(db->flushLogs(jungle::FlushOptions(), 452));
        }
    }
    CHK_Z(TestSuite::copyfile(short_log, log1));

    const std::string manifest = db_path + "/log0000_manifest";
    if (flush) {
        CHK_Z(check_manifest_entries(manifest, {{451, 456}}));
    } else {
        CHK_Z(check_manifest_entries(manifest, {{445, 450}, {451, 456}}));
        for (const char* suffix : {"", ".bak"}) {
            CHK_Z(patch_manifest_last_flushed_log(manifest + suffix, 2, 1));
        }
    }
    return 0;
}

// The last flushed log file is dropped, and an earlier file is kept.
// The last flushed log should move back to the kept file; otherwise,
// the next open skips it and loses its records.
// Manifest: log0 445/450, log1 451/456, last flushed log1.
// Physical log: log0 445..450, log1 451..453.
int corrupted_log_drop_last_flushed_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    jungle::DBConfig config = manifest_crash_config();
    config.directIoOpt.enabled = false;
    config.truncateInconsecutiveLogs = true;

    CHK_Z(prepare_lost_synced_flushed_log(filename, config, false));
    {
        jungle::DB* db = nullptr;
        DBCloser closer{db};
        CHK_Z(jungle::DB::open(&db, filename, config));
        CHK_FALSE(TestSuite::exist(log_file_path(filename, 1)));
    }
    CHK_Z(verify_manifest_crash_recovery(filename, config, 1,
                                         {{445, 450}}, 450, {{445, 450}}));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

// The first log file is the last flushed one and is dropped, so every
// log file is dropped. Recovery should start from a new log 0 as if
// nothing had been flushed or synced, and keep the writes after it.
// Manifest: log1 451/456, last flushed log1 (log0 removed by the flush).
// Physical log: log1 451..453.
int corrupted_log_drop_all_flushed_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);
    CHK_Z(init_manifest_crash_test());
    jungle::DBConfig config = manifest_crash_config();
    config.directIoOpt.enabled = false;
    config.truncateInconsecutiveLogs = true;

    CHK_Z(prepare_lost_synced_flushed_log(filename, config, true));

    jungle::DB* db = nullptr;
    DBCloser closer{db};
    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_FALSE(TestSuite::exist(log_file_path(filename, 1)));
    uint64_t max_seq = 0;
    CHK_EQ(jungle::Status::LOG_NOT_EXIST,
           db->getMaxSeqNum(max_seq).getValue());

    // More than one log file, to check the next log file number.
    CHK_Z(write_log_seq_range(db, 1, 9));
    CHK_Z(db->sync(true));
    CHK_Z(jungle::DB::close(db));
    db = nullptr;

    CHK_Z(jungle::DB::open(&db, filename, config));
    CHK_Z(check_seq_ranges(db, {{1, 9}}));
    CHK_Z(db->getMaxSeqNum(max_seq));
    CHK_EQ(9, max_seq);
    CHK_Z(check_manifest_entries(filename + "/log0000_manifest",
                                 {{1, 6}, {7, 9}}));
    CHK_Z(jungle::DB::close(db));
    db = nullptr;
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}


int void_log_file_at_the_end_test(bool emulate_crash) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.maxKeepingMemtables = 8;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.allowOverwriteSeqNum = true;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    auto write_log = [&](size_t ii) -> int {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii, jungle::KV(key_str, val_str) ) );
        return 0;
    };

    const size_t NUM = 45;
    for (size_t ii=1; ii<=NUM; ++ii) {
        CHK_Z( write_log(ii) );
    }
    CHK_Z( db->sync(false) );

    // Close and reopen, write once.
    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::DB::open(&db, filename, config) );

    if (emulate_crash) {
        // Keep the log file 5 to emulate crash before sync.
        CHK_Z( write_log(NUM+1) );
        TestSuite::copyfile(filename + "/log0000_00000005",
                            filename + "/log0000_00000005_kept");
        TestSuite::copyfile(filename + "/log0000_manifest",
                            filename + "/log0000_manifest_kept");
    }

    // Close and restore.
    CHK_Z( jungle::DB::close(db) );
    if (emulate_crash) {
        TestSuite::copyfile(filename + "/log0000_00000005_kept",
                            filename + "/log0000_00000005");
        TestSuite::copyfile(filename + "/log0000_manifest_kept",
                            filename + "/log0000_manifest");
    }

    // Reopen and write more logs.
    CHK_Z( jungle::DB::open(&db, filename, config) );
    const size_t NUM2 = 175;
    uint64_t last_log_index = 0;
    db->getMaxSeqNum(last_log_index);
    for (size_t ii=last_log_index+1; ii<=NUM2; ++ii) {
        CHK_Z( write_log(ii) );
    }
    CHK_Z( jungle::DB::close(db) );

    CHK_Z( jungle::DB::open(&db, filename, config) );
    for (size_t ii=1; ii<=NUM2; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        jungle::KV kv_out;
        jungle::KV::Holder h_kv_out(kv_out);
        CHK_Z( db->getSN(ii, kv_out) );
        CHK_EQ( key_str, kv_out.key.toString() );
        CHK_EQ( val_str, kv_out.value.toString() );
    }
    CHK_Z( jungle::DB::close(db) );

    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int empty_log_store_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.maxKeepingMemtables = 8;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.allowOverwriteSeqNum = true;

    jungle::DB* db;
    CHK_Z( jungle::DB::open(&db, filename, config) );

    auto write_log = [&](size_t ii) -> int {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii, jungle::KV(key_str, val_str) ) );
        return 0;
    };
    // Empty sync.
    CHK_Z( db->sync(false) );

    // Close, reopen, and write more logs.
    CHK_Z( jungle::DB::close(db) );
    CHK_Z( jungle::DB::open(&db, filename, config) );
    const size_t NUM = 45;
    for (size_t ii=1; ii<=NUM; ++ii) {
        CHK_Z( write_log(ii) );
    }
    CHK_Z( jungle::DB::close(db) );

    CHK_Z( jungle::DB::open(&db, filename, config) );
    for (size_t ii=1; ii<=NUM; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        jungle::KV kv_out;
        jungle::KV::Holder h_kv_out(kv_out);
        CHK_Z( db->getSN(ii, kv_out) );
        CHK_EQ( key_str, kv_out.key.toString() );
        CHK_EQ( val_str, kv_out.value.toString() );
    }
    CHK_Z( jungle::DB::close(db) );

    CHK_Z( jungle::shutdown() );
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int get_log_file_info_byseq_race_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    config.logSectionOnly = true;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db;

    config.maxEntriesInLogFile = 10;
    CHK_Z(jungle::DB::open(&db, filename, config));

    auto write_log = [&](size_t ii) -> int {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii, jungle::KV(key_str, val_str) ) );
        return 0;
    };

    jungle::DebugParams dp;
    dp.getLogFileInfoBySeqCb = [&](const jungle::DebugParams::GenericCbParams& pp) {
        // At the moment `getSN` is being executed,
        // add one more log so as to trigger adding new log file.
        write_log(11);
    };
    jungle::DB::setDebugParams(dp);
    jungle::DB::enableDebugCallbacks(true);

    for (size_t ii=1; ii<=10; ++ii) {
        std::string key_str = "k" + std::to_string(ii);
        std::string val_str = "v" + std::to_string(ii);
        CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
    }

    jungle::KV kv_out;
    // 11 should not be visible due to race.
    CHK_NOT(db->getSN(11, kv_out));

    // Append more logs.
    for (size_t ii=12; ii<=40; ++ii) {
        std::string key_str = "k" + std::to_string(ii);
        std::string val_str = "v" + std::to_string(ii);
        CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
    }
    CHK_Z( db->sync(false) );

    // Truncate upto 25, removing log files should work without any problems.
    jungle::FlushOptions fo;
    fo.purgeOnly = true;
    CHK_Z( db->flushLogs(fo, 25) );

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

static std::string exec_file_path;

int manifest_clone_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    config.logSectionOnly = true;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db;

    config.maxEntriesInLogFile = 10;
    CHK_Z(jungle::DB::open(&db, filename, config));

    auto write_log = [&](size_t ii) -> int {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii, jungle::KV(key_str, val_str) ) );
        return 0;
    };

    for (size_t ii=1; ii<=95; ++ii) {
        write_log(ii);
    }
    CHK_Z( db->sync(false) );

    std::string clone_path = filename + "/cloned_manifest";
    TestSuite::mkdir(clone_path);

    jungle::DB* snap;
    CHK_Z( db->cloneManifest(clone_path, &snap) );

    // Assuming the mani verifier is in the same directory.
    std::string cmd = exec_file_path + "/custom_mani_verifier " +
                      filename + " " +
                      clone_path + " 1 95";

    CHK_Z( ::system(cmd.c_str()) );

    // Put more logs.
    for (size_t ii=96; ii<=105; ++ii) {
        write_log(ii);
    }
    // Should have no problem with reading logs.
    CHK_Z( ::system(cmd.c_str()) );

    // Truncate log.
    jungle::FlushOptions f_opt;
    f_opt.purgeOnly = true;
    CHK_Z( db->flushLogs(f_opt, 50) );

    // The other process should be able to see the old logs.
    CHK_Z( ::system(cmd.c_str()) );

    jungle::DB::close(snap);
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int log_reclaim_with_snapshot_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t num = 1000;
    _set_keys(db, 0, num, 1, "k%06zu", "v%06zu");

    // Sync.
    CHK_Z(db->sync(false));

    // Open a snapshot.
    jungle::DB* snap = nullptr;
    CHK_Z(db->openSnapshot(&snap));

    TestSuite::sleep_sec(3, "waiting for reclaiming");

    // Purge.
    CHK_Z( db->flushLogs(jungle::FlushOptions(), 500) );

    // Get min seq number.
    uint64_t min_seqnum = 0;
    CHK_Z(db->getMinSeqNum(min_seqnum));
    CHK_EQ(501, min_seqnum);

    auto do_point_query =
        [&](jungle::DB* target, size_t start, size_t end, size_t step) {
        for (size_t ii=start; ii<=end; ii+=step) {
            char key_str[256];
            char val_str[256];
            jungle::KV kv_out;
            CHK_Z(target->getSN(ii, kv_out));

            sprintf(key_str, "k%06zu", ii-1);
            sprintf(val_str, "v%06zu", ii-1);
            jungle::SizedBuf key(key_str);
            jungle::SizedBuf val(val_str);
            CHK_EQ(key, kv_out.key);
            CHK_EQ(val, kv_out.value);
            kv_out.free();
        }
        return 0;
    };
    // Point query something.
    CHK_Z(do_point_query(db, 501, 1000, 171));

    // Seq iterator.
    auto do_seq_itr = [&](jungle::DB* target, size_t start, size_t end) {
        jungle::Iterator itr;
        CHK_Z( itr.initSN(target, start, end) );
        size_t idx = start - 1;
        do {
            jungle::Record rec_out;
            s = itr.get(rec_out);
            if (!s) break;

            char key_str[256];
            char val_str[256];
            sprintf(key_str, "k%06zu", idx);
            sprintf(val_str, "v%06zu", idx);
            jungle::SizedBuf key(key_str);
            jungle::SizedBuf val(val_str);
            CHK_EQ(key, rec_out.kv.key);
            CHK_EQ(val, rec_out.kv.value);
            rec_out.free();
            idx++;
        } while (itr.next().ok());
        itr.close();
        return 0;
    };
    CHK_Z(do_seq_itr(db, 751, 900));

    TestSuite::sleep_sec(3, "waiting for reclaiming");

    // Purge more.
    CHK_Z( db->flushLogs(jungle::FlushOptions(), 700) );

    // Get min seq number.
    min_seqnum = 0;
    CHK_Z(db->getMinSeqNum(min_seqnum));
    CHK_EQ(701, min_seqnum);

    // Snapshot should still be able to retrieve data.
    CHK_Z(do_seq_itr(snap, 1, 1000));

    CHK_Z(jungle::DB::close(snap));
    CHK_Z(jungle::DB::close(db));

    // Offline checking if it is log section mode.
    CHK_TRUE( jungle::DB::isLogSectionMode(filename) );

    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int snapshot_on_purged_memtable_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t num = 1000;
    _set_keys(db, 0, num, 1, "k%06zu", "v%06zu");

    // Sync.
    CHK_Z(db->sync(false));

    TestSuite::sleep_sec(3, "waiting for reclaiming");

    // Open a snapshot.
    jungle::DB* snap = nullptr;
    CHK_Z(db->openSnapshot(&snap));

    // Seq iterator.
    auto do_seq_itr = [&](jungle::DB* target, size_t start, size_t end) {
        jungle::Iterator itr;
        CHK_Z( itr.initSN(target, start, end) );
        size_t idx = start - 1;
        do {
            jungle::Record rec_out;
            s = itr.get(rec_out);
            if (!s) break;

            char key_str[256];
            char val_str[256];
            sprintf(key_str, "k%06zu", idx);
            sprintf(val_str, "v%06zu", idx);
            jungle::SizedBuf key(key_str);
            jungle::SizedBuf val(val_str);
            CHK_EQ(key, rec_out.kv.key);
            CHK_EQ(val, rec_out.kv.value);
            rec_out.free();
            idx++;
        } while (itr.next().ok());
        itr.close();
        return 0;
    };
    CHK_Z(do_seq_itr(snap, 901, 1000));

    CHK_Z(jungle::DB::close(snap));
    CHK_Z(jungle::DB::close(db));

    // Offline checking if it is log section mode.
    CHK_TRUE( jungle::DB::isLogSectionMode(filename) );

    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int dedicated_flusher_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DB* db;

    jungle::GlobalConfig g_config;
    g_config.numDedicatedFlusherForAsyncReqs = 1;
    g_config.numFlusherThreads = 2;
    g_config.logFileReclaimerSleep_sec = 1;
    jungle::init(g_config);

    // Open DB.
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    config.numL0Partitions = 4;
    config.maxEntriesInLogFile = 10;
    config.logSectionOnly = true;
    config.logFileTtl_sec = 1;
    CHK_Z(jungle::DB::open(&db, filename, config));

    const size_t NUM = 10;
    for (size_t ii = 0; ii < NUM; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z(db->setSN(ii + 1, jungle::KV(key_str, val_str)));
        jungle::FlushOptions f_opt;
        f_opt.callFsync = true;
        f_opt.syncOnly = true;
        EventAwaiter awaiter;
        TestSuite::Timer tt;
        CHK_Z(db->flushLogsAsync(f_opt,
                                 [&](jungle::Status s, void* c) { awaiter.invoke(); },
                                 nullptr));
        awaiter.wait();
        TestSuite::_msg("%lu us elapsed\n", tt.getTimeUs());
    }

    CHK_Z(jungle::DB::close(db));

    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int insert_keys(jungle::DB* db, size_t from, size_t to) {
    for (size_t ii = from; ii < to; ++ii) {
        std::string key_str = "key" + TestSuite::lzStr(5, ii);
        std::string val_str = "val" + TestSuite::lzStr(5, ii);
        CHK_Z(db->set(jungle::KV(key_str, val_str)));
    }
    return 0;
}

int verify(jungle::DB* db, size_t upto) {
    for (size_t ii = 0; ii < upto; ++ii) {
        TestSuite::setInfo("ii=%zu", ii);
        jungle::SizedBuf value_out;
        jungle::SizedBuf::Holder h(value_out);
        std::string key_str = "key" + TestSuite::lzStr(5, ii);
        std::string val_str = "val" + TestSuite::lzStr(5, ii);
        CHK_Z(db->get(jungle::SizedBuf(key_str), value_out));
        CHK_EQ(val_str, value_out.toString());
    }
    return 0;
}

int sync_wo_manifest_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db = nullptr;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    jungle::init(g_config);

    config.maxEntriesInLogFile = 10;
    config.skipManifestSync = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    CHK_Z(insert_keys(db, 0, 11));
    CHK_Z(db->sync(true));

    CHK_Z(insert_keys(db, 11, 15));
    CHK_Z(db->sync(true));

    // Copy file at this moment to mimic crash.
    std::string clone_path = filename + "_clone";
    TestSuite::copyfile(filename, clone_path);

    CHK_Z(jungle::DB::close(db));

    // Open clone.
    // Even with crash without manifest sync, all 15 logs should be there.
    CHK_Z(jungle::DB::open(&db, clone_path, config));
    // Before and after log flush, they should be visible.
    CHK_Z(verify(db, 15));
    CHK_Z(db->flushLogs());
    CHK_Z(verify(db, 15));
    CHK_Z(jungle::DB::close(db));

    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int sync_1st_file_wo_manifest_test(bool with_2nd_crash) {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db = nullptr;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    jungle::init(g_config);

    config.maxEntriesInLogFile = 10;
    config.skipManifestSync = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Do initial sync so that next sync will not write the manifest.
    CHK_Z(db->sync(true));

    // Write on the first log file and sync.
    CHK_Z(insert_keys(db, 0, 5));
    CHK_Z(db->sync(true));

    // Copy file at this moment to mimic crash.
    std::string clone_path = filename + "_clone";
    TestSuite::copyfile(filename, clone_path);

    CHK_Z(jungle::DB::close(db));

    // Open clone.
    // Even with crash without manifest sync, all 5 logs should be there.
    CHK_Z(jungle::DB::open(&db, clone_path, config));

    size_t exp_upto = 5;
    if (with_2nd_crash) {
        // Put more keys.
        CHK_Z(insert_keys(db, 5, 7));
        CHK_Z(db->sync(true));
        exp_upto = 7;

        // Mimic another crash.
        std::string clone_path2 = filename + "_clone2";
        TestSuite::copyfile(clone_path, clone_path2);

        CHK_Z(jungle::DB::close(db));

        // Open 2nd clone.
        // Even with crash without manifest sync, all 5 logs should be there.
        CHK_Z(jungle::DB::open(&db, clone_path2, config));
    }

    // Before and after log flush, they should be visible.
    CHK_Z(verify(db, exp_upto));
    CHK_Z(db->flushLogs());
    CHK_Z(verify(db, exp_upto));
    CHK_Z(jungle::DB::close(db));

    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int sync_1st_file_wo_manifest_and_then_graceful_shutdown_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db = nullptr;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    jungle::init(g_config);

    config.maxEntriesInLogFile = 10;
    config.skipManifestSync = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Do initial sync so that next sync will not write the manifest.
    CHK_Z(db->sync(true));

    // Write on the first log file and sync.
    CHK_Z(insert_keys(db, 0, 5));
    CHK_Z(db->sync(true));

    // Copy file at this moment to mimic crash.
    std::string clone_path = filename + "_clone";
    TestSuite::copyfile(filename, clone_path);

    CHK_Z(jungle::DB::close(db));

    // Open clone.
    // Even with crash without manifest sync, all 5 logs should be there.
    CHK_Z(jungle::DB::open(&db, clone_path, config));

    CHK_Z(db->sync(true));

    // Graceful shutdown.
    CHK_Z(jungle::DB::close(db));

    // Reopen.
    CHK_Z(jungle::DB::open(&db, clone_path, config));

    // Insert one more key.
    CHK_Z(insert_keys(db, 5, 6));

    size_t exp_upto = 6;

    // Before and after log flush, they should be visible.
    CHK_Z(verify(db, exp_upto));
    CHK_Z(db->sync(true));
    CHK_Z(db->flushLogs());
    CHK_Z(verify(db, exp_upto));
    CHK_Z(jungle::DB::close(db));

    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int sync_multiple_files_wo_manifest_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db = nullptr;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;
    jungle::init(g_config);

    config.maxEntriesInLogFile = 10;
    config.skipManifestSync = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    // Do initial sync so that next sync will not write the manifest.
    CHK_Z(db->sync(true));

    // Write on the multiple log files.
    CHK_Z(insert_keys(db, 0, 25));
    CHK_Z(db->sync(true));

    // Copy file at this moment to mimic crash.
    std::string clone_path = filename + "_clone";
    TestSuite::copyfile(filename, clone_path);

    CHK_Z(jungle::DB::close(db));

    // Open clone.
    // Even with crash without manifest sync, all 25 logs should be there.
    CHK_Z(jungle::DB::open(&db, clone_path, config));

    size_t exp_upto = 25;

    // Before and after log flush, they should be visible.
    CHK_Z(verify(db, exp_upto));
    CHK_Z(db->sync(true));
    CHK_Z(db->flushLogs());
    CHK_Z(verify(db, exp_upto));
    CHK_Z(jungle::DB::close(db));

    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}


int empty_flush_race_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config);
    jungle::DB* db = nullptr;

    jungle::GlobalConfig g_config;
    g_config.numFlusherThreads = 1;

    jungle::init(g_config);

    config.maxKeepingMemtables = 16;
    config.logSectionOnly = true;
    config.maxEntriesInLogFile = 10;
    config.allowOverwriteSeqNum = true;
    CHK_Z(jungle::DB::open(&db, filename, config));

    //   Test scenario:
    //
    // [T1] Write 10 logs to log file 0.
    // [T1] Attempt to write 5 more log files.
    // [T1] Add a new log file 1.
    //    [T2] Sync starts.
    //    [T2] Nothing in log file 1, `after_sync = -1`.
    // [T1] Append 5 logs to log file 1, now maxSeqnum = 15.
    //    [T2] update syncedSeqnum properly so that 5 logs should eventually be
    //         synced next time.


    for (size_t ii = 1; ii <= 10; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii, jungle::KV(key_str, val_str) ) );
    }
    CHK_Z(db->sync(false));

    EventAwaiter sync_ea;
    EventAwaiter write_continue_ea;
    EventAwaiter write_done_ea;

    std::thread sync_thread([&db, &sync_ea](){
        sync_ea.wait_ms(WAIT_MS);
        mm << "sync_thread: trigger sync\n";
        db->sync(false);
    });

    jungle::DebugParams dp;
    dp.addNewLogFileCb = [&sync_ea, &write_continue_ea]
                         (const jungle::DebugParams::GenericCbParams& pp) {
        // Once a new file is added, trigger sync in another thread.
        mm << "addNewLogFileCb: trigger sync in another thread\n";
        sync_ea.invoke();

        // When sync thread is at fsync, continue write.
        write_continue_ea.wait_ms(WAIT_MS);
        mm << "sync thread finished flushing memtable, "
              "now continue write into new file\n";
    };

    dp.afterMemTableFlushCb = [&write_continue_ea, &write_done_ea]
                             (const jungle::DebugParams::GenericCbParams& pp) {
        static size_t cnt = 0;
        if (cnt == 0) {
            // Skip for the first log file.
            cnt++;
            return;
        }

        mm << "afterMemTableFlushCb: continue write\n";
        write_continue_ea.invoke();

        // (sync thread) continue only after write to new file is done.
        write_done_ea.wait_ms(WAIT_MS);
        mm << "afterMemTableFlushCb: write done\n";
    };
    jungle::DB::setDebugParams(dp);
    jungle::DB::enableDebugCallbacks(true);
    DebugCbGuard dbg_guard;

    for (size_t ii = 11; ii <= 15; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii, jungle::KV(key_str, val_str) ) );
    }
    write_done_ea.invoke();
    if (sync_thread.joinable()) sync_thread.join();

    // Without callback, write more.
    jungle::DB::enableDebugCallbacks(false);
    for (size_t ii = 16; ii <= 18; ++ii) {
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        CHK_Z( db->setSN( ii, jungle::KV(key_str, val_str) ) );
    }
    CHK_Z(db->sync(false));


    // Close and reopen.
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, filename, config));

    size_t exp_upto = 18;
    // Before and after log flush, they should be visible.
    for (size_t ii = 1; ii <= exp_upto; ++ii) {
        TestSuite::setInfo("ii=%zu", ii);
        std::string key_str = "k" + TestSuite::lzStr(8, ii);
        std::string val_str = "v" + TestSuite::lzStr(16, ii);
        jungle::KV kv_out;
        jungle::KV::Holder h_kv_out(kv_out);
        CHK_Z(db->getSN(ii, kv_out));
        CHK_EQ(key_str, kv_out.key.toString());
        CHK_EQ(val_str, kv_out.value.toString());
    }

    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

} using namespace log_reclaim_test;

int main(int argc, char** argv) {
    // Extract dir path from the executable file path.
    std::string exec_file = argv[0];
    size_t pos = exec_file.rfind("/");
    if (pos == std::string::npos) {
        exec_file_path = "./";
    } else {
        exec_file_path = exec_file.substr(0, pos);
    }

    TestSuite ts(argc, argv);

    //ts.options.printTestMessage = true;
    ts.doTest("basic log reclaim test",
              basic_log_reclaim_test);

    ts.doTest("multi instances log reclaim test",
              multi_instances_reclaim_test);

    ts.doTest("reload log in reclaim mode test",
              reload_log_in_reclaim_mode_test);

    ts.doTest("async-sync test",
              async_sync_test);

    ts.doTest("crash after adding new log file test",
              crash_after_adding_new_log_file_test);

    ts.doTest("log rollback basic test",
              log_rollback_basic_test,
              TestRange<bool>( {true, false} ));

    ts.doTest("log rollback multi files test",
              log_rollback_multi_files_test);

    ts.doTest("log rollback and reclaim test",
              log_rollback_and_reclaim_test);

    ts.doTest("log rollback with concurrent write test",
              log_rollback_with_concurrent_write_test);

    ts.doTest("urgent reclaim test",
              urgent_reclaim_test);

    ts.doTest("log flush upto zero test",
              log_flush_zero_test);

    ts.doTest("moving to next log without sync test",
              moving_to_next_log_without_sync_test);

    ts.doTest("immediate log purging test",
              immediate_log_purging_test);

    ts.doTest("frequent sync test",
              frequent_sync_test);

    ts.doTest("overwrite seq multi log files test",
              overwrite_seq_multi_log_files_test);

    ts.doTest("void log file at the end test",
              void_log_file_at_the_end_test,
              TestRange<bool>( {false, true} ));

    ts.doTest("empty log store test",
              empty_log_store_test);

    ts.doTest("get log file info byseq race test",
              get_log_file_info_byseq_race_test);

    ts.doTest("manifest clone test",
              manifest_clone_test);

    ts.doTest("log reclaim with snapshot test",
              log_reclaim_with_snapshot_test);

    ts.doTest("snapshot on purged memtable test",
              snapshot_on_purged_memtable_test);

    ts.doTest("dedicated flusher test",
              dedicated_flusher_test);

    ts.doTest("sync without manifest test",
              sync_wo_manifest_test);

    ts.doTest("sync 1st file without manifest test",
              sync_1st_file_wo_manifest_test,
              TestRange<bool>( {false, true} ));

    ts.doTest("sync 1st file without manifest and then graceful shutdown test",
              sync_1st_file_wo_manifest_and_then_graceful_shutdown_test);

    ts.doTest("sync multiple files without manifest test",
              sync_multiple_files_wo_manifest_test);

    ts.doTest("empty flush race test",
              empty_flush_race_test);

    // These tests simulate a manifest/log file discrepancy after a crash,
    // where the log file and its manifest entry were not persisted together.
    // Recovery must not lose fsynced data or delete a log file with records.
    //
    // Manifest (min/synced) vs. physical log state at recovery.
    // Unless noted, log0 holds 445..450 and is consistent.
    // 453' is a later copy of seq 453 in the same file, written by an overwrite.
    //
    // | Test                        | Manifest                                 | Physical log                                |
    // |-----------------------------|------------------------------------------|---------------------------------------------|
    // | inconsistent manifest       | log2 451 or NIL/NIL                      | log2 451..455 (log0, log1: 431..450)        |
    // | stale synced seq            | log1 451/453                             | log1 451..456                               |
    // | stale seq before data tail  | log1 451/453, log2 NIL/NIL               | log1 451..456, log2 457..460                |
    // | stale seq before empty tail | log1 451/453, log2 NIL/NIL               | log1 451..456, log2 empty (removed)         |
    // | stale seq across rollovers  | log1 451/453, log2 457/NIL, log3 NIL/NIL | log1 451..456, log2 457..462, log3 463..465 |
    // | overwrite without rollback  | log1 451/453 or NIL/NIL                  | log1 451..453, 453'..456 or 451..456        |
    // | seq gap at rollover         | log1 451/453, log2 NIL/NIL               | log1 451..456, log2 470..473                |
    // | incomplete log              | log1 451/NIL or 451/456                  | log1 451..456 + 1 byte                      |
    ts.doTest("inconsistent manifest recovery test",
              inconsistent_manifest_recovery_test,
              TestRange<bool>( {false, true} ));

    ts.doTest("manifest crash with stale synced seq test",
              manifest_crash_stale_synced_test);

    ts.doTest("manifest crash with stale seq before data tail test",
              manifest_crash_stale_before_data_tail_test);

    ts.doTest("manifest crash with stale seq before empty tail test",
              manifest_crash_stale_before_empty_tail_test,
              TestRange<bool>( {false, true} ));

    ts.doTest("manifest crash with stale seq across rollovers test",
              manifest_crash_stale_across_rollovers_test);

    ts.doTest("manifest crash with overwrite test",
              manifest_crash_overwrite_test,
              TestRange<bool>( {false, true} ));

    ts.doTest("manifest crash with seq gap test",
              manifest_crash_seq_gap_test);

    ts.doTest("manifest crash with incomplete log test",
              manifest_crash_incomplete_tail_test,
              TestRange<bool>( {false, true} ));

    ts.doTest("manifest crash during recovery truncation test",
              manifest_crash_during_recovery_truncation_test);

    ts.doTest("corrupted log lost synced test",
              corrupted_log_lost_synced_test,
              TestRange<bool>( {false, true} ));
    ts.doTest("corrupted log torn before end test",
              corrupted_log_torn_before_end_test,
              TestRange<bool>( {false, true} ));
    ts.doTest("corrupted log overlap test",
              corrupted_log_overlap_test,
              TestRange<bool>( {false, true} ));
    ts.doTest("corrupted log drop all test",
              corrupted_log_drop_all_test,
              TestRange<bool>( {false, true} ));
    ts.doTest("corrupted log drop last flushed test",
              corrupted_log_drop_last_flushed_test);
    ts.doTest("corrupted log drop all flushed test",
              corrupted_log_drop_all_flushed_test);

    // TODO: expected behavior to be decided together with rollback crash handling.
#if 0
    ts.doTest("manifest crash with missing synced prefix test",
              manifest_crash_missing_synced_prefix_test);
#endif

#if 0
    ts.doTest("reload empty files test",
              reload_with_empty_files_test_load);
#endif

    return 0;
}
