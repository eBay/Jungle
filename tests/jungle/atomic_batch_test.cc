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

#include <filesystem>
#include <vector>

#include <stdio.h>

#ifdef __linux__
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

static size_t NUM_DBS = 3;
static size_t NUM_VERIFIER = 4;
static size_t NUM_KEYS = 10;

static std::atomic<uint64_t> batch_counter(1);

int do_atomic_batch(const std::vector< jungle::DB* >& db_vector) {
#if 1
    std::list<jungle::Record> recs_to_free;
    jungle::GlobalBatch g_batch;
    std::string counter_string = std::to_string( batch_counter.fetch_add(1) );
    for (auto& entry: db_vector) {
        jungle::DB* db = entry;
        std::list<jungle::Record> recs;
        for (size_t ii=0; ii<NUM_KEYS; ++ii) {
            jungle::Record rr;
            std::string key_str = "k" + TestSuite::lzStr(4, ii);
            std::string val_str = counter_string;
            rr.kv.alloc(key_str, val_str);
            recs.push_back(rr);
            recs_to_free.push_back(rr);
        }
        g_batch.addBatch(db, recs);
    }
    CHK_Z( g_batch.execute() );
    for (jungle::Record& rr: recs_to_free) {
        rr.free();
    }

#else
    // Same set but without global batch, should fail.
    std::string counter_string = std::to_string( batch_counter.fetch_add(1) );
    for (auto& entry: db_vector) {
        jungle::DB* db = entry;
        for (size_t ii=0; ii<NUM_KEYS; ++ii) {
            jungle::Record rr;
            std::string key_str = "k" + TestSuite::lzStr(4, ii);
            std::string val_str = counter_string;
            CHK_Z( db->set( jungle::KV(key_str, val_str) ) );
        }
    }
#endif
    return 0;
}

struct WorkerArgs : public TestSuite::ThreadArgs {
    std::vector< jungle::DB* >* dbVector;
    std::atomic<bool>* stopSignal;
};

int writer_thread(TestSuite::ThreadArgs* base_args) {
    WorkerArgs* args = static_cast<WorkerArgs*>(base_args);

    TestSuite::WorkloadGenerator wg(100);

    while (!args->stopSignal->load()) {
        if (!wg.getNumOpsToDo()) {
            TestSuite::sleep_ms(1);
            continue;
        }
        CHK_Z( do_atomic_batch(*args->dbVector) );
        wg.addNumOpsDone(1);
    }
    return 0;
}

int verifier_thread(TestSuite::ThreadArgs* base_args) {
    WorkerArgs* args = static_cast<WorkerArgs*>(base_args);

    uint64_t prev_value = 0;
    while (!args->stopSignal->load()) {
        auto entry = args->dbVector->begin();
        while (entry != args->dbVector->end()) {
            jungle::DB* db = *entry;

            // Pick any random key and check value.
            size_t rr = rand() % NUM_KEYS;
            std::string key_str = "k" + TestSuite::lzStr(4, rr);
            jungle::SizedBuf value_out;
            jungle::SizedBuf::Holder h(value_out);
            CHK_Z( db->get( jungle::SizedBuf(key_str), value_out ) );
            uint64_t cur_value = std::stol(value_out.toString());

            // `cur_value` shouldn't be smaller than prev_value
            CHK_GTEQ(cur_value, prev_value);
            prev_value = cur_value;

            entry++;
        }
    }
    return 0;
}

int global_batch_with_readers_test() {
    std::string filename_base;
    TEST_SUITE_PREPARE_PATH(filename_base);

    jungle::Status s;
    jungle::DBConfig config;
    TEST_CUSTOM_DB_CONFIG(config)
    std::vector< jungle::DB* > db_vector(NUM_DBS);

    for (size_t ii=0; ii<NUM_DBS; ++ii) {
        std::string filename = filename_base + "_" + std::to_string(ii);
        CHK_Z( jungle::DB::open(&db_vector[ii], filename, config) );
    }

    // Do an initial batch.
    do_atomic_batch(db_vector);

    std::atomic<bool> stop_signal(false);

    WorkerArgs w_args;
    w_args.dbVector = &db_vector;
    w_args.stopSignal = &stop_signal;
    TestSuite::ThreadHolder w_holder(&w_args, writer_thread, nullptr);

    std::vector< TestSuite::ThreadHolder > v_holders(NUM_VERIFIER);
    for (auto& entry: v_holders) {
        TestSuite::ThreadHolder& hh = entry;
        hh.spawn(&w_args, verifier_thread, nullptr);
    }
    TestSuite::sleep_sec(5, "wait 5 seconds");

    stop_signal = true;
    w_holder.join();
    CHK_Z(w_holder.getResult());

    for (auto& entry: v_holders) {
        TestSuite::ThreadHolder& hh = entry;
        hh.join();
        CHK_Z(hh.getResult());
    }

    for (auto& entry: db_vector) {
        jungle::DB* db = entry;
        CHK_Z(jungle::DB::close(db));
    }
    CHK_Z(jungle::shutdown());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

#ifdef __linux__
/**
 * Force a short write to a new WAL header, then verify the complete retry after
 * reopen.
 */
int retry_wal_rollover_in_child(const std::string& path, bool batch) {
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    config.logSectionOnly = true;
    config.maxEntriesInLogFile = 1;
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, path, config));
    CHK_Z(db->set(jungle::KV("original", "old")));
    CHK_Z(db->sync(true));

    std::list<jungle::Record> records(2);
    records.front().kv = jungle::KV(jungle::SizedBuf("first"), jungle::SizedBuf("one"));
    records.back().kv = jungle::KV(jungle::SizedBuf("second"), jungle::SizedBuf("two"));
    // Apply the same record through each supported single-database write entry
    // point.
    const auto write = [&] { return batch ? db->setRecordBatch(records) : db->set(records.front().kv); };

    struct rlimit prior_limit;
    CHK_Z(getrlimit(RLIMIT_FSIZE, &prior_limit));
    struct rlimit short_limit = prior_limit;
    short_limit.rlim_cur = 6;
    CHK_OK(signal(SIGXFSZ, SIG_IGN) != SIG_ERR);
    CHK_Z(setrlimit(RLIMIT_FSIZE, &short_limit));
    const jungle::Status failed_write = write();
    CHK_Z(setrlimit(RLIMIT_FSIZE, &prior_limit));
    CHK_FALSE(failed_write.ok());

    jungle::SizedBuf value;
    jungle::SizedBuf::Holder free_value(value);
    CHK_FALSE(db->get("first", value).ok());
    CHK_FALSE(db->get("second", value).ok());
    CHK_Z(write());
    CHK_Z(db->sync(true));
    const std::string clone = path + "_reopen";
    TestSuite::copyfile(path, clone);
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, clone, config));
    CHK_Z(db->get("original", value));
    CHK_EQ(std::string("old"), value.toString());
    value.free();
    CHK_Z(db->get("first", value));
    CHK_EQ(std::string("one"), value.toString());
    value.free();
    if (batch) {
        CHK_Z(db->get("second", value));
        CHK_EQ(std::string("two"), value.toString());
    }
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    return 0;
}

/**
 * Keep the file-size limit and the test writer in a separate process.
 */
int retry_wal_rollover_test(bool batch) {
    std::string path;
    TEST_SUITE_PREPARE_PATH(path);
    const pid_t child = fork();
    CHK_OK(child >= 0);
    if (child == 0) {
        _exit(retry_wal_rollover_in_child(path, batch) == 0 ? 0 : 1);
    }
    int child_status = 0;
    CHK_EQ(child, waitpid(child, &child_status, 0));
    CHK_Z(child_status);
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}
#endif

/**
 * Reuse an empty recovered WAL when a record batch already fits in its reserved
 * sequence range.
 */
int batch_reuses_recovered_empty_wal_test() {
    std::string path;
    TEST_SUITE_PREPARE_PATH(path);
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    config.maxEntriesInLogFile = 1;
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, path, config));
    CHK_Z(db->set(jungle::KV("original", "first")));
    CHK_Z(db->sync(true));
    CHK_Z(db->set(jungle::KV("private", "unsynced")));

    const std::string clone = path + "_reopen";
    TestSuite::copyfile(path, clone);
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::DB::open(&db, clone, config));
    CHK_OK(std::filesystem::exists(std::filesystem::path(clone) / "log0000_00000001"));
    std::list<jungle::Record> records(2);
    records.front().kv = jungle::KV(jungle::SizedBuf("a"), jungle::SizedBuf("second"));
    records.back().kv = jungle::KV(jungle::SizedBuf("b"), jungle::SizedBuf("third"));
    CHK_Z(db->setRecordBatch(records));
    CHK_Z(db->sync(true));
    CHK_FALSE(std::filesystem::exists(std::filesystem::path(clone) / "log0000_00000002"));
    jungle::Record point;
    jungle::Record::Holder free_point(point);
    CHK_Z(db->getRecord(2, point));
    CHK_EQ(std::string("second"), point.kv.value.toString());
    point.free();
    CHK_Z(db->getRecord(3, point));
    CHK_EQ(std::string("third"), point.kv.value.toString());
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

/**
 * Invoke the new log file callback when a single-DB batch rotates a full log.
 */
int batch_rotation_invokes_callback_test() {
    std::string path;
    TEST_SUITE_PREPARE_PATH(path);
    jungle::GlobalConfig global;
    global.numFlusherThreads = 0;
    CHK_Z(jungle::init(global));
    jungle::DBConfig config;
    config.maxEntriesInLogFile = 1;
    jungle::DB* db = nullptr;
    CHK_Z(jungle::DB::open(&db, path, config));

    size_t num_new_log_files = 0;
    jungle::DebugParams dp;
    dp.addNewLogFileCb = [&](const jungle::DebugParams::GenericCbParams& pp) {
        num_new_log_files++;
    };
    jungle::DB::setDebugParams(dp);
    jungle::DB::enableDebugCallbacks(true);

    std::list<jungle::Record> records(2);
    records.front().kv = jungle::KV(jungle::SizedBuf("a"), jungle::SizedBuf("one"));
    records.back().kv = jungle::KV(jungle::SizedBuf("b"), jungle::SizedBuf("two"));
    // The first batch fits in the empty log, the second one rotates it.
    CHK_Z(db->setRecordBatch(records));
    CHK_EQ(0, num_new_log_files);
    CHK_Z(db->setRecordBatch(records));
    CHK_EQ(1, num_new_log_files);

    jungle::DB::enableDebugCallbacks(false);
    CHK_Z(jungle::DB::close(db));
    CHK_Z(jungle::shutdown());
    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    //ts.options.printTestMessage = true;
#ifdef __linux__
    ts.doTest("retry WAL rollover", retry_wal_rollover_test, TestRange<bool>({false, true}));
#endif
    ts.doTest("global batch with multiple readers test", global_batch_with_readers_test);
    ts.doTest("batch reuses recovered empty WAL", batch_reuses_recovered_empty_wal_test);
    ts.doTest("batch rotation invokes callback", batch_rotation_invokes_callback_test);

    return 0;
}

