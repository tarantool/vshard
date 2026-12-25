local t = require('luatest')
local clock = require('clock')
local fiber = require('fiber')
local msgpack = require('msgpack')
local treegen = require('luatest.treegen')
local generator = require('perf.instances.generator')
local report = require('perf.lib.report')

local g = t.group('perf_unit')

g.test_measurement_window = function()
    -- An exact binary fraction that rounds to 2 us.
    local step = 2 ^ -19
    local cfg = {
        fibers_per_generator = 1,
        bucket_count = 1,
        rows = 1,
        seed = 1,
        rpc_timeout_seconds = 1,
        duration_seconds = step * 2,
    }
    local monotonic = clock.monotonic
    local sleep = fiber.sleep
    local now = 0
    local function measure(run)
        local sleeps = 0
        now = 0
        clock.monotonic = function() return now end
        fiber.sleep = function()
            sleeps = sleeps + 1
            now = sleeps == 1 and 9 or 10
        end
        local ok, result = pcall(run, 10)
        clock.monotonic = monotonic
        fiber.sleep = sleep
        return ok, result
    end

    local requests = {}
    local connection = {
        call = function()
            table.insert(requests, now)
            now = now + step
            return {1}
        end,
    }
    local run = generator.prepare({connection}, cfg, 'callro_get', 1)
    fiber.sleep(0)
    t.assert_equals(requests, {})
    local ok, result = measure(run)
    t.assert(ok, tostring(result))
    t.assert_equals(requests, {10, 10 + step})
    t.assert_equals(result, {[2] = 1})
    t.assert_equals(msgpack.decode(msgpack.encode(result)), {[2] = 1})

    -- A late failure must still fail the run.
    connection.call = function()
        now = 11
        return nil, {message = 'Router error'}
    end
    run = generator.prepare({connection}, cfg, 'callro_get', 1)
    ok, result = measure(run)
    t.assert_not(ok)
    t.assert_str_contains(tostring(result), 'Router error')
end

g.test_report_aggregation = function()
    local directory = treegen.prepare_directory({})
    local cfg = {duration_seconds = 2, cases = {'callro_get', 'callrw_replace'}}
    local result = report.new(cfg, '.', directory)
    local histograms = {
        generator_1 = {[0] = 1, [10] = 49, [20] = 25},
        generator_2 = {[30] = 24, [10000000] = 1},
    }
    local row = report.add(result, 'callro_get', 1, histograms)
    t.assert_equals(row.iterations, 100)
    t.assert_equals(row.latency_min_us, 0)
    t.assert_equals(row.latency_max_us, 10000000)
    t.assert_equals(row.latency_p50_us, 10)
    t.assert_equals(row.latency_p75_us, 20)
    t.assert_equals(row.latency_p99_us, 30)
    t.assert_equals(row.items_per_second, 50)

    report.add(result, 'callro_get', 2, {generator_1 = {[100] = 200}})
    report.add(result, 'callrw_replace', 1, {generator_1 = {[7] = 1}})
    local benchmarks = report.aggregate(result)
    row = benchmarks[1]
    t.assert_equals(row.latency_min_us, 0)
    t.assert_equals(row.latency_max_us, 10000000)
    t.assert_equals(row.latency_p50_us, 100)
    t.assert_equals(row.latency_p75_us, 100)
    t.assert_equals(row.latency_p99_us, 100)
    t.assert_equals(row.items_per_second, 75)
    t.assert_equals(row.items_per_second_min, 50)
    t.assert_equals(row.items_per_second_max, 100)
    row = benchmarks[2]
    t.assert_equals(row.latency_min_us, 7)
    t.assert_equals(row.latency_max_us, 7)
    t.assert_equals(row.latency_p50_us, 7)
    t.assert_equals(row.latency_p75_us, 7)
    t.assert_equals(row.latency_p99_us, 7)
    t.assert_equals(row.items_per_second, 0.5)
    t.assert_equals(row.items_per_second_min, 0.5)
    t.assert_equals(row.items_per_second_max, 0.5)

    -- Summing fractional durations can push the mean outside the RPS range.
    cfg = {duration_seconds = 0.077, cases = {'callrw_get'}}
    result = report.new(cfg, '.', treegen.prepare_directory({}))
    for i = 1, 3 do
        report.add(result, 'callrw_get', i, {generator_1 = {[10] = 512}})
    end
    row = report.aggregate(result)[1]
    t.assert_equals(row.items_per_second, row.items_per_second_min)
    t.assert_equals(row.items_per_second, row.items_per_second_max)
end

g.test_warmup_all_buckets = function()
    local cfg = {
        generators = 2,
        fibers_per_generator = 3,
        bucket_count = 7,
        rpc_timeout_seconds = 1,
        payload_bytes = 0,
    }
    local cases = {
        {'callro_get', 'vshard.router.callro', 'box.space.perf_data:get'},
        {'callrw_get', 'vshard.router.callrw', 'box.space.perf_data:get'},
        {'callrw_replace', 'vshard.router.callrw', 'box.space.perf_data:replace'},
        {'callro_echo', 'vshard.router.callro', 'perf.echo'},
        {'callrw_echo', 'vshard.router.callrw', 'perf.echo'},
    }
    for _, case in ipairs(cases) do
        local routers, visits = {}, {}
        for index = 1, 2 do
            visits[index] = {}
            routers[index] = {
                call = function(_, method, request)
                    fiber.sleep(0)
                    local bucket = request[1]
                    t.assert_equals(method, case[2])
                    t.assert_equals(request[2], case[3])
                    local key = case[1] == 'callrw_replace' and
                                request[3][1][1] or request[3][1]
                    t.assert_equals(key, bucket)
                    visits[index][bucket] = (visits[index][bucket] or 0) + 1
                    if case[3] == 'perf.echo' then
                        return key
                    end
                    return {key}
                end,
            }
        end
        t.assert_equals(generator.warmup(routers, cfg, case[1], 1), 8)
        for _, buckets in ipairs(visits) do
            t.assert_equals(buckets, {[1] = 1, [3] = 1, [5] = 1, [7] = 1})
        end
        t.assert_equals(generator.warmup(routers, cfg, case[1], 2), 6)
        for _, buckets in ipairs(visits) do
            t.assert_equals(buckets, {1, 1, 1, 1, 1, 1, 1})
        end
    end
end
