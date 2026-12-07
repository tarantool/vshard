local t = require('luatest')
local clock = require('clock')
local fiber = require('fiber')
local msgpack = require('msgpack')
local report = require('perf.lib.report')
local workload = require('perf.lib.workload')

local g = t.group('perf_unit')

g.test_early_generator_wakeup = function()
    local cfg = {
        fibers_per_generator = 1,
        bucket_count = 1,
        rows = 1,
        seed = 1,
        rpc_timeout_seconds = 1,
    }
    local monotonic = clock.monotonic
    local sleep = fiber.sleep
    local now, sleeps = 0, 0
    -- An exact binary fraction that rounds to 2 us.
    local step = 2 ^ -19
    local requests = {}
    clock.monotonic = function() return now end
    fiber.sleep = function()
        sleeps = sleeps + 1
        now = sleeps == 1 and 9 or 10
    end
    local connection = {
        call = function()
            table.insert(requests, now)
            now = now + step
            return {1}
        end,
    }
    local ok, result = pcall(workload.run, {connection}, cfg, 'callro_get',
                             1, 10, step * 2)
    clock.monotonic = monotonic
    fiber.sleep = sleep
    t.assert(ok, tostring(result))
    t.assert_equals(requests, {10, 10 + step})
    t.assert_equals(result.iterations, 1)
    t.assert_equals(result.errors, 0)
    t.assert_equals(result.latency_histogram, {[2] = 1})
    result = msgpack.decode(msgpack.encode(result))
    t.assert_equals(result.latency_histogram, {[2] = 1})
end

g.test_report_aggregation = function()
    local result = {
        context = {config = {duration_seconds = 2}},
        benchmarks = {},
    }
    local histograms = {}
    local generators = {
        generator_1 = {
            iterations = 75,
            errors = 0,
            latency_histogram = {[0] = 1, [10] = 49, [20] = 25},
        },
        generator_2 = {
            iterations = 25,
            errors = 0,
            latency_histogram = {[30] = 24, [10000000] = 1},
        },
    }
    generators = msgpack.decode(msgpack.encode(generators))
    local row = report.add(result, 'callro_get', generators, histograms)
    t.assert_equals(row.latency_min_us, 0)
    t.assert_equals(row.latency_max_us, 10000000)
    t.assert_equals(row.latency_p50_us, 10)
    t.assert_equals(row.latency_p75_us, 20)
    t.assert_equals(row.latency_p99_us, 30)
    t.assert_equals(row.items_per_second, 50)

    report.add(result, 'callro_get', {
        generator_1 = {
            iterations = 200,
            errors = 0,
            latency_histogram = {[100] = 200},
        },
    }, histograms)
    report.add(result, 'callrw_replace', {
        generator_1 = {
            iterations = 1,
            errors = 0,
            latency_histogram = {[7] = 1},
        },
    }, histograms)
    report.aggregate(result, histograms)
    row = result.benchmarks[1]
    t.assert_equals(row.latency_min_us, 0)
    t.assert_equals(row.latency_max_us, 10000000)
    t.assert_equals(row.latency_p50_us, 100)
    t.assert_equals(row.latency_p75_us, 100)
    t.assert_equals(row.latency_p99_us, 100)
    t.assert_equals(row.items_per_second, 75)
    t.assert_equals(row.items_per_second_min, 50)
    t.assert_equals(row.items_per_second_max, 100)
    row = result.benchmarks[2]
    t.assert_equals(row.latency_min_us, 7)
    t.assert_equals(row.latency_max_us, 7)
    t.assert_equals(row.latency_p50_us, 7)
    t.assert_equals(row.latency_p75_us, 7)
    t.assert_equals(row.latency_p99_us, 7)
    t.assert_equals(row.items_per_second, 0.5)
    t.assert_equals(row.items_per_second_min, 0.5)
    t.assert_equals(row.items_per_second_max, 0.5)
end

g.test_warmup_all_buckets = function()
    local cfg = {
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
        t.assert_equals(workload.warmup(routers, cfg, case[1]), 14)
        for _, buckets in ipairs(visits) do
            t.assert_equals(buckets, {1, 1, 1, 1, 1, 1, 1})
        end
    end
end
