#!/usr/bin/env tarantool
io.stdout:setvbuf('line')

local argparse = require('internal.argparse')
local clock = require('clock')
local fio = require('fio')
local log = require('log')
local uuid = require('uuid')
local root = fio.abspath(fio.pathjoin(fio.dirname(arg[0]), '..'))
package.path = root .. '/?.lua;' .. root .. '/?/init.lua;' .. package.path

local cluster = require('perf.lib.cluster')
local consts = require('vshard.consts')
local report = require('perf.lib.report')
local util = require('perf.lib.util')

local defaults = {
    replicasets = 2,
    instances_per_replicaset = 1,
    routers = 1,
    bucket_count = consts.DEFAULT_BUCKET_COUNT,
    generators = 1,
    fibers_per_generator = 256,
    payload_bytes = 128,
    rows = 100000,
    duration_seconds = 20,
    repetitions = 1,
    seed = 1,
    startup_timeout_seconds = 60,
    rpc_timeout_seconds = 5,
    cases = {
        'callro_get', 'callrw_get', 'callrw_replace',
        'callro_echo', 'callrw_echo',
    },
}

local help = [[
Usage: tarantool perf/run.lua [options]
  --replicasets N               Number of storage replica sets (default: %d)
  --instances-per-replicaset N  Instances including the master (default: %d)
  --routers N                   Separate router processes (default: %d)
  --bucket-count N              Total number of buckets (default: %d)
  --generators N                Separate load generator processes (default: %d)
  --fibers-per-generator N      Fibers per generator (default: %d)
  --payload-bytes N             Payload size for get/replace (default: %d)
  --rows N                      Total number of rows (default: %d)
  --memtx-memory N              Storage memtx bytes (Tarantool default)
  --duration-seconds N          Measurement window in seconds (default: %g)
  --repeat N                    Measurements per operation (default: %d)
  --seed N                      Base random seed (default: %d)
  --startup-timeout-seconds N   Setup, warmup and sync timeout (default: %g)
  --rpc-timeout-seconds N       Request timeout in seconds (default: %g)
  --operation NAME             Operation to measure; can be repeated
                               callro_get, callrw_get, callrw_replace,
                               callro_echo, callrw_echo (default: all)
  --no-warmup                   Disable warmup (enabled by default)
  --output FILE                 JSON output file (default: perf/output/...)
  --help                        Show this help
]]

local function parse_args(args)
    local opts = argparse.parse(args, {
        {'replicasets', 'number'},
        {'instances-per-replicaset', 'number'},
        {'routers', 'number'},
        {'bucket-count', 'number'},
        {'generators', 'number'},
        {'fibers-per-generator', 'number'},
        {'payload-bytes', 'number'},
        {'rows', 'number'},
        {'memtx-memory', 'number'},
        {'duration-seconds', 'number'},
        {'repeat', 'number'},
        {'seed', 'number'},
        {'startup-timeout-seconds', 'number'},
        {'rpc-timeout-seconds', 'number'},
        {'operation', 'string+'},
        {'no-warmup', 'boolean'},
        {'output', 'string'},
        {'help', 'boolean'},
    })
    assert(#opts == 0, 'Unexpected positional arguments')
    local cfg = {
        replicasets = opts.replicasets or defaults.replicasets,
        instances_per_replicaset = opts['instances-per-replicaset'] or
                                  defaults.instances_per_replicaset,
        routers = opts.routers or defaults.routers,
        bucket_count = opts['bucket-count'] or defaults.bucket_count,
        generators = opts.generators or defaults.generators,
        fibers_per_generator = opts['fibers-per-generator'] or
                               defaults.fibers_per_generator,
        payload_bytes = opts['payload-bytes'] or defaults.payload_bytes,
        rows = opts.rows or defaults.rows,
        memtx_memory = opts['memtx-memory'],
        duration_seconds = opts['duration-seconds'] or
                           defaults.duration_seconds,
        repetitions = opts['repeat'] or defaults.repetitions,
        seed = opts.seed or defaults.seed,
        startup_timeout_seconds = opts['startup-timeout-seconds'] or
                                  defaults.startup_timeout_seconds,
        rpc_timeout_seconds = opts['rpc-timeout-seconds'] or
                              defaults.rpc_timeout_seconds,
        cases = opts.operation or defaults.cases,
        warmup = not opts['no-warmup'],
    }
    for _, key in ipairs({
        'replicasets', 'instances_per_replicaset', 'routers', 'bucket_count',
        'generators', 'fibers_per_generator', 'payload_bytes', 'rows',
        'repetitions', 'seed',
    }) do
        local value = cfg[key]
        assert(value >= 0 and value < math.huge and value == math.floor(value),
               'Invalid ' .. key)
        assert(value > 0 or key == 'payload_bytes' or key == 'seed',
               key .. ' must be positive')
    end
    for _, key in ipairs({
        'duration_seconds', 'startup_timeout_seconds', 'rpc_timeout_seconds',
    }) do
        local value = cfg[key]
        assert(value > 0 and value < math.huge, 'Invalid ' .. key)
    end
    assert(cfg.bucket_count >= cfg.replicasets and cfg.bucket_count <= cfg.rows,
           'Invalid bucket_count')
    if cfg.memtx_memory then
        local value = cfg.memtx_memory
        assert(value > 0 and value < math.huge and value == math.floor(value),
               'Invalid memtx_memory')
    end
    local supported, seen = {}, {}
    for _, case in ipairs(defaults.cases) do
        supported[case] = true
    end
    for _, case in ipairs(cfg.cases) do
        assert(supported[case], 'Unknown operation: ' .. case)
        assert(not seen[case], 'Duplicate operation: ' .. case)
        seen[case] = true
    end
    return opts, cfg
end

local current, directory, result
local histograms = {}
local function save()
    util.write_json(fio.pathjoin(directory, 'results.json'), result)
end

local function print_logs()
    if directory then
        util.print_log(fio.pathjoin(directory, 'controller.log'))
    end
    if current then
        for _, node in ipairs(current.nodes) do
            util.print_log(fio.pathjoin(current.directory, node.name .. '.log'))
        end
    end
end

box.ctl.set_on_shutdown_timeout(10)
-- SIGTERM starts Tarantool shutdown with exit code 0; os.exit(1) in this
-- callback would not change it.
box.ctl.on_shutdown(function()
    if current then
        current:stop()
        result.status, result.failure = 'failed', 'Interrupted'
        save()
        io.stderr:write('Interrupted\n')
        print_logs()
        current = nil
    end
end)

local function run_case(cfg, binary, case, repetition)
    print(('# %s, repetition %d/%d'):format(case, repetition, cfg.repetitions))
    local path = fio.pathjoin(directory, case, tostring(repetition))
    current = cluster.new(cfg, root, binary, path)
    print('# Starting cluster...')
    local started = clock.monotonic()
    current:start()
    print(('# Cluster ready in %.2f s'):format(clock.monotonic() - started))
    if cfg.warmup then
        print('# Routing warmup...')
        local requests = current:warmup(case)
        current:sync()
        print(('# Routing warmup done: %d requests'):format(requests))
    end
    print(('# Measuring for %g s...'):format(cfg.duration_seconds))
    local generators = current:measure(case, cfg.duration_seconds)
    local row = report.add(result, case, generators, histograms)
    row.repetition_index = repetition
    util.write_json(fio.pathjoin(path, 'results.json'), {
        context = result.context,
        benchmarks = {row},
    })
    save()
    assert(row.errors == 0, row.error)
    for name, generator in pairs(generators) do
        assert(generator.iterations > 0,
               name .. ': no operations completed in the window')
    end
    current:sync()
    current:stop()
    current:cleanup()
    current = nil
    print(('# Completed %d ops in %g s'):format(row.iterations, row.real_time))
    print(('%s %.0f rps'):format(case, row.items_per_second))
end

local function print_config(cfg)
    print(('# %d replica sets, %d instances per replica set'):format(
        cfg.replicasets, cfg.instances_per_replicaset))
    print(('# %d routers, %d generators, %d fibers per generator'):format(
        cfg.routers, cfg.generators, cfg.fibers_per_generator))
    print(('# %d buckets, %d rows, %d payload bytes'):format(
        cfg.bucket_count, cfg.rows, cfg.payload_bytes))
    if cfg.memtx_memory then
        print(('# Storage memtx memory: %d bytes'):format(cfg.memtx_memory))
    end
    print('# Operations: ' .. table.concat(cfg.cases, ', '))
    print(('# %g s per measurement, %d repetitions, seed %d'):format(
        cfg.duration_seconds, cfg.repetitions, cfg.seed))
    print(('# Startup timeout: %g s, RPC timeout: %g s'):format(
        cfg.startup_timeout_seconds, cfg.rpc_timeout_seconds))
    print('# Routing warmup: ' .. (cfg.warmup and 'enabled' or 'disabled'))
end

local function print_result(row, repetition)
    print(('%-20s %10s %12.0f %10d %10d %10d %10d %10d'):format(
        row.name, repetition, row.items_per_second, row.latency_min_us,
        row.latency_max_us, row.latency_p50_us, row.latency_p75_us,
        row.latency_p99_us))
end

local function main()
    local opts, cfg = parse_args(arg)
    if opts.help then
        print(help:format(defaults.replicasets,
                          defaults.instances_per_replicaset, defaults.routers,
                          defaults.bucket_count, defaults.generators,
                          defaults.fibers_per_generator, defaults.payload_bytes,
                          defaults.rows, defaults.duration_seconds,
                          defaults.repetitions, defaults.seed,
                          defaults.startup_timeout_seconds,
                          defaults.rpc_timeout_seconds))
        return
    end
    local binary = fio.readlink('/proc/self/exe') or fio.abspath(arg[-1])
    local suffix = os.date('!%Y%m%dT%H%M%S') .. '-' .. uuid.str()
    local output = opts.output and fio.abspath(opts.output) or
                   fio.pathjoin(root, 'perf/output', suffix, 'vshard.json')
    assert(output:match('%.json$'), 'Output must be a .json file')
    local path = fio.pathjoin(fio.dirname(output),
                              fio.basename(output, '.json'))
    assert(not fio.path.exists(output), 'Output already exists: ' .. output)
    assert(not fio.path.exists(path), 'Log directory already exists: ' .. path)
    directory = path
    assert(fio.mktree(directory))
    log.cfg({log = fio.pathjoin(directory, 'controller.log')})
    result = report.new(cfg, root)
    print_config(cfg)
    print('# Results: ' .. output)
    save()
    for _, case in ipairs(cfg.cases) do
        for repetition = 1, cfg.repetitions do
            run_case(cfg, binary, case, repetition)
        end
    end
    print('# Summary:')
    print_config(cfg)
    print('# Latency in microseconds:')
    print(('%-20s %10s %12s %10s %10s %10s %10s %10s'):format(
        'Operation', 'Repetition', 'RPS', 'min', 'max', 'p50', 'p75', 'p99'))
    for _, row in ipairs(result.benchmarks) do
        print_result(row, row.repetition_index)
    end
    report.aggregate(result, histograms)
    if cfg.repetitions > 1 then
        for _, row in ipairs(result.benchmarks) do
            print_result(row, 'all')
        end
    end
    result.status = 'complete'
    save()
    util.write_json(output, {
        context = result.context,
        benchmarks = result.benchmarks,
    })
end

local ok, err = xpcall(main, function(value)
    return debug.traceback(tostring(value), 2)
end)
if not ok then
    if current then
        current:stop()
    end
    if result then
        result.status, result.failure = 'failed', err
        save()
    end
    io.stderr:write(err .. '\n')
    print_logs()
    current = nil
end
os.exit(ok and 0 or 1)
