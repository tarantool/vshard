#!/usr/bin/env tarantool
-- Flush each progress line when stdout is redirected, as in CI.
io.stdout:setvbuf('line')

local fio = require('fio')
local fun = require('fun')
local log = require('log')
local root = fio.abspath(fio.pathjoin(fio.dirname(arg[0]), '..'))
package.path = root .. '/?.lua;' .. root .. '/?/init.lua;' .. package.path

local cluster = require('perf.lib.cluster')
local consts = require('vshard.consts')
local report = require('perf.lib.report')
local util = require('perf.lib.util')

local operations = {
    'callro_get', 'callrw_get', 'callrw_replace', 'callro_echo', 'callrw_echo',
}

local validators = {
    ['positive integer'] = util.is_positive_integer,
    ['positive number'] = util.is_positive_number,
    ['non-negative integer'] = function(value)
        return value == 0 or util.is_positive_integer(value)
    end,
}

local cfg_template = {
    {
        name = 'replicasets', type = 'positive integer',
        description = 'Number of storage replica sets',
        is_optional = true, default = 2,
    },
    {
        name = 'instances_per_replicaset', type = 'positive integer',
        description = 'Instances including the master',
        is_optional = true, default = 1,
    },
    {
        name = 'routers', type = 'positive integer',
        description = 'Separate router processes',
        is_optional = true, default = 1,
    },
    {
        name = 'bucket_count', type = 'positive integer',
        description = 'Total number of buckets',
        is_optional = true, default = consts.DEFAULT_BUCKET_COUNT,
    },
    {
        name = 'generators', type = 'positive integer',
        description = 'Separate load generator processes',
        is_optional = true, default = 1,
    },
    {
        name = 'fibers_per_generator', type = 'positive integer',
        description = 'Fibers per generator',
        is_optional = true, default = 256,
    },
    {
        name = 'duration_seconds', type = 'positive number',
        description = 'Measurement window in seconds',
        is_optional = true, default = 20,
    },
    {
        name = 'repeat', type = 'positive integer',
        description = 'Measurements per operation',
        is_optional = true, default = 1,
    },
    {
        name = 'seed', type = 'non-negative integer',
        description = 'Base random seed',
        is_optional = true, default = 1,
    },
    {
        name = 'operation', type = 'string', argument = 'NAME',
        description = 'Operation to measure; can be repeated (default: all)',
        is_optional = true, multiple = true,
    },
    {
        name = 'output', type = 'string', argument = 'FILE',
        description = 'JSON output file (default: perf/output/...)',
        is_optional = true,
    },
    {
        name = 'check', type = 'string', argument = 'FILE',
        description = 'Check an existing report without running benchmarks',
        is_optional = true,
    },
    {
        name = 'help', type = 'boolean', description = 'Show this help',
        is_optional = true,
    },
}

local function option_name(spec)
    return '--' .. spec.name:gsub('_', '-')
end

local function print_help()
    print('Usage: tarantool perf/run.lua [options]')
    for _, spec in ipairs(cfg_template) do
        local name = option_name(spec)
        local description = spec.description
        if validators[spec.type] then
            name = name .. ' N'
            description = description .. ' (default: ' .. spec.default .. ')'
        elseif spec.argument then
            name = name .. ' ' .. spec.argument
        end
        print(('  %-28s %s'):format(name, description))
    end
    print('Operations: ' .. table.concat(operations, ', '))
end

local function find_option(name)
    for _, spec in ipairs(cfg_template) do
        if option_name(spec) == name then
            return spec
        end
    end
    error('Unknown option: ' .. name)
end

local function parse_args(args)
    local opts = {}
    local i = 1
    while i <= #args do
        assert(args[i]:startswith('--'),
               'Unexpected positional argument: ' .. args[i])
        local name, value = args[i]:match('^([^=]+)=(.*)$')
        name = name or args[i]
        local spec = find_option(name)
        local key = spec.name
        if spec.type == 'boolean' then
            assert(value == nil, 'Unexpected value for ' .. name)
            value = true
        elseif value == nil then
            i = i + 1
            value = args[i]
            assert(value and not value:startswith('--'),
                   'Missing value for ' .. name)
        end
        if spec.multiple then
            opts[key] = opts[key] or {}
            table.insert(opts[key], value)
        else
            opts[key] = value
        end
        i = i + 1
    end
    local cfg = {
        cases = opts.operation or operations,
        payload_bytes = 128,
        rows = 100000,
        startup_timeout_seconds = 60,
        rpc_timeout_seconds = 5,
    }
    for _, spec in ipairs(cfg_template) do
        local validate = validators[spec.type]
        if validate then
            local value = opts[spec.name]
            if value == nil and spec.is_optional then
                value = spec.default
            end
            value = tonumber(value)
            assert(validate(value), 'Invalid ' .. option_name(spec))
            cfg[spec.name] = value
        end
    end
    assert(cfg.bucket_count >= cfg.replicasets and cfg.bucket_count <= cfg.rows,
           'Invalid --bucket-count')
    local seen = {}
    for _, case in ipairs(cfg.cases) do
        assert(fun.index_of(case, operations), 'Unknown operation: ' .. case)
        assert(not seen[case], 'Duplicate operation: ' .. case)
        seen[case] = true
    end
    return opts, cfg
end

-- One cluster for all measurements, also stopped on shutdown.
local current_cluster

-- Report updated after each measurement and on failure.
local results

-- Stop the cluster and preserve diagnostics for errors and interrupted runs.
local function fail_run(reason)
    if current_cluster then
        current_cluster:stop()
    end
    if results then
        report.save(results, 'failed', reason)
    end
    io.stderr:write(reason .. '\n')
    if current_cluster then
        current_cluster:print_logs()
        current_cluster = nil
    end
end

-- Stopping children may take the default shutdown timeout of 3 seconds.
-- Leave time to save results and print diagnostics afterward.
box.ctl.set_on_shutdown_timeout(10)
-- SIGTERM starts Tarantool shutdown with exit code 0; os.exit(1) in this
-- callback would not change it.
box.ctl.on_shutdown(function()
    if current_cluster then
        fail_run('Interrupted')
    end
end)

local function main()
    local opts, cfg = parse_args(arg)
    if opts.help then
        print_help()
        return
    end
    if opts.check then
        assert(not opts.output, 'Cannot combine --check and --output')
        return report.check(opts.check, cfg)
    end
    local output, directory = report.prepare_output(root, opts.output)
    log.cfg({log = fio.pathjoin(directory, 'controller.log')})
    results = report.new(cfg, root, directory)
    report.print_config(cfg)
    print('# Results: ' .. output)
    current_cluster = cluster.new(cfg, root, directory)
    current_cluster:start()
    for _, case in ipairs(cfg.cases) do
        for repetition = 1, cfg['repeat'] do
            print()
            print(('# %s, repetition %d/%d'):format(case, repetition,
                                                    cfg['repeat']))
            print(('# Measuring for %g s...'):format(cfg.duration_seconds))
            local measurement = current_cluster:measure(case)
            report.add(results, case, repetition, measurement)
            current_cluster:sync()
        end
    end
    current_cluster:stop()
    current_cluster:cleanup()
    current_cluster = nil
    report.finish(results, output)
end

local ok, err = xpcall(main, function(value)
    return debug.traceback(tostring(value), 2)
end)
if not ok then
    fail_run(err)
end
os.exit(ok and 0 or 1)
