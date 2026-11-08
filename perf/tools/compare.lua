#!/usr/bin/env tarantool
local fio = require('fio')
local root = fio.abspath(fio.pathjoin(fio.dirname(arg[0]), '../..'))
package.path = root .. '/?.lua;' .. root .. '/?/init.lua;' .. package.path

local argparse = require('internal.argparse')
local json = require('json')
local util = require('perf.lib.util')

local function check_context(context, path, reference)
    assert(type(context) == 'table', 'Missing context in ' .. path)
    assert(type(context.config) == 'table', 'Missing config in ' .. path)
    assert(type(context.tarantool_version) == 'string' and
           context.tarantool_version ~= '',
           'Missing Tarantool version in ' .. path)
    local config = table.copy(context.config)
    -- Operations and total repetition counts are checked in the result rows.
    config.cases, config['repeat'] = nil, nil
    config.tarantool_version = context.tarantool_version
    if not reference then
        return {config = config, path = path}
    end
    local keys = table.copy(reference.config)
    for key, value in pairs(config) do
        keys[key] = value
    end
    for key in pairs(keys) do
        local expected, actual = reference.config[key], config[key]
        if not table.equals(expected, actual) then
            error(('Different %s: %s in %s, %s in %s'):format(
                key, json.encode(expected), reference.path,
                json.encode(actual), path))
        end
    end
    return reference
end

local function check_row(row, path)
    assert(type(row) == 'table', 'Invalid benchmark in ' .. path)
    assert(type(row.name) == 'string' and row.name ~= '',
           'Invalid benchmark name in ' .. path)
    assert(row.errors == nil or row.errors == 0,
           'Benchmark errors in ' .. path .. ': ' .. row.name)
    local rps = row.items_per_second
    assert(util.is_positive_number(rps), 'Invalid RPS in ' .. path)
    local repetitions = row.repetitions
    assert(repetitions == nil or util.is_positive_integer(repetitions),
           'Invalid repetitions in ' .. path)
    local min, max = row.items_per_second_min, row.items_per_second_max
    assert(min == nil or (util.is_positive_number(min) and min <= rps),
           'Invalid items_per_second_min in ' .. path)
    assert(max == nil or (util.is_positive_number(max) and max >= rps),
           'Invalid items_per_second_max in ' .. path)
end

local function read_results(paths, reference)
    local rows, seen_paths = {}, {}
    for _, path in ipairs(paths) do
        local absolute = fio.abspath(path)
        assert(not seen_paths[absolute], 'Duplicate result file: ' .. path)
        seen_paths[absolute] = true
        local report = util.read_json(path)
        assert(type(report) == 'table', 'Invalid report in ' .. path)
        assert(report.status == nil or report.status == 'complete',
               'Benchmark did not complete: ' .. path)
        assert(type(report.benchmarks) == 'table',
               'Invalid benchmarks in ' .. path)
        assert(#report.benchmarks > 0, 'No benchmarks in ' .. path)
        reference = check_context(report.context, path, reference)
        local seen = {}
        for _, row in ipairs(report.benchmarks) do
            check_row(row, path)
            local name = row.name
            assert(not seen[name], 'Duplicate benchmark: ' .. name)
            seen[name] = true
            local rps = row.items_per_second
            local repetitions = row.repetitions or 1
            local min = row.items_per_second_min or rps
            local max = row.items_per_second_max or rps
            local stats = rows[name] or
                          {sum = 0, count = 0, min = min, max = max}
            stats.sum = stats.sum + rps * repetitions
            stats.count = stats.count + repetitions
            stats.min = math.min(stats.min, min)
            stats.max = math.max(stats.max, max)
            rows[name] = stats
        end
    end
    return rows, reference
end

local function format_range(stats)
    return ('%.0f..%.0f'):format(stats.min, stats.max)
end

local opts = argparse.parse(arg, {
    {'base', 'string+'},
    {'head', 'string+'},
})
assert(#opts == 0, 'Unexpected positional arguments')
assert(opts.base and opts.head, 'Usage: compare.lua --base FILE --head FILE ' ..
                               '[--base FILE --head FILE ...]')

local base, reference = read_results(opts.base)
local head = read_results(opts.head, reference)
local names = {}
for name, stats in pairs(base) do
    assert(head[name], 'Missing benchmark in PR results: ' .. name)
    assert(stats.count == head[name].count,
           'Different repetition counts: ' .. name)
    table.insert(names, name)
end
for name in pairs(head) do
    assert(base[name], 'Unexpected benchmarks in PR results')
end

local failed = false
table.sort(names)
print(('%-20s %12s %19s %12s %19s %10s'):format(
    'Operation', 'Base RPS', 'Base min..max', 'PR RPS',
    'PR min..max', 'Change'))
for _, name in ipairs(names) do
    local before, after = base[name], head[name]
    local base_rps = before.sum / before.count
    local head_rps = after.sum / after.count
    local change = (head_rps / base_rps - 1) * 100
    print(('%-20s %12.0f %19s %12.0f %19s %+9.2f%%'):format(
        name, base_rps, format_range(before), head_rps, format_range(after),
        change))
    if base_rps >= 1.05 * head_rps then
        io.stderr:write(name .. ': base RPS is at least 5% higher\n')
        failed = true
    end
end
os.exit(failed and 1 or 0)
