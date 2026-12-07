local t = require('luatest')
local fio = require('fio')
local compare = require('perf.lib.compare')
local util = require('perf.lib.util')

local g = t.group('perf_compare')

g.before_each(function(g)
    g.directory = assert(fio.tempdir())
end)

g.after_each(function(g)
    fio.rmtree(g.directory)
end)

local function make_report(rps)
    return {
        context = {
            tarantool_version = '3.9.0',
            config = {
                routers = 1,
                payload_bytes = 128,
                duration_seconds = 20,
                cases = {'callro_get'},
                repetitions = 1,
            },
        },
        benchmarks = {{name = 'callro_get', items_per_second = rps}},
    }
end

g.test_aggregation = function(g)
    local first = fio.pathjoin(g.directory, 'first.json')
    local second = fio.pathjoin(g.directory, 'second.json')
    local aggregate = fio.pathjoin(g.directory, 'aggregate.json')
    util.write_json(first, make_report(90))
    util.write_json(second, make_report(110))
    local rows, reference = compare.read_results({first, second})
    t.assert_equals(rows.callro_get, {
        items_per_second = 100,
        items_per_second_min = 90,
        items_per_second_max = 110,
        repetitions = 2,
    })

    local report = make_report(200)
    report.context.config.repetitions = 3
    report.benchmarks[1].repetitions = 3
    report.benchmarks[1].items_per_second_min = 180
    report.benchmarks[1].items_per_second_max = 220
    util.write_json(aggregate, report)
    rows = compare.read_results({first, second, aggregate}, reference)
    t.assert_equals(rows.callro_get, {
        items_per_second = 160,
        items_per_second_min = 90,
        items_per_second_max = 220,
        repetitions = 5,
    })

    report.benchmarks[1] = table.copy(rows.callro_get)
    report.benchmarks[1].name = 'callro_get'
    report.context.config.repetitions = 5
    report.context.config.cases = {'callro_get', 'callrw_replace'}
    report.context.date = '2026-01-02T00:00:00Z'
    report.context.vshard_branch = 'feature'
    report.context.vshard_commit = 'head-sha'
    report.status = 'complete'
    util.write_json(aggregate, report)
    t.assert_equals(compare.read_results({aggregate}, reference), rows)
end

g.test_comparison = function()
    local base = {callro_get = {items_per_second = 100, repetitions = 1}}
    local head = {callro_get = {items_per_second = 100, repetitions = 1}}
    for _, case in ipairs({{100, false}, {104.99, false}, {105, true}}) do
        base.callro_get.items_per_second = case[1]
        local rows = compare.compare(base, head)
        t.assert_equals(#rows, 1)
        t.assert_equals(rows[1].name, 'callro_get')
        t.assert_equals(rows[1].base, base.callro_get)
        t.assert_equals(rows[1].head, head.callro_get)
        t.assert_equals(rows[1].regression, case[2])
    end
    base.callro_get.items_per_second = 100
    head.callro_get.items_per_second = 125
    local rows = compare.compare(base, head)
    t.assert_equals(rows[1].change, 25)
    t.assert_not(rows[1].regression)
    head.callro_get.repetitions = 2
    t.assert_error_msg_contains('Different repetition counts',
                               compare.compare, base, head)
    t.assert_error_msg_contains('Missing benchmark in PR results',
                               compare.compare, base, {})
    t.assert_error_msg_contains('Unexpected benchmarks in PR results',
                               compare.compare, {}, head)
end

g.test_validation = function(g)
    local base = fio.pathjoin(g.directory, 'base.json')
    local head = fio.pathjoin(g.directory, 'head.json')
    local report = make_report(100)
    report.context.date = '2026-01-01T00:00:00Z'
    report.context.vshard_branch = 'master'
    report.context.vshard_commit = 'base-sha'
    util.write_json(base, report)
    local _, reference = compare.read_results({base})
    for _, case in ipairs({
        {function(r) r.status = 'failed' end,
         'Benchmark did not complete'},
        {function(r) r.benchmarks = {} end, 'No benchmarks'},
        {function(r) r.benchmarks[1].errors = 1 end, 'Benchmark errors'},
        {function(r) r.benchmarks[2] = r.benchmarks[1] end,
         'Duplicate benchmark'},
        {function(r) r.benchmarks[1].items_per_second = 0 end, 'Invalid RPS'},
        {function(r) r.benchmarks[1].repetitions = 1.5 end,
         'Invalid repetitions'},
        {function(r) r.context = nil end, 'Missing context'},
        {function(r) r.context.config = nil end, 'Missing config'},
        {function(r) r.context.tarantool_version = nil end,
         'Missing Tarantool version'},
        {function(r) r.context.tarantool_version = '3.10.0' end,
         'Different tarantool_version'},
        {function(r) r.context.config.routers = 4 end, 'Different routers'},
        {function(r) r.context.config.memtx_memory = 1073741824 end,
         'Different memtx_memory'},
    }) do
        report = make_report(100)
        case[1](report)
        util.write_json(head, report)
        t.assert_error_msg_contains(case[2], compare.read_results,
                                   {head}, reference)
    end
    report = make_report(100)
    report.context.config.payload_bytes = 4096
    util.write_json(head, report)
    t.assert_error_msg_contains('Different payload_bytes', compare.read_results,
                               {base, head})
    t.assert_error_msg_contains('Different payload_bytes', compare.read_results,
                               {head, base})
end
