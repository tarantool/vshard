local t = require('luatest')
local fio = require('fio')
local justrun = require('luatest.justrun')
local treegen = require('luatest.treegen')
local util = require('perf.lib.util')

local g = t.group('perf_compare')

g.before_each(function(g)
    g.directory = treegen.prepare_directory({})
    g.base = fio.pathjoin(g.directory, 'base.json')
    g.head = fio.pathjoin(g.directory, 'head.json')
end)

local function make_report(rps, repetitions)
    return {
        context = {
            tarantool_version = '3.9.0',
            config = {routers = 1, ['repeat'] = repetitions or 1},
        },
        benchmarks = {{
            name = 'callro_get',
            items_per_second = rps,
            repetitions = repetitions,
        }},
    }
end

local function compare(base, head, ...)
    local args = {'perf/tools/compare.lua', '--base', base, '--head', head, ...}
    return justrun.tarantool('.', {}, args, {
        nojson = true,
        stderr = true,
        quote_args = true,
    })
end

local function assert_failure(message, ...)
    local res = compare(...)
    t.assert_equals(res.exit_code, 1)
    t.assert_str_contains(res.stderr, message)
end

g.test_aggregation = function(g)
    local base2 = fio.pathjoin(g.directory, 'base2.json')
    local head2 = fio.pathjoin(g.directory, 'head2.json')
    util.write_json(g.base, make_report(80))
    local report = make_report(110, 2)
    report.benchmarks[1].items_per_second_min = 70
    report.benchmarks[1].items_per_second_max = 150
    util.write_json(base2, report)

    local head = make_report(120, 2)
    head.status = 'complete'
    head.context.config.cases = {'callro_get'}
    head.context.vshard_branch = 'feature'
    util.write_json(g.head, head)
    util.write_json(head2, make_report(135))

    local res = compare(g.base, g.head, '--base', base2, '--head', head2)
    t.assert_equals(res.exit_code, 0, res.stderr)
    t.assert_str_contains(res.stdout:gsub('%s+', ' '),
                          'callro_get 100 70..150 125 120..135 +25.00%')
end

g.test_comparison = function(g)
    util.write_json(g.head, make_report(100))
    util.write_json(g.base, make_report(104.99))
    local res = compare(g.base, g.head)
    t.assert_equals(res.exit_code, 0, res.stderr)
    util.write_json(g.base, make_report(105))
    assert_failure('callro_get: base RPS is at least 5% higher', g.base, g.head)

    util.write_json(g.base, make_report(100, 2))
    assert_failure('Different repetition counts', g.base, g.head)
    local report = make_report(100)
    report.benchmarks[2] = {name = 'callrw_get', items_per_second = 100}
    util.write_json(g.base, report)
    assert_failure('Missing benchmark in PR results', g.base, g.head)
    assert_failure('Unexpected benchmarks in PR results', g.head, g.base)
end

g.test_validation = function(g)
    util.write_json(g.base, make_report(100))
    util.write_json(g.head, make_report(100))
    assert_failure('Duplicate result file', g.base, g.head, '--base', g.base)
    assert_failure('Duplicate result file', g.base, g.head, '--head',
                   g.directory .. '/./head.json')

    for _, case in ipairs({
        {function(r) r.status = 'failed' end, 'Benchmark did not complete'},
        {function(r) r.benchmarks = nil end, 'Invalid benchmarks'},
        {function(r) r.benchmarks = {} end, 'No benchmarks'},
        {function(r) r.context.tarantool_version = '3.10.0' end,
         'Different tarantool_version'},
        {function(r) r.context.config.routers = 4 end, 'Different routers'},
        {function(r) r.benchmarks[2] = r.benchmarks[1] end,
         'Duplicate benchmark'},
        {function(r) r.benchmarks[1].errors = 1 end, 'Benchmark errors'},
        {function(r) r.benchmarks[1].items_per_second = 0 end, 'Invalid RPS'},
        {function(r) r.benchmarks[1].repetitions = 1.5 end,
         'Invalid repetitions'},
        {function(r) r.benchmarks[1].items_per_second_min = '90' end,
         'Invalid items_per_second_min'},
        {function(r) r.benchmarks[1].items_per_second_max = 0 / 0 end,
         'Invalid items_per_second_max'},
        {function(r) r.benchmarks[1].items_per_second_max = math.huge end,
         'Invalid items_per_second_max'},
        {function(r) r.benchmarks[1].items_per_second_min = 101 end,
         'Invalid items_per_second_min'},
        {function(r) r.benchmarks[1].items_per_second_max = 99 end,
         'Invalid items_per_second_max'},
    }) do
        local report = make_report(100)
        case[1](report)
        util.write_json(g.head, report)
        assert_failure(case[2], g.base, g.head)
    end
end
