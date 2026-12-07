local json = require('json')
local util = require('perf.lib.util')
local vutil = require('vshard.util')

local function check_context(context, path, reference)
    assert(type(context) == 'table', 'Missing context in ' .. path)
    assert(type(context.config) == 'table', 'Missing config in ' .. path)
    assert(type(context.tarantool_version) == 'string' and
           context.tarantool_version ~= '',
           'Missing Tarantool version in ' .. path)
    local config = table.copy(context.config)
    -- Operations and total repetition counts are checked in the result rows.
    config.cases, config.repetitions = nil, nil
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
        if not vutil.table_equals(expected, actual) then
            error(('Different %s: %s in %s, %s in %s'):format(
                key, json.encode(expected), reference.path,
                json.encode(actual), path))
        end
    end
    return reference
end

local function read_results(paths, reference)
    local rows = {}
    for _, path in ipairs(paths) do
        local report = util.read_json(path)
        assert(report.status == nil or report.status == 'complete',
               'Benchmark did not complete: ' .. path)
        assert(#report.benchmarks > 0, 'No benchmarks in ' .. path)
        reference = check_context(report.context, path, reference)
        local seen = {}
        for _, row in ipairs(report.benchmarks) do
            assert(row.errors == nil or row.errors == 0,
                   'Benchmark errors in ' .. path .. ': ' .. row.name)
            local rps = row.items_per_second
            assert(rps > 0 and rps < math.huge, 'Invalid RPS in ' .. path)
            assert(not seen[row.name], 'Duplicate benchmark: ' .. row.name)
            seen[row.name] = true
            local repetitions = row.repetitions or 1
            assert(repetitions > 0 and repetitions < math.huge and
                   repetitions == math.floor(repetitions),
                   'Invalid repetitions in ' .. path)
            local mean = rows[row.name]
            if not mean then
                mean = {
                    items_per_second = 0,
                    items_per_second_min = rps,
                    items_per_second_max = rps,
                    repetitions = 0,
                }
                rows[row.name] = mean
            end
            mean.items_per_second = mean.items_per_second + rps * repetitions
            mean.repetitions = mean.repetitions + repetitions
            mean.items_per_second_min = math.min(mean.items_per_second_min,
                                                row.items_per_second_min or rps)
            mean.items_per_second_max = math.max(mean.items_per_second_max,
                                                row.items_per_second_max or rps)
        end
    end
    for _, row in pairs(rows) do
        row.items_per_second = row.items_per_second / row.repetitions
    end
    return rows, reference
end

local function compare_results(base, head)
    local names = vutil.table_keys(base)
    table.sort(names)
    local results = {}
    for _, name in ipairs(names) do
        local before, after = base[name], head[name]
        assert(after, 'Missing benchmark in PR results: ' .. name)
        assert(before.repetitions == after.repetitions,
               'Different repetition counts: ' .. name)
        local base_rps = before.items_per_second
        local head_rps = after.items_per_second
        table.insert(results, {
            name = name,
            base = before,
            head = after,
            change = (head_rps / base_rps - 1) * 100,
            regression = base_rps >= 1.05 * head_rps,
        })
    end
    for name in pairs(head) do
        assert(base[name], 'Unexpected benchmarks in PR results')
    end
    return results
end

return {
    read_results = read_results,
    compare = compare_results,
}
