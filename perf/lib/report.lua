local tarantool = require('tarantool')
local util = require('perf.lib.util')

local function report_new(cfg, root)
    local git = "git -C '" .. root:gsub("'", "'\\''") .. "' rev-parse "
    return {
        status = 'running',
        context = {
            date = os.date('!%Y-%m-%dT%H:%M:%SZ'),
            config = cfg,
            tarantool_version = tarantool.version,
            vshard_commit = os.getenv('PERF_COMMIT') or util.capture(
                git .. 'HEAD 2>/dev/null'),
            vshard_branch = os.getenv('PERF_BRANCH') or util.capture(
                git .. '--abbrev-ref HEAD 2>/dev/null'),
        },
        benchmarks = {},
    }
end

local function report_latency(row, histogram)
    local values = {}
    for value in pairs(histogram) do
        table.insert(values, value)
    end
    table.sort(values)
    row.latency_min_us = values[1]
    row.latency_max_us = values[#values]
    local count, index = 0, 0
    for _, percentile in ipairs({50, 75, 99}) do
        local rank = math.ceil(row.iterations * percentile / 100)
        while count < rank do
            index = index + 1
            count = count + histogram[values[index]]
        end
        row['latency_p' .. percentile .. '_us'] = values[index]
    end
end

local function report_add(report, case, generators, histograms)
    local cfg = report.context.config
    local histogram = {}
    local total = histograms[case] or {}
    local row = {
        name = case,
        iterations = 0,
        errors = 0,
        real_time = cfg.duration_seconds,
        time_unit = 's',
    }
    for name, generator in pairs(generators) do
        row.iterations = row.iterations + generator.iterations
        row.errors = row.errors + generator.errors
        for value, count in pairs(generator.latency_histogram) do
            histogram[value] = (histogram[value] or 0) + count
            total[value] = (total[value] or 0) + count
        end
        if generator.errors > 0 and not row.error then
            row.error = name .. ': ' .. tostring(generator.error)
        end
    end
    histograms[case] = total
    report_latency(row, histogram)
    row.items_per_second = row.iterations / cfg.duration_seconds
    table.insert(report.benchmarks, row)
    return row
end

local function report_aggregate(report, histograms)
    local benchmarks, by_name = {}, {}
    for _, row in ipairs(report.benchmarks) do
        local mean = by_name[row.name]
        if not mean then
            mean = {
                name = row.name,
                iterations = 0,
                real_time = 0,
                time_unit = 's',
                repetitions = 0,
                items_per_second_min = row.items_per_second,
                items_per_second_max = row.items_per_second,
            }
            by_name[row.name] = mean
            table.insert(benchmarks, mean)
        end
        mean.iterations = mean.iterations + row.iterations
        mean.real_time = mean.real_time + row.real_time
        mean.repetitions = mean.repetitions + 1
        mean.items_per_second = mean.iterations / mean.real_time
        mean.items_per_second_min = math.min(mean.items_per_second_min,
                                             row.items_per_second)
        mean.items_per_second_max = math.max(mean.items_per_second_max,
                                             row.items_per_second)
    end
    for _, row in ipairs(benchmarks) do
        report_latency(row, histograms[row.name])
    end
    report.benchmarks = benchmarks
end

return {
    new = report_new,
    add = report_add,
    aggregate = report_aggregate,
}
