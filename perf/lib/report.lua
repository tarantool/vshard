local fio = require('fio')
local tarantool = require('tarantool')
local uuid = require('uuid')
local util = require('perf.lib.util')

local function report_directory(output)
    local directory = output:match('^(.+)%.json$')
    assert(directory, 'Output must be a .json file')
    return directory
end

local function report_prepare_output(root, output)
    if output then
        output = fio.abspath(output)
    else
        local suffix = os.date('!%Y%m%dT%H%M%S') .. '-' .. uuid.str()
        output = fio.pathjoin(root, 'perf/output', suffix, 'vshard.json')
    end
    local directory = report_directory(output)
    assert(not fio.path.exists(output), 'Output already exists: ' .. output)
    assert(not fio.path.exists(directory),
           'Log directory already exists: ' .. directory)
    assert(fio.mktree(directory))
    return output, directory
end

local function report_data(report, benchmarks)
    return {context = report.context, benchmarks = benchmarks}
end

local function report_save(report, status, failure)
    local data = report_data(report, report.summary or report.measurements)
    data.status, data.failure = status, failure
    util.write_json(fio.pathjoin(report.directory, 'results.json'), data)
end

local function git_revision(root)
    local commit, branch = os.getenv('PERF_COMMIT'), os.getenv('PERF_BRANCH')
    if commit and branch then
        return commit, branch
    end
    local git = "git -C '" .. root:gsub("'", "'\\''") .. "' rev-parse "
    local pipe = io.popen(git .. 'HEAD --abbrev-ref HEAD 2>/dev/null')
    if not pipe then
        return commit, branch
    end
    local sha, ref = pipe:read('*l', '*l')
    pipe:close()
    return commit or sha, branch or ref
end

local function report_new(cfg, root, directory)
    local commit, branch = git_revision(root)
    local report = {
        directory = directory,
        context = {
            date = os.date('!%Y-%m-%dT%H:%M:%SZ'),
            config = cfg,
            tarantool_version = tarantool.version,
            vshard_commit = commit,
            vshard_branch = branch,
        },
        measurements = {},
        totals = {},
    }
    for _, case in ipairs(cfg.cases) do
        report.totals[case] = {repetitions = 0, histogram = {}}
    end
    report_save(report, 'running')
    return report
end

local function report_metrics(case, histogram, duration, repetitions)
    local values, iterations = {}, 0
    for value, count in pairs(histogram) do
        table.insert(values, value)
        iterations = iterations + count
    end
    table.sort(values)
    local row = {
        name = case,
        iterations = iterations,
        real_time = repetitions * duration,
        time_unit = 's',
        items_per_second = iterations / repetitions / duration,
        latency_min_us = values[1],
        latency_max_us = values[#values],
    }
    local count, index = 0, 0
    for _, percentile in ipairs({50, 75, 99}) do
        local rank = math.ceil(iterations * percentile / 100)
        while count < rank do
            index = index + 1
            count = count + histogram[values[index]]
        end
        row['latency_p' .. percentile .. '_us'] = values[index]
    end
    return row
end

local function report_measurement(report, case, histograms)
    local cfg = report.context.config
    local histogram = {}
    local total = report.totals[case]
    for name, samples in pairs(histograms) do
        assert(next(samples) ~= nil,
               name .. ': no operations completed in the window')
        for value, count in pairs(samples) do
            histogram[value] = (histogram[value] or 0) + count
            total.histogram[value] = (total.histogram[value] or 0) + count
        end
    end
    local row = report_metrics(case, histogram, cfg.duration_seconds, 1)
    local rps = row.items_per_second
    total.repetitions = total.repetitions + 1
    total.min = math.min(total.min or rps, rps)
    total.max = math.max(total.max or rps, rps)
    return row
end

local function report_aggregate(report)
    local cfg = report.context.config
    local benchmarks = {}
    for i, case in ipairs(cfg.cases) do
        local total = report.totals[case]
        local row = report_metrics(case, total.histogram, cfg.duration_seconds,
                                   total.repetitions)
        row.repetitions = total.repetitions
        row.items_per_second_min = total.min
        row.items_per_second_max = total.max
        benchmarks[i] = row
    end
    return benchmarks
end

local function report_add(report, case, repetition, histograms)
    local row = report_measurement(report, case, histograms)
    row.repetition_index = repetition
    local path = fio.pathjoin(report.directory, case, tostring(repetition))
    assert(fio.mktree(path))
    local data = report_data(report, {row})
    util.write_json(fio.pathjoin(path, 'results.json'), data)
    table.insert(report.measurements, row)
    report_save(report, 'running')
    print(('# Completed %d ops in %g s'):format(row.iterations, row.real_time))
    print(('%s %.0f rps'):format(case, row.items_per_second))
    return row
end

local function print_config(cfg)
    print(('# %d replica sets, %d instances per replica set'):format(
        cfg.replicasets, cfg.instances_per_replicaset))
    print(('# %d routers, %d generators, %d fibers per generator'):format(
        cfg.routers, cfg.generators, cfg.fibers_per_generator))
    print(('# %d buckets, %d rows, %d payload bytes'):format(
        cfg.bucket_count, cfg.rows, cfg.payload_bytes))
    print('# Operations: ' .. table.concat(cfg.cases, ', '))
    print(('# %g s per measurement, %d repetitions, seed %d'):format(
        cfg.duration_seconds, cfg['repeat'], cfg.seed))
    print(('# Startup timeout: %g s, RPC timeout: %g s'):format(
        cfg.startup_timeout_seconds, cfg.rpc_timeout_seconds))
end

local function print_results(rows)
    for _, row in ipairs(rows) do
        print(('%-20s %10s %12.0f %10d %10d %10d %10d %10d'):format(
            row.name, row.repetition_index or 'all', row.items_per_second,
            row.latency_min_us, row.latency_max_us, row.latency_p50_us,
            row.latency_p75_us, row.latency_p99_us))
    end
end

local function report_finish(report, output)
    local cfg = report.context.config
    print()
    print('# Summary:')
    print_config(cfg)
    print('# Latency in microseconds:')
    print(('%-20s %10s %12s %10s %10s %10s %10s %10s'):format(
        'Operation', 'Repetition', 'RPS', 'min', 'max', 'p50', 'p75', 'p99'))
    print_results(report.measurements)
    report.summary = report_aggregate(report)
    if cfg['repeat'] > 1 then
        print_results(report.summary)
    end
    report_save(report, 'complete')
    util.write_json(output, report_data(report, report.summary))
end

local function report_check(output, cfg)
    local directory = report_directory(output)
    local state = util.read_json(fio.pathjoin(directory, 'results.json'))
    assert(state.status == 'complete', 'Incomplete benchmark: ' .. output)
    local data = util.read_json(output)
    -- Only results.json includes the run status.
    state.status = nil
    assert(table.equals(data, state), 'Inconsistent results: ' .. output)
    local rows = data.benchmarks
    assert(type(rows) == 'table' and #rows == #cfg.cases,
           'Unexpected operation count in ' .. output)
    for i, case in ipairs(cfg.cases) do
        local row = rows[i]
        assert(type(row) == 'table' and row.name == case,
               'Expected ' .. case .. ' in ' .. output)
        assert(row.repetitions == cfg['repeat'],
               'Unexpected repetition count for ' .. case)
        assert(util.is_positive_number(row.items_per_second),
               'Invalid RPS for ' .. case)
    end
end

return {
    prepare_output = report_prepare_output,
    new = report_new,
    add = report_add,
    aggregate = report_aggregate,
    save = report_save,
    print_config = print_config,
    finish = report_finish,
    check = report_check,
}
