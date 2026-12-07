local clock = require('clock')
local fiber = require('fiber')

local function workload_operation(cfg, case)
    local args, opts = {}, {timeout = cfg.rpc_timeout_seconds}
    local buckets = cfg.bucket_count
    local request = {0, '', args, opts}
    if case == 'callro_get' or case == 'callrw_get' then
        local method = case == 'callro_get' and 'vshard.router.callro' or
                                              'vshard.router.callrw'
        request[2] = 'box.space.perf_data:get'
        return function(connection, key)
            request[1] = (key - 1) % buckets + 1
            args[1] = key
            local tuple, err = connection:call(method, request, opts)
            if not tuple then
                return nil, err or 'Missing tuple'
            end
            if tuple[1] ~= key then
                return nil, 'Unexpected tuple key'
            end
            return tuple, err
        end
    elseif case == 'callrw_replace' then
        local tuple = {0, 0, string.rep('x', cfg.payload_bytes)}
        args[1] = tuple
        request[2] = 'box.space.perf_data:replace'
        return function(connection, key)
            local bid = (key - 1) % buckets + 1
            tuple[1], tuple[2] = key, bid
            request[1] = bid
            local result, err = connection:call('vshard.router.callrw',
                                                request, opts)
            if not result then
                return nil, err or 'Missing tuple'
            end
            if result[1] ~= key then
                return nil, 'Unexpected tuple key'
            end
            return result, err
        end
    elseif case == 'callro_echo' or case == 'callrw_echo' then
        local method = case == 'callro_echo' and 'vshard.router.callro' or
                                               'vshard.router.callrw'
        request[2] = 'perf.echo'
        return function(connection, key)
            request[1] = (key - 1) % buckets + 1
            args[1] = key
            local value, err = connection:call(method, request, opts)
            if value ~= key then
                return nil, err or 'Unexpected echo result'
            end
            return value, err
        end
    else
        error('Unknown workload: ' .. tostring(case))
    end
end

local function workload_join(workers)
    local failure
    for _, worker in ipairs(workers) do
        local ok, err = worker:join()
        if not ok then
            failure = failure or err
        end
    end
    if failure then
        error(failure)
    end
end

-- Warm up routing through every router using one key per bucket.
-- Return the number of completed requests.
local function workload_warmup(routers, cfg, case)
    local workers = {}
    for index = 1, cfg.fibers_per_generator do
        local op = workload_operation(cfg, case)
        local worker = fiber.new(function()
            for _, connection in ipairs(routers) do
                for bucket = index, cfg.bucket_count,
                             cfg.fibers_per_generator do
                    local value, err = op(connection, bucket)
                    assert(value ~= nil and err == nil, tostring(err))
                end
            end
        end)
        worker:set_joinable(true)
        table.insert(workers, worker)
    end
    workload_join(workers)
    return #routers * cfg.bucket_count
end

local function workload_run(routers, cfg, case, generator_index, start_at,
                            duration)
    math.randomseed(cfg.seed + generator_index - 1)
    local result = {
        iterations = 0,
        errors = 0,
        latency_histogram = setmetatable({}, {__serialize = 'map'}),
    }
    local workers, deadline = {}, start_at + duration
    for index = 1, cfg.fibers_per_generator do
        local op = workload_operation(cfg, case)
        local target = ((generator_index - 1) *
                        cfg.fibers_per_generator + index - 1) % #routers + 1
        local worker = fiber.new(function()
            repeat
                fiber.sleep(math.max(0, start_at - clock.monotonic()))
            until clock.monotonic() >= start_at
            while clock.monotonic() < deadline do
                local key = math.random(cfg.rows)
                local started = clock.monotonic()
                local ok, value, err = pcall(op, routers[target], key)
                local finish = clock.monotonic()
                target = target % #routers + 1
                if not ok or value == nil or err ~= nil then
                    result.errors = result.errors + 1
                    if result.errors == 1 then
                        local cause = err
                        if not ok then
                            cause = value
                        end
                        if type(cause) == 'table' then
                            cause = cause.message or cause
                        end
                        result.error = tostring(cause)
                    end
                elseif finish < deadline then
                    result.iterations = result.iterations + 1
                    local us = math.floor((finish - started) * 1e6 + 0.5)
                    local histogram = result.latency_histogram
                    histogram[us] = (histogram[us] or 0) + 1
                end
            end
        end)
        worker:set_joinable(true)
        table.insert(workers, worker)
        if clock.monotonic() >= start_at then
            for _, pending in ipairs(workers) do
                pending:cancel()
            end
            for _, pending in ipairs(workers) do
                pending:join()
            end
            error('Generator missed the measurement barrier')
        end
    end
    workload_join(workers)
    return result
end

return {
    warmup = workload_warmup,
    run = workload_run,
}
