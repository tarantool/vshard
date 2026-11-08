local clock = require('clock')
local fiber = require('fiber')
local net_box = require('net.box')

local operations = {
    callro_get = {'vshard.router.callro', 'box.space.perf_data:get'},
    callrw_get = {'vshard.router.callrw', 'box.space.perf_data:get'},
    callrw_replace = {'vshard.router.callrw', 'box.space.perf_data:replace'},
    callro_echo = {'vshard.router.callro', 'perf.echo'},
    callrw_echo = {'vshard.router.callrw', 'perf.echo'},
}

-- Each worker reuses its own request and arguments.
local function generator_operation(cfg, case)
    local method, func = unpack(operations[case])
    local args, opts = {}, {timeout = cfg.rpc_timeout_seconds}
    local request = {0, func, args, opts}
    local tuple
    if case == 'callrw_replace' then
        tuple = {0, 0, string.rep('x', cfg.payload_bytes)}
        args[1] = tuple
    end
    return function(connection, key)
        local bucket = (key - 1) % cfg.bucket_count + 1
        request[1] = bucket
        if tuple then
            tuple[1], tuple[2] = key, bucket
        else
            args[1] = key
        end
        local value, err = connection:call(method, request, opts)
        if err ~= nil then
            error(type(err) == 'table' and err.message or err)
        end
        if func == 'perf.echo' then
            assert(value == key, 'Unexpected echo result')
        else
            assert(value, 'Missing tuple')
            assert(value[1] == key, 'Unexpected tuple key')
        end
    end
end

local function generator_join(workers)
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

-- Assign buckets round-robin to generators, then to their fibers.
-- Warm up each assigned bucket through every router.
local function generator_warmup(routers, cfg, case, generator_index)
    local workers, requests = {}, 0
    local step = cfg.generators * cfg.fibers_per_generator
    local last = math.min(step, cfg.bucket_count)
    local function warmup(op, first)
        for _, connection in ipairs(routers) do
            for bucket = first, cfg.bucket_count, step do
                op(connection, bucket)
                requests = requests + 1
            end
        end
    end
    for first = generator_index, last, cfg.generators do
        local worker = fiber.new(warmup, generator_operation(cfg, case), first)
        worker:set_joinable(true)
        table.insert(workers, worker)
    end
    generator_join(workers)
    return requests
end

local function generator_prepare(routers, cfg, case, generator_index)
    math.randomseed(cfg.seed + generator_index - 1)
    local histogram = setmetatable({}, {__serialize = 'map'})
    local workers, start_cond = {}, fiber.cond()
    local deadline
    local function run_worker(op, target)
        while not deadline do
            start_cond:wait()
        end
        while clock.monotonic() < deadline do
            local key = math.random(cfg.rows)
            local started = clock.monotonic()
            op(routers[target], key)
            local finish = clock.monotonic()
            target = target % #routers + 1
            if finish < deadline then
                local us = math.floor((finish - started) * 1e6 + 0.5)
                histogram[us] = (histogram[us] or 0) + 1
            end
        end
    end
    -- fiber.create() runs each worker up to the wait before returning.
    local offset = (generator_index - 1) * cfg.fibers_per_generator
    for i = 1, cfg.fibers_per_generator do
        local target = (offset + i - 1) % #routers + 1
        local worker = fiber.create(run_worker, generator_operation(cfg, case),
                                    target)
        worker:set_joinable(true)
        workers[i] = worker
    end
    return function(start_at)
        local now = clock.monotonic()
        local on_time = now < start_at
        if on_time then
            while now < start_at do
                fiber.sleep(start_at - now)
                now = clock.monotonic()
            end
            deadline = start_at + cfg.duration_seconds
        else
            -- Release the workers without issuing requests.
            deadline = start_at
        end
        start_cond:broadcast()
        generator_join(workers)
        assert(on_time, 'Generator missed the measurement barrier')
        return histogram
    end
end

local function generator_connect(uris, timeout)
    local routers = {}
    for i, uri in ipairs(uris) do
        local conn = net_box.connect(uri, {wait_connected = timeout})
        assert(conn:is_connected(), 'Cannot connect to router_' .. i ..
               ': ' .. tostring(conn.error))
        routers[i] = conn
    end
    return routers
end

local function generator_init(box_cfg, cfg, node)
    box.cfg(box_cfg)
    box.schema.user.grant('guest', 'super')
    local routers = generator_connect(node.routers, cfg.startup_timeout_seconds)
    local pending
    return {
        prepare = function(case)
            assert(not pending, 'Generator already prepared')
            pending = generator_prepare(routers, cfg, case, node.index)
            return true
        end,
        run = function(start_at)
            local run = assert(pending, 'Generator not prepared')
            pending = nil
            return run(start_at)
        end,
        warmup = function(case)
            return generator_warmup(routers, cfg, case, node.index)
        end,
    }
end

return {
    init = generator_init,
    warmup = generator_warmup,
    prepare = generator_prepare,
}
