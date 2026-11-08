local clock = require('clock')
local fiber = require('fiber')
local fio = require('fio')
local net_box = require('net.box')
local popen = require('popen')
local uuid = require('uuid')
local util = require('perf.lib.util')
local consts = require('vshard.consts')
local verror = require('vshard.error')

-- Allow time to deliver the start signal to all prepared generators.
local measurement_start_delay = 0.25

local function cluster_topology(cfg, socketdir)
    local nodes, sharding = {}, {}
    local function add(role, name)
        local uri = fio.pathjoin(socketdir, name .. '.sock')
        local node = {role = role, name = name, uri = uri}
        table.insert(nodes, node)
        return node
    end
    for rs = 1, cfg.replicasets do
        local rs_uuid, replicas = uuid.str(), {}
        local master_uuid = uuid.str()
        sharding[rs_uuid] = {replicas = replicas}
        for instance = 1, cfg.instances_per_replicaset do
            local name = ('storage_%d_%d'):format(rs, instance)
            local node = add('storage', name)
            node.master = instance == 1
            node.uuid = node.master and master_uuid or uuid.str()
            replicas[node.uuid] = {
                uri = 'storage:storage@' .. node.uri,
                name = name,
                master = node.master,
            }
            node.master_uuid = master_uuid
            node.master_uri = replicas[master_uuid].uri
        end
    end
    local routers = {}
    for i = 1, cfg.routers do
        routers[i] = add('router', 'router_' .. i).uri
    end
    for i = 1, cfg.generators do
        local node = add('generator', 'generator_' .. i)
        node.index = i
        node.routers = routers
    end
    return nodes, {
        bucket_count = cfg.bucket_count,
        rebalancer_mode = 'off',
        sharding = sharding,
    }
end

local function cluster_check_alive(cluster)
    for _, node in ipairs(cluster.nodes) do
        if node.process and node.process.status.state ~= 'alive' then
            error('Instance exited: ' .. node.name ..
                  ' (see ' .. cluster.directory .. ')')
        end
    end
end

local function cluster_spawn(cluster, node, argv)
    local workdir = fio.pathjoin(cluster.directory, node.name)
    assert(fio.mktree(workdir))
    node.process = assert(popen.new(argv, {
        stdin = popen.opts.DEVNULL,
        stdout = popen.opts.DEVNULL,
        setsid = true,
        group_signal = true,
    }))
    local conn = net_box.connect(node.uri, {
        wait_connected = false, reconnect_after = 0.05,
    })
    node.conn = conn
    util.wait(node.name .. ' readiness', function()
        cluster_check_alive(cluster)
        if not conn:is_connected() then
            return false
        end
        local ok, ready = pcall(conn.eval, conn, 'return _G.ready', {}, {
            timeout = 0.1,
        })
        return ok and ready == true
    end, cluster.cfg.startup_timeout_seconds)
end

local function cluster_sync(cluster)
    local opts = {timeout = cluster.cfg.startup_timeout_seconds}
    assert(cluster.router:call('vshard.router.sync', {opts.timeout}, opts))
end

local function router_discovered(node, bucket_count)
    local conn = node.conn
    local ok, info = pcall(conn.call, conn, 'vshard.router.info', {},
                           {timeout = 0.5})
    if ok then
        return info.bucket.available_rw == bucket_count
    end
    local err = verror.make(info)
    if type(err) == 'table' and
       (verror.is_timeout(err) or err.code == box.error.NO_CONNECTION) then
        return false
    end
    error(info)
end

local function cluster_bootstrap(cluster)
    local cfg = cluster.cfg
    local opts = {timeout = cfg.startup_timeout_seconds}
    assert(cluster.router:call('vshard.router.bootstrap', {opts}, opts))
    print('# Preloading...')
    local rows, buckets, max_buckets = 0, 0, 0
    for _, node in ipairs(cluster.nodes) do
        if node.master then
            local info = assert(node.conn:call('perf.preload', {}, opts))
            rows, buckets = rows + info.rows, buckets + info.buckets
            max_buckets = math.max(max_buckets, info.buckets)
        end
    end
    cluster_sync(cluster)
    assert(rows == cfg.rows, 'Unexpected total row count')
    assert(buckets == cfg.bucket_count, 'Unexpected total buckets')
    -- Routers discover replicasets in parallel and sleep between chunks.
    local chunks = math.ceil(max_buckets / consts.BUCKET_CHUNK_SIZE)
    local timeout = cfg.startup_timeout_seconds +
                    chunks * consts.DISCOVERY_WORK_INTERVAL
    for _, node in ipairs(cluster.nodes) do
        if node.role == 'router' then
            util.wait(node.name .. ' discovery', function()
                cluster_check_alive(cluster)
                return router_discovered(node, cfg.bucket_count)
            end, timeout)
        end
    end
end

local function cluster_for_each_generator(cluster, method, args, deadline)
    deadline = deadline or
               clock.monotonic() + cluster.cfg.startup_timeout_seconds
    local futures, results = {}, {}
    for _, node in ipairs(cluster.nodes) do
        if node.role == 'generator' then
            futures[node.name] = node.conn:call(method, args, {is_async = true})
        end
    end
    for name, future in pairs(futures) do
        local response, err = future:wait_result(
            math.max(0, deadline - clock.monotonic()))
        assert(response, name .. ': ' .. tostring(err))
        results[name] = assert(response[1], name .. ': no result')
        cluster_check_alive(cluster)
    end
    return results
end

local function cluster_start(cluster)
    print()
    print('# Starting cluster...')
    local started = clock.monotonic()
    local cfg = cluster.cfg
    local script = fio.pathjoin(cluster.root, 'perf/instance.lua')
    local config_path = fio.pathjoin(cluster.directory, 'cluster.json')
    util.write_json(config_path, {
        config = cfg,
        nodes = cluster.nodes,
        sharding = cluster.sharding,
    })
    for index, node in ipairs(cluster.nodes) do
        cluster_spawn(cluster, node, {
            arg[-1], script, config_path, tostring(index), cluster.root,
        })
        if node.role == 'router' then
            cluster.router = cluster.router or node.conn
        end
    end
    cluster_bootstrap(cluster)
    print(('# Cluster ready in %.2f s'):format(clock.monotonic() - started))
    print('# Routing warmup...')
    local results = cluster_for_each_generator(cluster, 'perf.warmup',
                                               {cfg.cases[1]})
    local count = 0
    for _, iterations in pairs(results) do
        count = count + iterations
    end
    cluster_sync(cluster)
    print(('# Routing warmup done: %d requests'):format(count))
end

local function cluster_measure(cluster, case)
    cluster_for_each_generator(cluster, 'perf.prepare', {case})
    local duration = cluster.cfg.duration_seconds
    local start_at = clock.monotonic() + measurement_start_delay
    -- One timeout to drain the last request, one to return generator results.
    local deadline = start_at + duration + 2 * cluster.cfg.rpc_timeout_seconds
    return cluster_for_each_generator(cluster, 'perf.run', {start_at}, deadline)
end

local function cluster_stop(cluster)
    local socketdir = cluster.socketdir
    if not socketdir then
        return
    end
    cluster.socketdir = nil
    for _, node in ipairs(cluster.nodes) do
        if node.conn then
            pcall(node.conn.close, node.conn)
        end
        local handle = node.process
        if handle and handle.status.state == 'alive' then
            pcall(handle.terminate, handle)
        end
    end
    -- Tarantool 2.11's popen:wait() ignores timeout options.
    -- Give all children one grace period; close() kills those still alive.
    local deadline = clock.monotonic() + 3
    for _, node in ipairs(cluster.nodes) do
        local handle = node.process
        if handle then
            while handle.status.state == 'alive' and
                  clock.monotonic() < deadline do
                fiber.sleep(0.01)
            end
            pcall(handle.close, handle)
        end
    end
    assert(fio.rmtree(socketdir))
end

local function cluster_cleanup(cluster)
    for _, node in ipairs(cluster.nodes) do
        assert(fio.rmtree(fio.pathjoin(cluster.directory, node.name)))
    end
end

-- Show the tail of each log on failure so it is visible in CI.
local function cluster_print_logs(cluster)
    util.print_log(fio.pathjoin(cluster.directory, 'controller.log'))
    for _, node in ipairs(cluster.nodes) do
        util.print_log(fio.pathjoin(cluster.directory, node.name .. '.log'))
    end
end

local cluster_mt = {
    __index = {
        start = cluster_start,
        sync = cluster_sync,
        measure = cluster_measure,
        stop = cluster_stop,
        cleanup = cluster_cleanup,
        print_logs = cluster_print_logs,
    },
}

local function cluster_new(cfg, root, directory)
    local socketdir = assert(fio.tempdir())
    local nodes, sharding = cluster_topology(cfg, socketdir)
    return setmetatable({
        cfg = cfg,
        root = root,
        directory = directory,
        socketdir = socketdir,
        nodes = nodes,
        sharding = sharding,
    }, cluster_mt)
end

return {
    new = cluster_new,
}
