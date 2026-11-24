local t = require('luatest')
local verror = require('vshard.error')
local vtest = require('test.luatest_helpers.vtest')

local g = t.group('bootstrap')

g.before_each(function(g)
    g.cfg = vtest.config_new({
        sharding = {
            {replicas = {a = {master = true}, a2 = {}}},
            {replicas = {b = {master = true}}},
        },
        bucket_count = 2,
        rebalancer_mode = 'off',
    })
    vtest.cluster_new(g, g.cfg)
    vtest.router_new(g, 'router', g.cfg)
    vtest.storage_wait_bucket_sync(g.a)
    vtest.storage_wait_bucket_sync(g.b)
end)

g.after_each(function(g)
    g.cluster:drop()
    g.cluster = nil
end)

g.test_bootstrap_preserves_count_error = function(g)
    -- Fail the first count; the other replicaset is empty.
    local first = g.router:exec(function()
        return (next(ivshard.router.routeall()))
    end)
    local storage = first == g.a:replicaset_uuid() and g.a or g.b
    storage:exec(function() ivshard.storage.disable() end)
    local res, err = g.router:exec(function()
        return ivshard.router.bootstrap({if_not_bootstrapped = true,
                                        timeout = iwait_timeout})
    end)
    t.assert_equals(res, nil)
    t.assert_equals(err and err.code, verror.code.STORAGE_IS_DISABLED)
end

local function check_reconfigured_during_count(g, populated)
    if populated then
        g.b:exec(function() ilt.assert(ivshard.storage.bucket_create(1)) end)
    end
    local cfg = table.deepcopy(g.cfg)
    cfg.sharding[g.b:replicaset_uuid()] = nil
    cfg.connection_outdate_delay = 60
    g.router:exec(function(cfg, populated)
        ivtest.clear_test_cfg_options(cfg)
        local rs = require('vshard.replicaset')
        local call = rs.masters_map_call
        rs.masters_map_call = function(...)
            local results, err = call(...)
            ivshard.router.cfg(cfg)
            return results, err
        end
        local ok, res, err = pcall(ivshard.router.bootstrap,
                                   {if_not_bootstrapped = populated})
        rs.masters_map_call = call
        ilt.assert(ok, res)
        ilt.assert_equals(res, nil)
        ilt.assert_equals(err.code, iverror.code.OBJECT_IS_OUTDATED)
    end, {cfg, populated})
    t.assert_equals(g.a:eval('return box.space._bucket:count()'), 0)
    t.assert_equals(g.b:eval('return box.space._bucket:count()'),
                    populated and 1 or 0)
end

g.test_bootstrap_reconfigured = function(g)
    check_reconfigured_during_count(g, false)
end

g.test_idempotent_bootstrap_reconfigured = function(g)
    check_reconfigured_during_count(g, true)
end

local function check_reconfigured_during_create(g, last_write)
    local last_id = g.router:exec(function(cfg, last_write)
        ivtest.clear_test_cfg_options(cfg)
        local sets = ivshard.router.routeall()
        local first = next(sets)
        local last = next(sets, first)
        cfg.sharding[last] = nil
        cfg.connection_outdate_delay = 60
        local rs = sets[last_write and last or first]
        local callrw = rs.callrw
        rs.callrw = function(...)
            local ok, err = callrw(...)
            ivshard.router.cfg(cfg)
            return ok, err
        end
        local res, err = ivshard.router.bootstrap()
        ilt.assert_equals(res, nil)
        ilt.assert_equals(err.code, iverror.code.OBJECT_IS_OUTDATED)
        return last
    end, {g.cfg, last_write})
    for _, storage in ipairs({g.a, g.b}) do
        local skipped = not last_write and storage:replicaset_uuid() == last_id
        t.assert_equals(storage:eval('return box.space._bucket:count()'),
                        skipped and 0 or 1)
    end
end

g.test_reconfigured_during_first_create = function(g)
    check_reconfigured_during_create(g, false)
end

g.test_reconfigured_during_last_create = function(g)
    check_reconfigured_during_create(g, true)
end

g.test_bootstrap_unsynced_master = function(g)
    -- The promoted replica must not see the bucket until replication resumes.
    g.a2:wait_vclock_of(g.a)
    g.a2:update_box_cfg({replication = {}})
    g.a:exec(function() ilt.assert(ivshard.storage.bucket_create(1)) end)
    local replicas = g.cfg.sharding[g.a:replicaset_uuid()].replicas
    replicas[g.a:instance_uuid()].master = nil
    replicas[g.a2:instance_uuid()].master = true
    local isolated_cfg = table.copy(g.cfg)
    isolated_cfg.replication = {}
    vtest.storage_cfg(g.a2, isolated_cfg)
    vtest.router_cfg(g.router, g.cfg)
    t.assert_equals(g.a2:eval('return box.space._bucket:count()'), 0)

    local function bootstrap()
        return ivshard.router.bootstrap({timeout = 1})
    end
    local res, err = g.router:exec(bootstrap)
    t.assert_equals(res, nil)
    t.assert_equals(err.code, verror.code.MASTER_NOT_SYNCED)
    t.assert_equals(g.b:eval('return box.space._bucket:count()'), 0)

    vtest.storage_cfg(g.a2, g.cfg)
    vtest.storage_cfg(g.a, g.cfg)
    vtest.storage_wait_bucket_sync(g.a2)
    res, err = g.router:exec(bootstrap)
    t.assert_equals(res, nil)
    t.assert_equals(err.code, verror.code.NON_EMPTY)
end

g.test_bootstrap_if_not_bootstrapped_with_unavailable_master = function(g)
    g.a:exec(function() ilt.assert(ivshard.storage.bucket_create(1)) end)
    g.router:exec(function(id)
        local rs = ivshard.router.routeall()[id]
        rs.wait_master = function() return nil, iverror.timeout() end
        local res, err = ivshard.router.bootstrap({timeout = iwait_timeout})
        ilt.assert_equals(res, nil)
        ilt.assert(iverror.is_timeout(err))

        local cancelled = false
        rs.wait_master = function(_, timeout)
            local ok = pcall(ifiber.sleep, timeout)
            cancelled = not ok
            return nil, iverror.timeout()
        end
        local ok, result = pcall(ivshard.router.bootstrap, {
            if_not_bootstrapped = true, timeout = iwait_timeout,
        })
        rs.wait_master = nil
        ilt.assert(ok, result)
        ilt.assert_equals(result, true)
        ilt.assert(cancelled)
    end, {g.b:replicaset_uuid()})
end
