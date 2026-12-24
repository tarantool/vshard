local t = require('luatest')
local verror = require('vshard.error')
local vtest = require('test.luatest_helpers.vtest')

local g = t.group('bootstrap')

g.before_each(function(g)
    g.cfg = vtest.config_new({
        sharding = {
            {replicas = {a = {master = true}}},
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

g.test_bootstrap_reconfigured = function(g)
    g.router:exec(function(cfg, id)
        ivtest.clear_test_cfg_options(cfg)
        local old_cfg = table.deepcopy(cfg)
        old_cfg.sharding[id] = nil
        ivshard.router.cfg(old_cfg)
        local _, rs = next(ivshard.router.routeall())
        local callrw = rs.callrw
        rs.callrw = function(...)
            local count, err = callrw(...)
            ivshard.router.cfg(cfg)
            return count, err
        end
        local res, err = ivshard.router.bootstrap({timeout = iwait_timeout})
        ilt.assert_equals(res, nil)
        ilt.assert_equals(err.code, iverror.code.OBJECT_IS_OUTDATED)
    end, {g.cfg, g.b:replicaset_uuid()})
    t.assert_equals(g.a:eval('return box.space._bucket:count()'), 0)
    t.assert_equals(g.b:eval('return box.space._bucket:count()'), 0)
end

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
