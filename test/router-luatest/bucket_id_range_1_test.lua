local t = require('luatest')
local vtest = require('test.luatest_helpers.vtest')

local g = t.group('router_bucket_id_range')
local first = 2^35
local cfg = vtest.config_new({
    sharding = {{replicas = {replica_1_a = {master = true}}}},
    bucket_count = 3,
    discovery_mode = 'off',
    rebalancer_mode = 'off',
    test_user_grant_range = 'super',
})

g.before_all(function(g)
    vtest.cluster_new(g, cfg)
    g.replica_1_a:exec(function(first)
        ilt.assert(ivshard.storage.bucket_force_create(1))
        ilt.assert(ivshard.storage.bucket_force_create(first, 2))
    end, {first})
    vtest.router_new(g, 'router', cfg)
end)

g.after_all(function(g)
    g.cluster:drop()
end)

g.test_bucket_id_range = function(g)
    g.router:exec(function(first, cfg)
        local router = ivshard.router
        local function ids(offset, limit)
            local result = {}
            for id in pairs(router.buckets_info(offset, limit)) do
                table.insert(result, id)
            end
            table.sort(result)
            return result
        end
        local opts = {timeout = iwait_timeout}
        ilt.assert_equals(ids(), {1, 2, 3})
        ilt.assert_equals(router.callro(1, 'echo', {1}, opts), 1)
        ivtest.clear_test_cfg_options(cfg)
        cfg.min_bucket_id = first
        cfg.max_bucket_id = first + 1
        router.cfg(cfg)

        ilt.assert_equals(router.callro(first, 'echo', {first}, opts), first)
        local last = first + 1
        ilt.assert_equals(router.callrw(last, 'echo', {last}, opts), last)
        for _, id in ipairs({first - 1, last + 1}) do
            ilt.assert_error_msg_contains('bucket id is out of range',
                                          router.callrw, id, 'echo', {}, opts)
        end
        local version = router.module_version()
        package.loaded['vshard.router'] = nil
        ivshard.router = require('vshard.router')
        router = ivshard.router
        ilt.assert_equals(router.module_version(), version + 1)
        ilt.assert_equals(router.callrw(last, 'echo', {last}, opts), last)
        ilt.assert_equals(ids(), {first, last})
        ilt.assert_equals(ids(0, 1), {first})
        ilt.assert_equals(ids(1, 5), {last})
        ilt.assert_equals(ids(2, 1), {})
        ilt.assert_equals(ids(0, 0), {})

        cfg.max_bucket_id = first - 1
        ilt.assert_error(router.cfg, cfg)
        ilt.assert_equals(ids(0, 3), {first, last})

        local max = 2^53 - 1
        cfg.min_bucket_id = max - 2
        cfg.max_bucket_id = max
        router.cfg(cfg)
        ilt.assert_equals(ids(2, 2), {max})
        ilt.assert_equals(ids(3, 1), {})
    end, {first, cfg})
end
