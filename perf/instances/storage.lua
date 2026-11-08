local storage = require('vshard.storage')
local vutil = require('vshard.util')

local function storage_preload(cfg)
    local payload = string.rep('x', cfg.payload_bytes)
    local buckets = storage.buckets_discovery()
    for _, bid in ipairs(buckets) do
        for key = bid, cfg.rows, cfg.bucket_count do
            box.space.perf_data:replace{key, bid, payload}
        end
    end
    return {
        rows = box.space.perf_data:count(),
        buckets = storage.buckets_count(),
    }
end

local function storage_init(sharding, cfg, node)
    sharding.replication = node.master and {} or {node.master_uri}
    if vutil.version_is_at_least(3, 0, 0, nil, 0, 0) then
        sharding.bootstrap_strategy = 'config'
        sharding.bootstrap_leader = node.master_uuid
    else
        -- The master is already running; each replica has one upstream.
        sharding.bootstrap_strategy = 'legacy'
    end
    _G.vshard = {storage = storage}
    storage.cfg(sharding, node.uuid)
    if node.master then
        box.schema.user.grant('guest', 'super')
        local space = box.schema.space.create('perf_data', {
            format = {
                {'id', 'unsigned'},
                {'bucket_id', 'unsigned'},
                {'payload', 'string'},
            },
        })
        space:create_index('pk')
        space:create_index('bucket_id', {
            parts = {'bucket_id'},
            unique = false,
        })
    end
    return {
        preload = function() return storage_preload(cfg) end,
        echo = function(key) return key end,
    }
end

return {
    init = storage_init,
}
