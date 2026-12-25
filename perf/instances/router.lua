local router = require('vshard.router')

local function router_init(sharding)
    _G.vshard = {router = router}
    router.cfg(sharding)
    box.schema.user.grant('guest', 'super')
end

return {
    init = router_init,
}
