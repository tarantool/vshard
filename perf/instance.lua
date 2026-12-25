local config_path, index, root = unpack(arg)
package.path = root .. '/?.lua;' .. root .. '/?/init.lua;' .. package.path

local fio = require('fio')
local log = require('log')
local util = require('perf.lib.util')

local spec = util.read_json(config_path)
local node = assert(spec.nodes[tonumber(index)], 'Unknown node index')

local instance_cfg = node.role == 'generator' and {} or spec.sharding
instance_cfg.work_dir = fio.pathjoin(fio.dirname(config_path), node.name)
instance_cfg.listen = node.uri
log.cfg({log = instance_cfg.work_dir .. '.log'})

-- Declare the global before role initialization for strict mode on 2.11.
_G.vshard = nil
local instance = require('perf.instances.' .. node.role)
_G.perf = instance.init(instance_cfg, spec.config, node)
_G.ready = true
