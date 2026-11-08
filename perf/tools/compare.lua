#!/usr/bin/env tarantool
local fio = require('fio')
local root = fio.abspath(fio.pathjoin(fio.dirname(arg[0]), '../..'))
package.path = root .. '/?.lua;' .. root .. '/?/init.lua;' .. package.path

local argparse = require('internal.argparse')
local compare = require('perf.lib.compare')
local opts = argparse.parse(arg, {
    {'base', 'string+'},
    {'head', 'string+'},
})
assert(#opts == 0, 'Unexpected positional arguments')
assert(opts.base and opts.head, 'Usage: compare.lua --base FILE --head FILE ' ..
                               '[--base FILE --head FILE ...]')

local function format_range(row)
    return ('%.0f..%.0f'):format(row.items_per_second_min,
                                row.items_per_second_max)
end

local base, reference = compare.read_results(opts.base)
local head = compare.read_results(opts.head, reference)
local results = compare.compare(base, head)
local failed = false
print(('%-20s %12s %19s %12s %19s %10s'):format(
    'Operation', 'Base RPS', 'Base min..max', 'PR RPS',
    'PR min..max', 'Change'))
for _, row in ipairs(results) do
    print(('%-20s %12.0f %19s %12.0f %19s %+9.2f%%'):format(
        row.name, row.base.items_per_second, format_range(row.base),
        row.head.items_per_second, format_range(row.head), row.change))
    if row.regression then
        io.stderr:write(row.name .. ': base RPS is at least 5% higher\n')
        failed = true
    end
end
os.exit(failed and 1 or 0)
