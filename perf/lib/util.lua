local clock = require('clock')
local fiber = require('fiber')
local json = require('json')

local function is_positive_number(value)
    return type(value) == 'number' and value > 0 and value < math.huge
end

local function is_positive_integer(value)
    return is_positive_number(value) and value == math.floor(value)
end

local function wait(description, condition, timeout)
    local deadline = clock.monotonic() + timeout
    repeat
        if condition() then
            return
        end
        fiber.sleep(0.01)
    until clock.monotonic() >= deadline
    error('Timed out waiting for ' .. description)
end

local function read_json(path)
    local file = assert(io.open(path, 'rb'))
    local result = file:read('*a')
    file:close()
    return json.decode(result)
end

local function write_json(path, value)
    local contents = json.encode(value) .. '\n'
    local file = assert(io.open(path, 'wb'))
    assert(file:write(contents))
    assert(file:close())
end

local function print_log(path)
    local file = io.open(path, 'r')
    if not file then
        return
    end
    local lines = {}
    for line in file:lines() do
        table.insert(lines, line)
        if #lines > 20 then
            table.remove(lines, 1)
        end
    end
    file:close()
    io.stderr:write(path .. ':\n' .. table.concat(lines, '\n') .. '\n')
end

return {
    is_positive_number = is_positive_number,
    is_positive_integer = is_positive_integer,
    wait = wait,
    read_json = read_json,
    write_json = write_json,
    print_log = print_log,
}
