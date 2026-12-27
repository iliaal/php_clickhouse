--TEST--
Array rows that share one large list stop at the memory limit
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
require __DIR__ . '/_clickhouse.inc';
clickhouse_skip_if_no_server();
if (!function_exists('proc_open')) print 'skip proc_open unavailable';
elseif (!is_readable('/proc/self/maps')) print 'skip needs /proc';
?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
if (isset($argv[1])) {
    $client = new ClickHouse(clickhouse_test_config());
    /* 65,536 rows of the same 65,536 elements: 2^32 in all, which wraps to 0 in a 32-bit size_t. */
    $client->selectWithExternalData('SELECT count() FROM t', [[
        'name' => 't',
        'columns' => ['v' => $argv[1]],
        'rows' => array_fill(0, 65536, [array_fill(0, 65536, $argv[1] === 'Array(UInt8)' ? 1 : [1])]),
    ]]);
    exit("not reached\n");
}
/* The child runs with the Zend allocator, which enforces memory_limit. PHP
 * builds with a hard memory limit report that one instead. */
require __DIR__ . '/_wire_mock.inc';
foreach (['Array(UInt8)', 'Array(Tuple(UInt8))'] as $type) {
    $child = proc_open(array_merge(wire_child_php(['memory_limit' => '64M', 'display_errors' => '1']), [__FILE__, $type]),
        [1 => ['pipe', 'w'], 2 => ['redirect', 1]], $pipes, null, ['USE_ZEND_ALLOC' => '1'] + getenv());
    $output = stream_get_contents($pipes[1]);
    $status = proc_close($child);
    echo $type, ': ', preg_match('/(Allowed memory size|Hard memory limit) of \d+ bytes exhausted/', $output)
        ? 'memory limit error' : "exit $status " . trim(substr($output, 0, 300)), "\n";
}
?>
--EXPECT--
Array(UInt8): memory limit error
Array(Tuple(UInt8)): memory limit error
