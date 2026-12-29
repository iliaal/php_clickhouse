--TEST--
A row iterator still reads its rows after current() ran into memory_limit
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
require __DIR__ . "/_clickhouse.inc";
if (!function_exists("proc_open")) die("skip proc_open unavailable");
if (!is_readable("/proc/self/maps")) die("skip needs /proc");
clickhouse_skip_unless_shutdown_after_oom();
clickhouse_skip_unless_tracked_allocator();
?>
--FILE--
<?php
require __DIR__ . "/_wire_mock.inc";
/* Each child reads one row with little memory left, then reads it again from a
 * shutdown function. The steps move the limit through the allocations that
 * current() makes for a new block and its first row, which the tracked
 * allocator checks one by one. */
$childCode = <<<'PHP'
$client = new ClickHouse([
    "host" => "127.0.0.1", "port" => (int)$argv[1], "compression" => 0, "retry_count" => 0,
    "connect_timeout_ms" => 2000, "receive_timeout_ms" => 10000, "send_timeout_ms" => 2000,
]);
$rows = $client->selectStream("SELECT * FROM t");
register_shutdown_function(function () use ($rows) {
    ini_set("memory_limit", "-1");
    echo "\nagain: ", implode(",", $rows->current()), "\n";
});
/* PHP 8.0 raises a memory_limit below 2 MiB to 2 MiB. */
$pad = str_repeat("p", 3 << 20);
gc_collect_cycles();
if (@ini_set("memory_limit", (string)(memory_get_usage() + (int)$argv[2])) === false) exit("no headroom\n");
echo "reading\n";
$rows->current();
echo "completed\n";
PHP;
$childFile = tempnam(sys_get_temp_dir(), "clickhouse-client-");
file_put_contents($childFile, "<?php\n" . $childCode);
register_shutdown_function(function () use ($childFile) {
    @unlink($childFile);
});

foreach ([1, 3] as $count) {
    $columns = [];
    for ($i = 1; $i <= 8; ++$i) $columns[] = ["c$i", "UInt32", str_repeat(pack("V", $i), $count)];
    $mock = wire_mock_start(wire_default_hello_hex(), bin2hex(wire_select_response($columns, $count)));
    $fatals = 0;
    $failures = [];
    for ($headroom = 0; $headroom <= 1536; $headroom += 64) {
        $child = proc_open(array_merge(wire_child_php(["memory_limit" => "64M", "display_errors" => "1"]),
            [$childFile, (string)$mock[2], (string)$headroom]),
            [0 => ["pipe", "r"], 1 => ["pipe", "w"], 2 => ["redirect", 1]], $pipes,
            null, ["USE_ZEND_ALLOC" => "0", "USE_TRACKED_ALLOC" => "1"] + getenv());
        fclose($pipes[0]);
        $output = stream_get_contents($pipes[1]);
        fclose($pipes[1]);
        $status = proc_close($child);
        $fatal = strpos($output, "Allowed memory size") !== false;
        if ($fatal && strpos($output, "reading\n") === 0) ++$fatals;
        if ($status !== ($fatal ? 255 : 0) || substr($output, -24) !== "\nagain: 1,2,3,4,5,6,7,8\n") {
            $failures[] = "headroom $headroom, exit $status: " . trim(substr($output, 0, 600));
        }
    }
    echo "$count row", $count > 1 ? "s" : "", ": ", $fatals > 3 ? "hit memory_limit in current()" : "$fatals fatal errors",
        ", ", count($failures), " failures", wire_mock_stop($mock), "\n";
    if ($failures) echo implode("\n", $failures), "\n";
}
?>
--EXPECT--
1 row: hit memory_limit in current(), 0 failures
3 rows: hit memory_limit in current(), 0 failures
