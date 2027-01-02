--TEST--
insertFromStream stops buffering cells after a deferred memory-limit error
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
require __DIR__ . "/_wire_mock.inc";

$c = new ClickHouse(array_replace(clickhouse_test_config(), ["compression" => false]));
$c->execute("CREATE DATABASE IF NOT EXISTS test");
$c->execute("DROP TABLE IF EXISTS test.stream_oom_378");
$c->execute("CREATE TABLE test.stream_oom_378 (a String, b String) ENGINE=Memory");
foreach (["TSV" => "a\tb\n", "CSV" => "a,b\n"] as $format => $text) {
    $c->execute("TRUNCATE TABLE test.stream_oom_378");
    $f = tmpfile();
    fwrite($f, str_repeat($text, 32));
    rewind($f);
    $count = $c->insertFromStream("test.stream_oom_378", ["a", "b"], $f, $format, 8);
    fclose($f);
    if ($count !== 32 || $c->select("SELECT count() AS n FROM test.stream_oom_378 WHERE a='a' AND b='b'")[0]["n"] != 32) {
        echo "$format ordinary rows differ\n";
    }
}
$c->execute("DROP TABLE test.stream_oom_378");

/* Older immediate-error engines and non-Linux/32-bit builds still run the
 * regular streaming controls. On a deferred-error build, a tracked child
 * lets a cell allocation cross the soft limit before the next allocation. */
if (PHP_INT_SIZE === 8 && is_readable("/proc/self/maps") && function_exists("proc_open")
    && ini_get("memory_hard_limit_percent") !== false) {
    $child = tempnam(sys_get_temp_dir(), "ch-stream-oom-");
    $code = <<<'PHP'
require $argv[1];
$c = new ClickHouse(array_replace(clickhouse_test_config(), ["compression" => false]));
$format = $argv[2];
$width = (int)$argv[3];
$length = (int)$argv[4];
$margin = (int)$argv[5];
$rows = (int)$argv[6];
$batch = (int)$argv[7];
$cols = [];
for ($i = 0; $i < $width; ++$i) $cols[] = "c" . $i;
$c->execute("DROP TABLE IF EXISTS test.stream_oom_378");
$c->execute("CREATE TABLE test.stream_oom_378 (" . implode(" String,", $cols) . " String) ENGINE=Memory");
$f = tmpfile();
$line = implode($format === "CSV" ? "," : "\t", array_fill(0, $width, str_repeat("x", $length))) . "\n";
for ($i = 0; $i < $rows; ++$i) fwrite($f, $line);
rewind($f);
unset($line);
gc_mem_caches();
register_shutdown_function(function () use ($c) {
    ini_set("memory_limit", "-1");
    echo "shutdown ", $c->select("SELECT count() AS n FROM test.stream_oom_378")[0]["n"],
        " ", $c->select("SELECT 1 AS x")[0]["x"], "\n";
});
/* No batch may be sent after the buffered input queues OOM. */
if (!memory_get_usage(true)) exit("tracked allocator unavailable\n");
if (@ini_set("memory_limit", (string)(memory_get_usage() + $margin)) === false) exit("limit refused\n");
echo "reading\n";
$c->insertFromStream("test.stream_oom_378", $cols, $f, $format, $batch);
echo "completed\n";
PHP;
    file_put_contents($child, "<?php\n" . $code);
    register_shutdown_function(function () use ($child) { @unlink($child); });
    $env = ["USE_ZEND_ALLOC" => "0", "USE_TRACKED_ALLOC" => "1"] + getenv();
    $cases = [
        ["TSV", 2, 40, 80000, 8000, 100000, 110], ["CSV", 2, 512, 120000, 8000, 100000, 110],
        ["CSV", 128, 1024, 120000, 64, 100000, 110], ["TSV", 64, 1024, 120000, 64, 100000, 110],
        // Transferring a wide row to empty column arrays can grow each of them.
        // A one-row batch must never flush after that transfer queues OOM.
        ["TSV", 128, 1, 60000, 1, 1, 101],
    ];
    foreach ($cases as $case) {
        $percent = array_pop($case);
        $args = array_merge(wire_child_php(["memory_limit" => "64M", "memory_hard_limit_percent" => (string)$percent,
            "display_errors" => "1"]), [$child, __DIR__ . "/_clickhouse.inc"], array_map("strval", $case));
        $proc = proc_open($args, [1 => ["pipe", "w"], 2 => ["redirect", 1]], $pipes, null, $env);
        $output = stream_get_contents($pipes[1]);
        fclose($pipes[1]);
        $status = proc_close($proc);
        if (strpos($output, "tracked allocator unavailable") === 0 && $status === 0) break;
        if ($status !== 255 || strpos($output, "reading\n") !== 0
            || strpos($output, "Allowed memory size") === false || strpos($output, "completed") !== false
            || substr($output, -13) !== "shutdown 0 1\n" || strpos($output, "Sanitizer") !== false) {
            echo implode(" ", $case), " failed ($status): ", $output, "\n";
        }
    }
    $c->execute("DROP TABLE IF EXISTS test.stream_oom_378");
}
echo "stream inserts checked\n";
?>
--EXPECT--
stream inserts checked
