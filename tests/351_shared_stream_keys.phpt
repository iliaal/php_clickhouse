--TEST--
Streamed rows share their column names within a block
--EXTENSIONS--
clickhouse
--INI--
memory_limit=256M
--SKIPIF--
<?php
if (!function_exists("proc_open")) die("skip proc_open unavailable");
?>
--FILE--
<?php
require __DIR__ . "/_wire_mock.inc";
const ROWS = 1000;

/* One UInt32 column per name, and one block per row count. */
function run(array $names, array $counts, callable $op) {
    $header = [];
    foreach ($names as $name) $header[] = [$name, "UInt32", ""];
    $response = wire_data_block($header, 0);
    $first = 0;
    foreach ($counts as $count) {
        $columns = [];
        foreach ($names as $n => $name) {
            $cells = "";
            for ($i = 0; $i < $count; ++$i) $cells .= pack("V", $first + $i + $n * 100000);
            $columns[] = [$name, "UInt32", $cells];
        }
        $response .= wire_data_block($columns, $count);
        $first += $count;
    }
    $result = wire_run(wire_default_hello_hex(), wire_response_file($response . "\x05"), $op);
    if ($result[0] !== "ok") {
        var_dump($result[1]);
        exit(1);
    }
    return $result[1];
}
function expected(array $names, int $rows): array {
    $out = [];
    for ($i = 0; $i < $rows; ++$i) {
        foreach ($names as $n => $name) $out[$i][$name] = $i + $n * 100000;
    }
    return $out;
}
$readers = [
    "select" => function ($client) { return $client->select("SELECT * FROM t"); },
    "selectStatement" => function ($client) { return $client->selectStatement("SELECT * FROM t")->toArray(); },
    "selectStream" => function ($client) { return iterator_to_array($client->selectStream("SELECT * FROM t")); },
    "selectStreamCallback" => function ($client) {
        $rows = [];
        $client->selectStreamCallback("SELECT * FROM t", function ($row) use (&$rows) { $rows[] = $row; });
        return $rows;
    },
];

/* Names of 200 bytes instead of one cost about 200 bytes for each copy, so the
 * difference tells one copy per block from one per cell. */
$short = ["a", "b", "c"];
$long = [];
foreach ($short as $name) $long[] = str_repeat($name, 200);
foreach ($readers as $label => $reader) {
    $bytes = [];
    foreach ([$short, $long] as $names) {
        list($rows, $bytes[]) = run($names, [ROWS, ROWS], function ($client) use ($reader) {
            $before = memory_get_usage();
            $rows = $reader($client);
            return [$rows, memory_get_usage() - $before];
        });
        if ($rows !== expected($names, 2 * ROWS)) echo $label, ": bad data\n";
    }
    /* The sanitizer run disables Zend's allocator; the values are still checked. */
    $shared = getenv("USE_ZEND_ALLOC") === "0" || $bytes[1] - $bytes[0] < 65536;
    echo $label, ": ", $shared ? "shared" : "copied", "\n";
}

/* Integer-like names become integer keys, a repeated name keeps its last
 * column, and an empty name stays. Blocks of one, two and three rows. */
foreach ([["7", "-3", "007"], ["x", "y", "x"], ["", "0"]] as $names) {
    $want = expected($names, 7);
    echo json_encode($want[6]), ":";
    foreach ($readers as $reader) echo run($names, [1, 2, 1, 3], $reader) === $want ? " ok" : " bad data";
    echo "\n";
}

/* An iterator can leave a block early, return to it, and end before its rows. */
$want = expected($short, 6);
$rows = run($short, [2, 3, 1], function ($client) {
    $iterator = $client->selectStream("SELECT * FROM t");
    $rows = [$iterator->current(), $iterator->current()];
    for ($i = 0; $i < 3; ++$i) $iterator->next();
    $rows[] = $iterator->current();
    $iterator->rewind();
    $rows[] = $iterator->current();
    foreach ($iterator as $row) {
        $row["a"] = "changed";
        $row["d"] = true;
        unset($row["b"]);
    }
    $rows[] = $iterator->current();
    foreach ($iterator as $row) $rows[] = $row;
    return $rows;
});
echo "moves: ", $rows === array_merge([$want[0], $want[0], $want[3], $want[0], null], $want) ? "ok" : "bad data", "\n";

/* Another block can bring other names, and only the current block's strings
 * are kept: each block here has 200 dictionary strings of 1,000 bytes. */
$response = wire_data_block([["n", "LowCardinality(String)", ""]], 0);
for ($block = 0; $block < 10; ++$block) {
    $dictionary = "";
    for ($i = 0; $i < 200; ++$i) $dictionary .= wire_str(str_pad("$block-$i-", 1000, "s"));
    $response .= wire_data_block([["n" . $block % 2, "LowCardinality(String)",
        wire_u64(1, 1 << 9, 200) . $dictionary . wire_u64(400) . str_repeat(pack("C*", ...range(0, 199)), 2)]], 400);
}
echo "blocks: ", wire_run(wire_default_hello_hex(), wire_response_file($response . "\x05"), function ($client) {
    $first = null;
    foreach ($client->selectStream("SELECT * FROM t") as $i => $row) {
        $block = intdiv($i, 400);
        if ($row !== ["n" . $block % 2 => str_pad($block . "-" . $i % 200 . "-", 1000, "s")]) return "bad data in row $i";
        if ($i === 399) $first = memory_get_usage();
    }
    unset($row);
    return getenv("USE_ZEND_ALLOC") === "0" || memory_get_usage() - $first < 65536 ? "ok" : "strings of earlier blocks kept";
})[1], "\n";

$seen = [];
run($short, [ROWS], function ($client) use (&$seen) {
    $client->selectStreamCallback("SELECT * FROM t", function ($row) use (&$seen) { $seen[] = $row; return count($seen) < 3; });
});
echo "stopped: ", $seen === expected($short, 3) ? "ok" : "bad data", "\n";
?>
--EXPECT--
select: shared
selectStatement: shared
selectStream: shared
selectStreamCallback: shared
{"7":6,"-3":100006,"007":200006}: ok ok ok ok
{"x":200006,"y":100006}: ok ok ok ok
{"":6,"0":100006}: ok ok ok ok
moves: ok
blocks: ok
stopped: ok
