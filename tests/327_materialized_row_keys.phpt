--TEST--
Materialized ClickHouse rows share column keys without changing key semantics
--EXTENSIONS--
clickhouse
--INI--
memory_limit=128M
--SKIPIF--
<?php
if (!function_exists("proc_open")) die("skip proc_open unavailable");
if (getenv("USE_ZEND_ALLOC") === "0") die("skip Zend allocator disabled");
?>
--FILE--
<?php
require __DIR__ . "/_wire_mock.inc";

function fetch_rows(array $names, bool $statement): array
{
    $rows = 2048;
    $columns = $header = [];
    foreach ($names as $i => $name) {
        $header[] = [$name, "UInt8", ""];
        $columns[] = [$name, "UInt8", str_repeat(chr($i + 1), $rows)];
    }
    $data = wire_data_block($columns, $rows);
    $response = wire_data_block($header, 0) . $data . $data . "\x05";
    return wire_run(wire_default_hello_hex(), wire_response_file($response), function ($client) use ($statement, $names, $rows) {
        $before = memory_get_usage();
        if ($statement) {
            $stmt = $client->selectStatement("SELECT * FROM t");
            $result = $stmt->toArray();
        } else {
            $result = $client->select("SELECT * FROM t");
        }
        $bytes = memory_get_usage() - $before;
        $expected = [$names[0] => 5, 1 => 2, "01" => 3, $names[3] => 4];
        $matches = count($result) === $rows * 2;
        foreach ($result as $row) $matches = $matches && $row === $expected;
        if ($statement) $matches = $matches && $stmt->fetchKeyPair() === [1 => 2];
        return [$matches, $bytes];
    });
}

foreach ([false, true] as $statement) {
    $short = fetch_rows(["a", "1", "01", "b", "a"], $statement);
    $a = str_repeat("a", 128);
    $b = str_repeat("b", 128);
    $long = fetch_rows([$a, "1", "01", $b, $a], $statement);
    if (count($short) !== 2 || count($long) !== 2 || $short[0] !== "ok" || $long[0] !== "ok") {
        var_dump($short, $long);
        continue;
    }
    echo $statement ? "statement: " : "select: ";
    echo $short[1][0] && $long[1][0] ? "data ok, " : "bad data, ";
    // Different name lengths should only cost a few extra strings per block.
    echo abs($long[1][1] - $short[1][1]) < 65536 ? "keys shared\n" : "keys copied\n";
}
?>
--EXPECT--
select: data ok, keys shared
statement: data ok, keys shared
