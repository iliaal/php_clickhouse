--TEST--
Rows share one string per LowCardinality dictionary entry or Enum name within a block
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
const ROWS = 2048;

/* Body after the key version: 8- or 16-bit keys with additional keys, and the dictionary. */
function lc_body(array $dictionary, array $keys, bool $fixed = false): string {
    $wide = count($dictionary) > 256;
    return wire_u64(1 << 9 | (int)$wide, count($dictionary))
        . implode("", $fixed ? $dictionary : array_map("wire_str", $dictionary))
        . wire_u64(count($keys)) . pack($wide ? "v*" : "C*", ...$keys);
}
function lc(array $dictionary, array $keys, bool $fixed = false): string {
    return wire_u64(1) . lc_body($dictionary, $keys, $fixed);
}
function cycle(int $n, int $count = ROWS, int $first = 0): array {
    $out = [];
    for ($i = 0; $i < $count; ++$i) $out[] = $first + $i % $n;
    return $out;
}
function many(string $prefix, int $n): array {
    $out = [];
    for ($i = 0; $i < $n; ++$i) $out[] = $prefix . $i;
    return $out;
}
function bytes(array $values): string {
    return pack("C*", ...$values);
}
/* Rows as fetched, and the bytes they hold. */
function fetch(array $blocks, int $flags = 0, string $method = "select"): array {
    $header = [];
    foreach ($blocks[0] as $column) $header[] = [$column[0], $column[1], ""];
    $response = wire_data_block($header, 0);
    foreach ($blocks as $columns) $response .= wire_data_block($columns, ROWS);
    $result = wire_run(wire_default_hello_hex(), wire_response_file($response . "\x05"),
        function ($client) use ($flags, $method) {
            $before = memory_get_usage();
            $rows = [];
            if ($method === "callback") {
                $client->selectStreamCallback("SELECT * FROM t", function ($row) use (&$rows) { $rows[] = $row; });
            } elseif ($method === "stream") $rows = iterator_to_array($client->selectStream("SELECT * FROM t", [], "", [], $flags));
            elseif ($method === "statement") $rows = $client->selectStatement("SELECT * FROM t", [], "", [], $flags)->toArray();
            else $rows = $client->select("SELECT * FROM t", [], $flags);
            return [$rows, memory_get_usage() - $before];
        });
    if ($result[0] !== "ok" || count($result) !== 2) {
        var_dump($result[1]);
        exit(1);
    }
    return $result[1];
}

/* Long strings instead of short ones cost about 144 bytes for each copy, so the
 * difference tells one copy per dictionary entry from one per cell. */
function check(string $label, callable $column, callable $value, int $flags = 0, int $entries = 3, bool $shared = true, string $method = "select"): void {
    $bytes = [];
    foreach (["", str_repeat("v", 128)] as $prefix) {
        list($rows, $bytes[]) = fetch([$column($prefix)], $flags, $method);
        $ok = count($rows) === ROWS;
        foreach ($rows as $i => $row) $ok = $ok && $row === $value($prefix, $i);
        if (!$ok) echo $label, ": bad data\n";
    }
    /* The sanitizer run disables Zend's allocator; the values are still checked. */
    $measured = getenv("USE_ZEND_ALLOC") === "0" ? $shared : $bytes[1] - $bytes[0] < $entries * 144 + 65536;
    echo $label, ": ", $measured ? "shared" : "copied", $measured === $shared ? "" : " (unexpected)", "\n";
}

$abc = ["a", "b", "c"];
$dictionary = function (string $prefix) { return [$prefix . "a", $prefix . "b", $prefix . "c"]; };
$enum = function (string $prefix) { return "Enum8('{$prefix}a' = 1, '{$prefix}b' = 2, '{$prefix}c' = 3)"; };
$cell = function ($p, $i) use ($abc) { return ["x" => $p . $abc[$i % 3]]; };

$strings = function ($p) use ($dictionary) {
    return [["x", "LowCardinality(String)", lc($dictionary($p), cycle(3))]];
};
check("LowCardinality(String)", $strings, $cell);
check("selectStreamCallback", $strings, $cell, 0, 3, true, "callback");
check("selectStream", $strings, $cell, 0, 3, true, "stream");
check("LowCardinality(Nullable(String))", function ($p) {
    return [["x", "LowCardinality(Nullable(String))", lc(["", $p . "b", $p . "c"], cycle(3))]];
}, function ($p, $i) use ($abc) { return ["x" => $i % 3 ? $p . $abc[$i % 3] : null]; });
$fixed = function ($p) use ($abc) {
    $padded = [];
    foreach ($abc as $letter) $padded[] = str_pad($p . $letter, 130, "\0");
    return [["x", "LowCardinality(FixedString(130))", lc($padded, cycle(3), true)]];
};
check("LowCardinality(FixedString)", $fixed, $cell);
check("Enum8", function ($p) use ($enum) {
    return [["x", $enum($p), bytes(cycle(3, ROWS, 1))]];
}, $cell);
check("Nullable(Enum8)", function ($p) use ($enum) {
    return [["x", "Nullable(" . $enum($p) . ")", bytes(cycle(2)) . bytes(cycle(3, ROWS, 1))]];
}, function ($p, $i) use ($abc) { return ["x" => $i % 2 ? null : $p . $abc[$i % 3]]; });
$pairs = wire_u64(...range(2, ROWS * 2, 2));
check("Array(LowCardinality(String))", function ($p) use ($dictionary, $pairs) {
    return [["x", "Array(LowCardinality(String))", wire_u64(1) . $pairs . lc_body($dictionary($p), cycle(3, ROWS * 2))]];
}, function ($p, $i) use ($abc) { return ["x" => [$p . $abc[2 * $i % 3], $p . $abc[(2 * $i + 1) % 3]]]; });
check("Tuple(LowCardinality(String), Enum8)", function ($p) use ($dictionary, $enum) {
    return [["x", "Tuple(LowCardinality(String), " . $enum($p) . ")", lc($dictionary($p), cycle(3)) . bytes(cycle(2, ROWS, 1))]];
}, function ($p, $i) use ($abc) { return ["x" => [$p . $abc[$i % 3], $p . $abc[$i % 2]]]; });
check("Map(LowCardinality(String), Enum8) pairs", function ($p) use ($dictionary, $enum, $pairs) {
    return [["x", "Map(LowCardinality(String), " . $enum($p) . ")",
        wire_u64(1) . $pairs . lc_body($dictionary($p), cycle(3, ROWS * 2)) . bytes(cycle(2, ROWS * 2, 1))]];
}, function ($p, $i) use ($abc) {
    return ["x" => [[$p . $abc[2 * $i % 3], $p . "a"], [$p . $abc[(2 * $i + 1) % 3], $p . "b"]]];
}, ClickHouse::MAP_AS_PAIRS);
check("FETCH_COLUMN", $strings, function ($p, $i) use ($abc) { return $p . $abc[$i % 3]; }, ClickHouse::FETCH_COLUMN);
check("FETCH_KEY_PAIR values", function ($p) use ($dictionary) {
    return [["k", "UInt16", pack("v*", ...range(0, ROWS - 1))], ["x", "LowCardinality(String)", lc($dictionary($p), cycle(3))]];
}, function ($p, $i) use ($abc) { return $p . $abc[$i % 3]; }, ClickHouse::FETCH_KEY_PAIR);
/* Sharing stops when a column has fewer than two values per dictionary entry. */
foreach ([1023, 1024, 1025] as $n) {
    check("$n Enum16 names for 2048 rows", function ($p) use ($n) {
        $names = [];
        for ($i = 0; $i < $n; ++$i) $names[] = "'$p$i' = $i";
        return [["x", "Enum16(" . implode(", ", $names) . ")", pack("v*", ...cycle($n))]];
    }, function ($p, $i) use ($n) { return ["x" => $p . $i % $n]; }, 0, $n, $n <= 1024);
    check("$n entries for 2048 rows", function ($p) use ($n) {
        return [["x", "LowCardinality(String)", lc(many($p, $n), cycle($n))]];
    }, function ($p, $i) use ($n) { return ["x" => $p . $i % $n]; }, 0, $n, $n <= 1024);
}
/* It also stops above 2,048 entries, here with four values in each row. */
foreach ([2047, 2048, 2049] as $n) {
    check("$n entries for 8192 values", function ($p) use ($n) {
        return [["x", "Array(LowCardinality(String))",
            wire_u64(1) . wire_u64(...range(4, ROWS * 4, 4)) . lc_body(many($p, $n), cycle($n, ROWS * 4))]];
    }, function ($p, $i) use ($n) {
        $row = [];
        for ($j = 4 * $i; $j < 4 * $i + 4; ++$j) $row[] = $p . $j % $n;
        return ["x" => $row];
    }, 0, $n, $n <= 2048);
}

/* Six dictionaries, arrays that are empty on every other row, and a second
 * block that reuses the keys for other strings. */
$blocks = $expected = [];
foreach (["one", "two"] as $block) {
    $columns = [];
    foreach (["a", "b", "c", "d", "e"] as $n => $name) {
        $columns[] = [$name, "LowCardinality(String)", lc(["$block-$name-0", "$block-$name-1", "$block-$name-2"], cycle($n % 3 + 1))];
    }
    $offsets = [];
    for ($i = 1; $i <= ROWS; ++$i) $offsets[] = intdiv($i, 2) * 2;
    array_splice($columns, 2, 0, [["tags", "Array(LowCardinality(String))",
        wire_u64(1) . wire_u64(...$offsets) . lc_body(["$block-t0", "$block-t1"], cycle(2))]]);
    $blocks[] = $columns;
    for ($i = 0; $i < ROWS; ++$i) {
        $expected[] = ["a" => "$block-a-0", "b" => "$block-b-" . $i % 2, "tags" => $i % 2 ? ["$block-t0", "$block-t1"] : [],
            "c" => "$block-c-" . $i % 3, "d" => "$block-d-0", "e" => "$block-e-" . $i % 2];
    }
}
echo "six columns, two blocks: ", fetch($blocks)[0] === $expected ? "ok" : "bad data", "\n";
echo "statement: ", fetch($blocks, 0, "statement")[0] === $expected ? "ok" : "bad data", "\n";
echo "callback: ", fetch($blocks, 0, "callback")[0] === $expected ? "ok" : "bad data", "\n";
echo "stream: ", fetch($blocks, 0, "stream")[0] === $expected ? "ok" : "bad data", "\n";

$column = ["x", "LowCardinality(String)", lc(["red", "blue"], cycle(2))];
list($keyed) = fetch([[$column, ["n", "UInt8", bytes(cycle(200))]]], ClickHouse::FETCH_KEY_PAIR);
echo "key pair keys: ", json_encode($keyed), "\n";

/* Reads that do not share strings. */
$unshared = [
    "FETCH_ONE" => function ($client) { return $client->select("SELECT * FROM t", [], ClickHouse::FETCH_ONE); },
    "selectToStream" => function ($client) {
        $stream = fopen("php://memory", "w+");
        $client->selectToStream("SELECT * FROM t", [], $stream);
        return strtr(substr(stream_get_contents($stream, -1, 0), -7, 6), "\t", " ");
    },
];
$response = wire_response_file(wire_select_response([$column, ["y", $enum(""), bytes(cycle(2, ROWS, 1))]], ROWS));
foreach ($unshared as $method => $op) echo $method, ": ", wire_run(wire_default_hello_hex(), $response, $op)[1], "\n";

/* A callback that stops or throws leaves the shared strings released. */
$seen = [];
wire_run(wire_default_hello_hex(), $response, function ($client) use (&$seen) {
    $client->selectStreamCallback("SELECT * FROM t", function ($row) use (&$seen) { $seen[] = $row["x"]; return count($seen) < 3; });
});
echo "stopped: ", implode(",", $seen), "\n";
echo "thrown: ", wire_run(wire_default_hello_hex(), $response, function ($client) {
    try {
        $client->selectStreamCallback("SELECT * FROM t", function ($row) { throw new LogicException($row["x"]); });
    } catch (LogicException $e) {
        return $e->getMessage();
    }
})[1], "\n";

/* Full-width FixedString values with their NUL bytes. */
$column = ["x", "LowCardinality(FixedString(3))", lc(["a\0\0", "bcd"], cycle(2), true)];
$cells = array_count_values(fetch([[$column]], ClickHouse::FETCH_COLUMN | ClickHouse::FIXEDSTRING_BINARY)[0]);
echo "binary: ", $cells === ["a\0\0" => 1024, "bcd" => 1024] ? "ok" : "bad data", "\n";

/* Cells stay independent values. */
$column = ["x", "LowCardinality(String)", lc(["red", "blue"], cycle(2))];
list($rows) = fetch([[$column]]);
$rows[0]["x"] .= "dish";
$rows[2]["x"][0] = "b";
echo "edited: ", $rows[0]["x"], " ", $rows[2]["x"], " ", $rows[4]["x"], "\n";
?>
--EXPECT--
LowCardinality(String): shared
selectStreamCallback: shared
selectStream: shared
LowCardinality(Nullable(String)): shared
LowCardinality(FixedString): shared
Enum8: shared
Nullable(Enum8): shared
Array(LowCardinality(String)): shared
Tuple(LowCardinality(String), Enum8): shared
Map(LowCardinality(String), Enum8) pairs: shared
FETCH_COLUMN: shared
FETCH_KEY_PAIR values: shared
1023 Enum16 names for 2048 rows: shared
1023 entries for 2048 rows: shared
1024 Enum16 names for 2048 rows: shared
1024 entries for 2048 rows: shared
1025 Enum16 names for 2048 rows: copied
1025 entries for 2048 rows: copied
2047 entries for 8192 values: shared
2048 entries for 8192 values: shared
2049 entries for 8192 values: copied
six columns, two blocks: ok
statement: ok
callback: ok
stream: ok
key pair keys: {"red":46,"blue":47}
FETCH_ONE: red
selectToStream: blue b
stopped: red,blue,red
thrown: red
binary: ok
edited: reddish bed red
