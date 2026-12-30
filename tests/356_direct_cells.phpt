--TEST--
Plain number and string cells keep their values in every read mode
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
if (!function_exists("proc_open")) die("skip proc_open unavailable");
?>
--FILE--
<?php
require __DIR__ . "/_wire_mock.inc";

/* The PHP value of an integer: an int, or a string past the int range. */
function num(string $digits) { return (string)(int)$digits === $digits ? (int)$digits : $digits; }
$texts = ["", "a\0b", "7", str_repeat("x", 100)];
$epochs = [["\0\0\0\0", "\xff\xff\xff\x7f", "\0\0\0\x80", "\xff\xff\xff\xff"],
    [0, 2147483647, num("2147483648"), num("4294967295")]];

/* Type => [cells on the wire, PHP values]. */
$types = [
    "Int8" => [["\0", "\x7f", "\x80", "\xff"], [0, 127, -128, -1]],
    "Int16" => [["\0\0", "\xff\x7f", "\0\x80", "\xfe\xff"], [0, 32767, -32768, -2]],
    "Int32" => [["\x01\0\0\0", "\xff\xff\xff\x7f", "\0\0\0\x80", "\xff\xff\xff\xff"], [1, 2147483647, num("-2147483648"), -1]],
    "Int64" => [["\0\0\0\0\x01\0\0\0", str_repeat("\xff", 7) . "\x7f", str_repeat("\0", 7) . "\x80", str_repeat("\xff", 8)],
        [num("4294967296"), num("9223372036854775807"), num("-9223372036854775808"), -1]],
    "UInt8" => [["\0", "\x7f", "\x80", "\xff"], [0, 127, 128, 255]],
    "UInt16" => [["\0\0", "\xff\x7f", "\0\x80", "\xfe\xff"], [0, 32767, 32768, 65534]],
    "UInt32" => $epochs,
    "UInt64" => [["\x02\0\0\0\0\0\0\0", str_repeat("\xff", 7) . "\x7f", str_repeat("\0", 7) . "\x80", str_repeat("\xff", 8)],
        [2, num("9223372036854775807"), "9223372036854775808", "18446744073709551615"]],
    "Float32" => [["\0\0\xc0\x3f", "\0\0\0\x80", "\0\0\x80\xff", "\0\0\xc0\x7f"], [1.5, -0.0, -INF, NAN]],
    "Float64" => [["\x9a\x99\x99\x99\x99\x99\xb9\x3f", "\0\0\0\0\0\0\0\x80", "\0\0\0\0\0\0\xf0\x7f", "\0\0\0\0\0\0\xf8\x7f"], [0.1, -0.0, INF, NAN]],
    "Bool" => [["\0", "\x01", "\0", "\x01"], [false, true, false, true]],
    "String" => [array_map("wire_str", $texts), $texts],
    "DateTime" => $epochs,
    "SimpleAggregateFunction(max, Int16)" => [["\0\0", "\xff\x7f", "\0\x80", "\xfe\xff"], [0, 32767, -32768, -2]],
    "Date" => [["\0\0", "\x01\0", "\x02\0", "\xff\xff"], [0, 86400, 172800, num("5662224000")]],
    "Date32" => [["\xff\xff\xff\xff", "\0\0\0\0", "\xff\xff\xff\x7f", "\0\0\0\x80"],
        [-86400, 0, num("185542587100800"), num("-185542587187200")]],
    "Time" => [["\xff\xff\xff\xff", "\0\0\0\0", "\xff\xff\xff\x7f", "\0\0\0\x80"], [-1, 0, 2147483647, num("-2147483648")]],
    "DateTime64(9, 'UTC')" => [[str_repeat("\xff", 8), str_repeat("\0", 8), str_repeat("\xff", 7) . "\x7f", str_repeat("\0", 7) . "\x80"],
        [-1, 0, num("9223372036854775807"), num("-9223372036854775808")]],
    "Time64(3)" => [[str_repeat("\xff", 8), str_repeat("\0", 8), "\0\0\0\0\1\0\0\0", "\0\0\0\0\xff\xff\xff\xff"],
        [-1, 0, num("4294967296"), num("-4294967296")]],
    "SimpleAggregateFunction(any, Date32)" => [["\xff\xff\xff\xff", "\0\0\0\0", "\x01\0\0\0", "\x02\0\0\0"], [-86400, 0, 86400, 172800]],
    /* These have no direct reader. */
    "FixedString(2)" => [["ab", "c\0", "\0\0", "\0d"], ["ab", "c", "", "\0d"]],
];
foreach ($types as $type => list($cells, $values)) {
    if (strncmp($type, "Simple", 6) === 0) continue;
    /* The second cell is NULL, whatever its bytes are. */
    $values[1] = null;
    $types["Nullable($type)"] = [$cells, $values];
}
/* Row numbers of each block. The second block has other bytes at the same
 * rows. */
$layouts = ["blocks" => [[0, 1, 2, 3], [3, 1, 0]], "single rows" => [[0], [1], [2], [3]]];

function block(array $types, array $rows): string {
    $columns = [];
    foreach ($types as $type => list($cells)) {
        $map = $bytes = "";
        foreach ($rows as $row) {
            $map .= $row === 1 ? "\1" : "\0";
            $bytes .= $cells[$row];
        }
        $columns[] = [$type, $type, (strncmp($type, "Nullable", 8) === 0 ? $map : "") . $bytes];
    }
    return wire_data_block($columns, count($rows));
}
function run(array $types, array $blocks, callable $op) {
    $response = block($types, []);
    foreach ($blocks as $rows) $response .= block($types, $rows);
    list($status, $result) = wire_run(wire_default_hello_hex(), wire_response_file($response . "\x05"), $op);
    if ($status !== "ok") var_dump($result);
    return $result;
}
/* serialize() tells -0.0 from 0.0 and 1 from "1", and matches NAN with NAN. */
function check(string $label, array $rows, array $types, array $blocks): void {
    $order = array_merge(...$blocks);
    $bad = count($rows) === count($order) ? [] : ["row count"];
    foreach ($types as $type => list(, $values)) {
        $want = [];
        foreach ($order as $row) $want[] = $values[$row];
        if (serialize(array_column($rows, $type)) !== serialize($want)) $bad[] = $type;
    }
    echo "$label: ", $bad ? "bad " . implode(", ", $bad) : "ok", "\n";
}
$readers = [
    "select" => function ($c, $flags) { return $c->select("SELECT 1", [], $flags); },
    "selectStatement" => function ($c, $flags) { return $c->selectStatement("SELECT 1", [], "", [], $flags)->toArray(); },
    "selectStream" => function ($c, $flags) { return iterator_to_array($c->selectStream("SELECT 1", [], "", [], $flags)); },
    "selectStreamCallback" => function ($c, $flags) {
        $rows = [];
        $c->selectStreamCallback("SELECT 1", function ($row) use (&$rows) { $rows[] = $row; }, [], "", [], $flags);
        return $rows;
    },
];
$dates = [
    "DateTime" => [$epochs[0], ["1970-01-01 00:00:00", "2038-01-19 03:14:07", "2038-01-19 03:14:08", "2106-02-07 06:28:15"]],
    "Date" => [["\0\0", "\1\0", "\2\0", "\3\0"], ["1970-01-01", "1970-01-02", "1970-01-03", "1970-01-04"]],
    "Date32" => [["\xff\xff\xff\xff", "\0\0\0\0", "\1\0\0\0", "\2\0\0\0"], ["1969-12-31", "1970-01-01", "1970-01-02", "1970-01-03"]],
    "Time" => [["\xff\xff\xff\xff", "\0\0\0\0", "\1\0\0\0", "\2\0\0\0"], ["-00:00:01", "00:00:00", "00:00:01", "00:00:02"]],
    "DateTime64(9, 'UTC')" => [[str_repeat("\xff", 8), str_repeat("\0", 8), wire_u64(1), wire_u64(2)], ["1969-12-31 23:59:59.999999999", "1970-01-01 00:00:00.000000000", "1970-01-01 00:00:00.000000001", "1970-01-01 00:00:00.000000002"]],
    "Time64(3)" => [[str_repeat("\xff", 8), str_repeat("\0", 8), wire_u64(1), wire_u64(2)], ["-00:00:00.001", "00:00:00.000", "00:00:00.001", "00:00:00.002"]],
];
foreach ($dates as $type => [$cells, $values]) {
    $values[1] = null;
    $dates["Nullable($type)"] = [$cells, $values];
}
foreach ($readers as $name => $reader) {
    foreach ($layouts as $layout => $blocks) {
        $rows = run($types, $blocks, function ($c) use ($reader) { return $reader($c, 0); });
        check("$name, $layout", $rows, $types, $blocks);
    }
    $rows = run($dates, $layouts["blocks"], function ($c) use ($reader) { return $reader($c, ClickHouse::DATE_AS_STRINGS); });
    check("$name, date strings", $rows, $dates, $layouts["blocks"]);
}

/* The modes that return no rows read one column, or two. */
$two = ["UInt16" => $types["UInt16"], "Nullable(Float32)" => $types["Nullable(Float32)"]];
$column = run($two, $layouts["blocks"], function ($c) { return $c->select("SELECT 1", [], ClickHouse::FETCH_COLUMN); });
echo "FETCH_COLUMN: ", json_encode($column), "\n";
$pairs = run($two, $layouts["blocks"], function ($c) { return $c->select("SELECT 1", [], ClickHouse::FETCH_KEY_PAIR); });
echo "FETCH_KEY_PAIR: ", str_replace("\n", "", var_export($pairs, true)), "\n";
?>
--EXPECT--
select, blocks: ok
select, single rows: ok
select, date strings: ok
selectStatement, blocks: ok
selectStatement, single rows: ok
selectStatement, date strings: ok
selectStream, blocks: ok
selectStream, single rows: ok
selectStream, date strings: ok
selectStreamCallback, blocks: ok
selectStreamCallback, single rows: ok
selectStreamCallback, date strings: ok
FETCH_COLUMN: [0,32767,32768,65534,65534,32767,0]
FETCH_KEY_PAIR: array (  0 => 1.5,  32767 => NULL,  32768 => -INF,  65534 => NAN,)
