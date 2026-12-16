--TEST--
Enum values map to the first matching name, sorted or not
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
if (!function_exists("proc_open")) print "skip proc_open unavailable";
?>
--FILE--
<?php
require __DIR__ . "/_wire_mock.inc";

function enum_select(string $type, array $values, string $pack): void
{
    $response = bin2hex(wire_select_response([["e", $type, pack($pack, ...$values)]], count($values)));
    $r = wire_run(wire_default_hello_hex(), $response, wire_select_op());
    echo strlen($type) > 60 ? "Enum16 x1000" : $type, " [", implode(",", $values), "]: ";
    echo $r[0] === "ok" ? implode(",", array_column($r[1], "e")) : "$r[0]: $r[1]";
    echo isset($r[2]) ? " $r[2]" : "", "\n";
}

/* Strictly ascending, as servers declare them: first, middle, last. */
enum_select("Enum8('a' = -128, 'b' = 0, 'c' = 127)", [-128, 0, 127, 0], "c*");
/* Absent values below, between and above the declared ones. */
enum_select("Enum8('a' = -5, 'b' = 0, 'c' = 5)", [-6], "c*");
enum_select("Enum8('a' = -5, 'b' = 0, 'c' = 5)", [1], "c*");
enum_select("Enum8('a' = -5, 'b' = 0, 'c' = 5)", [6], "c*");
/* Not ascending after the first pair, then descending. */
enum_select("Enum8('b' = 2, 'a' = 1, 'c' = 3)", [2, 1, 3], "c*");
enum_select("Enum8('c' = 3, 'b' = 2, 'a' = 1)", [1, 2, 3], "c*");
enum_select("Enum8('c' = 3, 'b' = 2, 'a' = 1)", [4], "c*");
/* Repeated values keep the first declared name. */
enum_select("Enum8('x' = 1, 'y' = 1, 'z' = 2)", [1, 2], "c*");
enum_select("Enum8('z' = 2, 'x' = 1, 'y' = 1)", [1, 2], "c*");
/* One item, and a 1,000-item Enum16 at both ends and the middle. */
enum_select("Enum16('only' = -32768)", [-32768], "v*");
$items = [];
for ($i = 0; $i < 1000; $i++) $items[] = "'v$i' = " . ($i * 3 - 1500);
$long = "Enum16(" . implode(", ", $items) . ")";
enum_select($long, [-1500, 0, 1497], "v*");
enum_select($long, [-1501], "v*");
enum_select($long, [1], "v*");
enum_select($long, [1498], "v*");

/* Integer values bound for an Enum column must be declared. */
foreach ([
    ["Enum8('a' = 1, 'b' = 2, 'c' = 3)", [1, 3]],
    ["Enum8('a' = 1, 'b' = 2, 'c' = 3)", [0]],
    ["Enum8('a' = 1, 'b' = 2, 'c' = 3)", [4]],
    ["Enum8('b' = 2, 'a' = 1, 'c' = 3)", [2]],
    ["Enum8('c' = 3, 'b' = 2, 'a' = 1)", [1, 3]],
    ["Enum8('c' = 3, 'b' = 2, 'a' = 1)", [5]],
] as [$type, $values]) {
    $r = wire_run(wire_default_hello_hex(), bin2hex(wire_select_response([["n", "UInt8", "\x01"]], 1)),
        function ($client) use ($type, $values) {
            return $client->selectWithExternalData("SELECT 1 AS n", [
                ["name" => "e", "columns" => ["v" => $type], "rows" => array_map(fn($v) => [$v], $values)],
            ]);
        });
    echo "write $type [", implode(",", $values), "]: ", $r[0] === "ok" ? "ok" : "$r[0]: $r[1]",
        isset($r[2]) ? " $r[2]" : "", "\n";
}
?>
--EXPECT--
Enum8('a' = -128, 'b' = 0, 'c' = 127) [-128,0,127,0]: a,b,c,b
Enum8('a' = -5, 'b' = 0, 'c' = 5) [-6]: exception: Invalid Enum value
Enum8('a' = -5, 'b' = 0, 'c' = 5) [1]: exception: Invalid Enum value
Enum8('a' = -5, 'b' = 0, 'c' = 5) [6]: exception: Invalid Enum value
Enum8('b' = 2, 'a' = 1, 'c' = 3) [2,1,3]: b,a,c
Enum8('c' = 3, 'b' = 2, 'a' = 1) [1,2,3]: a,b,c
Enum8('c' = 3, 'b' = 2, 'a' = 1) [4]: exception: Invalid Enum value
Enum8('x' = 1, 'y' = 1, 'z' = 2) [1,2]: x,z
Enum8('z' = 2, 'x' = 1, 'y' = 1) [1,2]: x,z
Enum16('only' = -32768) [-32768]: only
Enum16 x1000 [-1500,0,1497]: v0,v500,v999
Enum16 x1000 [-1501]: exception: Invalid Enum value
Enum16 x1000 [1]: exception: Invalid Enum value
Enum16 x1000 [1498]: exception: Invalid Enum value
write Enum8('a' = 1, 'b' = 2, 'c' = 3) [1,3]: ok
write Enum8('a' = 1, 'b' = 2, 'c' = 3) [0]: exception: Enum integer value 0 is not declared in Enum8('a' = 1, 'b' = 2, 'c' = 3)
write Enum8('a' = 1, 'b' = 2, 'c' = 3) [4]: exception: Enum integer value 4 is not declared in Enum8('a' = 1, 'b' = 2, 'c' = 3)
write Enum8('b' = 2, 'a' = 1, 'c' = 3) [2]: ok
write Enum8('c' = 3, 'b' = 2, 'a' = 1) [1,3]: ok
write Enum8('c' = 3, 'b' = 2, 'a' = 1) [5]: exception: Enum integer value 5 is not declared in Enum8('c' = 3, 'b' = 2, 'a' = 1)
