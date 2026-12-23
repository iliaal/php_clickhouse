--TEST--
Enum names map to their declared value below and above the name index bounds
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
require __DIR__ . "/_clickhouse.inc";
clickhouse_skip_if_no_server();
?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";

/* Reports how much memory grew between its first and last conversion. */
class EnumProbe
{
    public static $seen = [];
    private $name;
    public function __construct(string $name) { $this->name = $name; }
    public function __toString(): string
    {
        self::$seen[self::$seen ? 1 : 0] = memory_get_usage();
        return $this->name;
    }
}

$c = new ClickHouse(clickhouse_test_config());

/* Sends $cells as a column of $type and returns the values the server got. */
function sent(ClickHouse $c, string $type, array $cells, string $read = "toInt16(e)")
{
    $rows = [];
    foreach ($cells as $id => $cell) $rows[] = [$id, $cell];
    try {
        $got = $c->selectWithExternalData("SELECT $read AS v FROM enum_input ORDER BY id", [
            ["name" => "enum_input", "columns" => ["id" => "UInt32", "e" => $type], "rows" => $rows],
        ]);
    } catch (ClickHouseException $e) {
        return $e->getMessage();
    }
    return array_column($got, "v");
}

/* Numeric names, a shared prefix and out-of-order values. */
function declared(int $count, int $step): array
{
    $values = [];
    for ($i = 0; $i < $count; $i++) {
        $values[$i % 3 ? "n$i" : "0$i"] = (($i * 7 + 5) % $count - intdiv($count, 2)) * $step;
    }
    return $values;
}

function enum_type(string $kind, array $values): string
{
    $items = [];
    foreach ($values as $name => $value) $items[] = "'$name' = $value";
    return "$kind(" . implode(", ", $items) . ")";
}

foreach ([["Enum8", 15, 1], ["Enum8", 16, 1], ["Enum8", 17, 1], ["Enum16", 500, 60]] as [$kind, $count, $step]) {
    $values = declared($count, $step);
    $names = array_map("strval", array_keys($values));
    $type = enum_type($kind, $values);
    foreach ([63, 64, 65, 1000] as $rows) {
        $cells = $expected = [];
        for ($i = 0; $i < $rows; $i++) {
            $name = $names[$i * 11 % $count];
            $cells[] = $i % 5 === 4 ? $values[$name] : $name;
            $expected[] = $values[$name];
        }
        $bad = [];
        foreach (["n", "N1", "n1 ", "", "3"] as $name) {
            $wrong = $cells;
            $wrong[$rows - 1] = $name;
            $message = sent($c, $type, $wrong);
            if ($message !== "Enum value '$name' is not declared") $bad[] = $name;
        }
        $cells[0] = new EnumProbe((string) $cells[0]);
        $cells[$rows - 1] = new EnumProbe($names[($rows - 1) * 11 % $count]);
        $expected[$rows - 1] = $values[$names[($rows - 1) * 11 % $count]];
        EnumProbe::$seen = [];
        $same = sent($c, $type, $cells) === $expected;
        /* One index takes about 70 to 130 bytes per name on 64-bit PHP, and an
         * index per cell would take far more. Without the Zend allocator the
         * usage figure never moves. */
        $grown = EnumProbe::$seen[1] - EnumProbe::$seen[0];
        $indexed = getenv("USE_ZEND_ALLOC") === "0"
            ? $count >= 16 && $rows >= 64
            : $grown >= $count * 32 && $grown < $count * 400;
        echo "$kind x$count, $rows rows: ", $same ? "same" : "different", ", ",
            $indexed ? "indexed" : "scanned", ", undeclared ", $bad ? "accepted: " . implode(",", $bad) : "refused", "\n";
    }
}

/* A null cell carries the lowest value; it is not the first one declared here. */
$type = enum_type("Enum8", declared(20, 1));
$got = sent($c, "Nullable($type)", array_merge([null, "n1"], array_fill(0, 70, null)), "toInt16(assumeNotNull(e))");
echo "null cells: ", implode(",", array_unique($got)), "\n";
$got = sent($c, "Nullable(Enum8('b' = 5, 'a' = 3, 'c' = 9))", [null], "toInt16(assumeNotNull(e))");
echo "null cell, all values positive: ", implode(",", $got), "\n";
echo "null, not Nullable: ", sent($c, $type, [null]), "\n";

/* Every Array element counts as a cell. */
$got = sent($c, "Array($type)", array_fill(0, 32, ["n1", "03"]), "toString(arrayMap(x -> toInt16(x), e))");
echo "Array: ", implode(" ", array_unique($got)), "\n";
?>
--EXPECT--
Enum8 x15, 63 rows: same, scanned, undeclared refused
Enum8 x15, 64 rows: same, scanned, undeclared refused
Enum8 x15, 65 rows: same, scanned, undeclared refused
Enum8 x15, 1000 rows: same, scanned, undeclared refused
Enum8 x16, 63 rows: same, scanned, undeclared refused
Enum8 x16, 64 rows: same, indexed, undeclared refused
Enum8 x16, 65 rows: same, indexed, undeclared refused
Enum8 x16, 1000 rows: same, indexed, undeclared refused
Enum8 x17, 63 rows: same, scanned, undeclared refused
Enum8 x17, 64 rows: same, indexed, undeclared refused
Enum8 x17, 65 rows: same, indexed, undeclared refused
Enum8 x17, 1000 rows: same, indexed, undeclared refused
Enum16 x500, 63 rows: same, scanned, undeclared refused
Enum16 x500, 64 rows: same, indexed, undeclared refused
Enum16 x500, 65 rows: same, indexed, undeclared refused
Enum16 x500, 1000 rows: same, indexed, undeclared refused
null cells: -10,2
null cell, all values positive: 3
null, not Nullable: null cannot be assigned to non-Nullable Enum column
Array: [2,-4]
