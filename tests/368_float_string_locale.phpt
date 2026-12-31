--TEST--
Float strings are read with a decimal point under a comma-decimal LC_NUMERIC
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
require __DIR__ . "/_clickhouse.inc";
clickhouse_skip_if_no_server();
if (!setlocale(LC_NUMERIC, "de_DE.UTF-8", "de_DE.utf8", "fr_FR.UTF-8", "fr_FR.utf8")) print "skip no comma-decimal locale installed";
?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());
$c->execute("CREATE DATABASE IF NOT EXISTS test");
$c->execute("DROP TABLE IF EXISTS test.float_locale");
$c->execute("CREATE TABLE test.float_locale (f32 Float32, f64 Float64, p Point, m Map(Float64, String)) ENGINE=Memory");
setlocale(LC_NUMERIC, "de_DE.UTF-8", "de_DE.utf8", "fr_FR.UTF-8", "fr_FR.utf8");
var_dump(localeconv()["decimal_point"]);
$columns = ["f32", "f64", "p", "m"];

$c->insert("test.float_locale", $columns, [["\t\n\v\f\r 1.5", " 2.5e1", ["0.25", "0x10"], ["1.5" => "x", "INF" => "y"]]]);
echo json_encode($c->select("SELECT * FROM test.float_locale")[0]), "\n";

$csv = fopen("php://memory", "w+");
fwrite($csv, "3.5, 4.5\n");
rewind($csv);
$c->insertFromStream("test.float_locale", ["f32", "f64"], $csv, "CSV");
echo json_encode($c->select("SELECT f32, f64 FROM test.float_locale WHERE f32 > 2")[0]), "\n";

foreach ([
    ["1,5", 1, [1, 1], []],
    [1, "1e400", [1, 1], []],
    [1, "1e-400", [1, 1], []],
    [1, "   ", [1, 1], []],
    [1, 1, ["1,5", 1], []],
    [1, 1, [1, 1], ["1,5" => "x"]],
    [1, 1, [1, 1], ["1e400" => "x"]],
] as $row) {
    try {
        $c->insert("test.float_locale", $columns, [$row]);
        echo "accepted\n";
    } catch (ClickHouseException $e) {
        echo $e->getMessage(), "\n";
    }
}
$c->execute("DROP TABLE test.float_locale");
?>
--EXPECT--
string(1) ","
{"f32":1.5,"f64":25,"p":[0.25,16],"m":{"1.5":"x","INF":"y"}}
{"f32":3.5,"f64":4.5}
invalid float string for Float32
invalid float string for Float64
invalid float string for Float64
invalid float string for Float64
invalid float string for Point coordinate
Map float key is not a valid number: 1,5
Map float key is not a valid number: 1e400
