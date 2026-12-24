--TEST--
PHP arrays bind to Array parameters declared with a float type alias
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());
/* Quoted elements are refused by the server's array parser. */
foreach (["REAL", "Single", "FLOAT", "Double", "DOUBLE PRECISION", "Nullable(Real)"] as $type) {
    echo $type, ": ", $c->select("SELECT toString({v:Array($type)})", ["v" => [1.5, 2]], ClickHouse::FETCH_ONE), "\n";
}
?>
--EXPECT--
REAL: [1.5,2]
Single: [1.5,2]
FLOAT: [1.5,2]
Double: [1.5,2]
DOUBLE PRECISION: [1.5,2]
Nullable(Real): [1.5,2]
