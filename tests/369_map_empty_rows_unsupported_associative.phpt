--TEST--
Empty maps insert into a Map whose values need ordered pairs, whatever the other rows hold
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config() + ["map_as_pairs" => true]);
$c->execute("CREATE DATABASE IF NOT EXISTS test");
$pairs = [["k", ["a", "b"]]];
foreach ([
    ["Map(String, Array(String))", [[], []]],
    ["Map(String, Array(String))", [[], $pairs]],
    ["Array(Map(String, Array(String)))", [[], [$pairs, []]]],
    // No map at all in the batch: the type is still refused.
    ["Array(Map(String, Array(String)))", [[], []]],
    ["Array(Map(String, Array(String)))", [[[]], [$pairs]]],
    ["Map(String, Nullable(String))", [[], []]],
    ["Map(String, String)", [[], []]],
    ["Map(LowCardinality(String), UInt8)", [[], []]],
] as [$type, $values]) {
    $c->execute("DROP TABLE IF EXISTS test.map_empty_rows");
    $c->execute("CREATE TABLE test.map_empty_rows (id UInt8, m $type) ENGINE=Memory");
    try {
        $c->insert("test.map_empty_rows", ["id", "m"], [[0, $values[0]], [1, $values[1]]]);
        $rows = $c->select("SELECT toString(m) AS m FROM test.map_empty_rows ORDER BY id");
        echo "$type: ", implode(" ", array_column($rows, "m")), "\n";
    } catch (ClickHouseException $e) {
        echo "$type: ", $e->getMessage(), "\n";
    }
}
$c->execute("DROP TABLE test.map_empty_rows");
?>
--EXPECT--
Map(String, Array(String)): {} {}
Map(String, Array(String)): {} {'k':['a','b']}
Array(Map(String, Array(String))): [] [{'k':['a','b']},{}]
Array(Map(String, Array(String))): Unsupported Map value type: Array(String)
Array(Map(String, Array(String))): [{}] [{'k':['a','b']}]
Map(String, Nullable(String)): {} {}
Map(String, String): {} {}
Map(LowCardinality(String), UInt8): {} {}
