--TEST--
Enum labels with escapes read and write as their real text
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
$client = new ClickHouse(clickhouse_test_config());
$client->execute("CREATE DATABASE IF NOT EXISTS test");
$client->execute("DROP TABLE IF EXISTS test.t342");
$client->execute(<<<'SQL'
CREATE TABLE test.t342 (
    id UInt8,
    e Enum8('it\'s' = 1, 'back\\slash' = 2, 'tab\there' = 3)
) ENGINE = Memory
SQL);
$labels = ["it's", "back\\slash", "tab\there"];
$rows = [];
foreach ($labels as $i => $label) $rows[] = [$i + 1, $label];
$client->insert("test.t342", ["id", "e"], $rows);
foreach ($client->select("SELECT id, e, toString(e) AS s FROM test.t342 ORDER BY id") as $row) {
    var_dump($row["e"] === $labels[$row["id"] - 1], $row["s"] === $row["e"]);
}
$client->execute("DROP TABLE test.t342");
?>
--EXPECT--
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
