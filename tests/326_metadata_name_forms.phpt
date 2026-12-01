--TEST--
Metadata helpers take raw names; showCreateTable, truncateTable and dropPartition take SQL identifiers
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";

$c = new ClickHouse(clickhouse_test_config());
$c->execute("DROP DATABASE IF EXISTS `test-326`");
$c->execute("CREATE DATABASE `test-326`");
$c->setDatabase("test-326");
$c->execute("CREATE TABLE `t-326` (d Date, x UInt8) ENGINE=MergeTree PARTITION BY d ORDER BY x");
$c->execute("INSERT INTO `t-326` VALUES ('2024-01-01', 1), ('2024-01-02', 2)");

function show(string $label, callable $fn): void
{
    try {
        $r = $fn();
        echo $label, ": ", json_encode(is_array($r) && isset($r["rows"]) ? (int)$r["rows"] : (is_array($r) ? count($r) : $r)), "\n";
    } catch (ClickHouseException $e) {
        echo $label, ": ", $e->getMessage(), "\n";
    }
}

/* Raw names, compared as string values. A backtick-quoted name matches nothing. */
foreach (["t-326", "`t-326`", "test-326.t-326", "test-326.`t-326`"] as $t) {
    show("tableSize($t)", fn() => $c->tableSize($t));
    show("partitions($t)", fn() => $c->partitions($t));
}
show("tableSize(a.b.c)", fn() => $c->tableSize("a.b.c"));
show("partitions(a.b.c)", fn() => $c->partitions("a.b.c"));
show("isExists(raw)", fn() => $c->isExists("test-326", "t-326"));
show("isExists(quoted table)", fn() => $c->isExists("test-326", "`t-326`"));
show("isExists(quoted db)", fn() => $c->isExists("`test-326`", "t-326"));
foreach (["test-326", "`test-326`"] as $d) {
    show("showTables($d)", fn() => $c->showTables($d));
    show("databaseSize($d)", fn() => $c->databaseSize($d));
    show("tablesSize($d)", fn() => $c->tablesSize($d));
}

/* SQL identifiers: anything outside [A-Za-z_][A-Za-z0-9_]* needs backticks. */
show("showCreateTable(raw)", fn() => $c->showCreateTable("t-326"));
show("showCreateTable(quoted)", fn() => strpos($c->showCreateTable("`test-326`.`t-326`"), "CREATE TABLE") === 0);
show("dropPartition(raw)", fn() => $c->dropPartition("t-326", "2024-01-01"));
show("dropPartition(quoted)", fn() => $c->dropPartition("`t-326`", "2024-01-01"));
show("partitions after drop", fn() => $c->partitions("t-326"));
show("truncateTable(raw)", fn() => $c->truncateTable("test-326.t-326"));
show("truncateTable(quoted)", fn() => $c->truncateTable("`test-326`.`t-326`"));
show("rows after truncate", fn() => $c->select("SELECT count() FROM `t-326`", [], ClickHouse::FETCH_ONE));

$c->execute("DROP DATABASE `test-326`");
?>
--EXPECT--
tableSize(t-326): 2
partitions(t-326): 2
tableSize(`t-326`): 0
partitions(`t-326`): 0
tableSize(test-326.t-326): 2
partitions(test-326.t-326): 2
tableSize(test-326.`t-326`): 0
partitions(test-326.`t-326`): 0
tableSize(a.b.c): table argument must be `table` or `db.table` (at most one dot)
partitions(a.b.c): table argument must be `table` or `db.table` (at most one dot)
isExists(raw): true
isExists(quoted table): false
isExists(quoted db): false
showTables(test-326): 1
databaseSize(test-326): 2
tablesSize(test-326): 1
showTables(`test-326`): 0
databaseSize(`test-326`): 0
tablesSize(`test-326`): 0
showCreateTable(raw): table name contains an invalid character
showCreateTable(quoted): true
dropPartition(raw): table name contains an invalid character
dropPartition(quoted): true
partitions after drop: 1
truncateTable(raw): table name contains an invalid character
truncateTable(quoted): true
rows after truncate: 0
