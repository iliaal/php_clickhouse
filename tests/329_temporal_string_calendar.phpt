--TEST--
DATE_AS_STRINGS preserves calendar dates, pre-epoch fractions and zero padding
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

$c = new ClickHouse(clickhouse_test_config());
$sql = "SELECT toDate('2000-02-29') AS d, toDate32('1900-02-28') AS d32, "
     . "toDateTime('2038-01-19 03:14:08', 'UTC') AS dt, "
     . "toDateTime64('1969-12-31 23:59:59.999', 3, 'UTC') AS dt3, "
     . "toDateTime64('2000-02-29 01:02:03.000000007', 9, 'UTC') AS dt9";

$rows = $c->select($sql, [], ClickHouse::DATE_AS_STRINGS);
echo implode("|", $rows[0]), "\n";

$stream = fopen("php://temp", "w+");
$c->selectToStream($sql, [], $stream, "TabSeparated");
rewind($stream);
echo stream_get_contents($stream);
fclose($stream);

// Cover every supported precision, including the empty suffix at precision zero.
$whole = '2024-05-06 01:02:03';
$fraction = '001020309';
$columns = $expected = [];
for ($p = 0; $p <= 9; ++$p) {
    $columns[] = "toDateTime64('$whole.$fraction', $p, 'UTC') AS dt$p";
    $expected[] = $p ? $whole . '.' . substr($fraction, 0, $p) : $whole;
}

try {
    $c->select("SELECT CAST(0 AS Time64(0)) AS x");
    $hasTime64 = true;
} catch (ClickHouseException $e) {
    $hasTime64 = false;
}
if ($hasTime64) {
    $columns[] = "CAST('-01:02:03.000000007' AS Time64(9)) AS tm";
    $expected[] = '-01:02:03.000000007';
}
$sql = 'SELECT ' . implode(', ', $columns);
$values = $c->select($sql, [], ClickHouse::DATE_AS_STRINGS);
$stream = fopen("php://memory", "w+");
$c->selectToStream($sql, [], $stream, "TabSeparated");
rewind($stream);
var_dump(array_values($values[0]) === $expected);
var_dump(stream_get_contents($stream) === implode("\t", $expected) . "\n");
fclose($stream);
?>
--EXPECT--
2000-02-29|1900-02-28|2038-01-19 03:14:08|1969-12-31 23:59:59.999|2000-02-29 01:02:03.000000007
2000-02-29	1900-02-28	2038-01-19 03:14:08	1969-12-31 23:59:59.999	2000-02-29 01:02:03.000000007
bool(true)
bool(true)
