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
?>
--EXPECT--
2000-02-29|1900-02-28|2038-01-19 03:14:08|1969-12-31 23:59:59.999|2000-02-29 01:02:03.000000007
2000-02-29	1900-02-28	2038-01-19 03:14:08	1969-12-31 23:59:59.999	2000-02-29 01:02:03.000000007
