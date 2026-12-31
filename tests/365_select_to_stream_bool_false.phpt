--TEST--
selectToStream() writes a false Bool as 0, not as an empty cell
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());
$sql = "SELECT false::Bool AS f, true::Bool AS t, CAST(false AS Nullable(Bool)) AS nf, CAST(NULL AS Nullable(Bool)) AS n";
foreach (["TSV", "CSV"] as $format) {
    $fp = fopen("php://memory", "w+");
    $c->selectToStream($sql, [], $fp, $format);
    rewind($fp);
    echo addcslashes(stream_get_contents($fp), "\t\r\n"), "\n";
}
?>
--EXPECT--
0\t1\t0\t\N\n
0,1,0,\N\r\n
