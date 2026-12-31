--TEST--
insertFromStream() keeps a blank line as an empty string when the only column is textual
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());
$c->execute("CREATE DATABASE IF NOT EXISTS test");

function load370($c, $type, $data, $format) {
    $c->execute("DROP TABLE IF EXISTS test.stream_blank_line");
    $c->execute("CREATE TABLE test.stream_blank_line (v $type) ENGINE=Memory");
    $fp = fopen("php://memory", "w+");
    fwrite($fp, $data);
    rewind($fp);
    $count = $c->insertFromStream("test.stream_blank_line", ["v"], $fp, $format);
    fclose($fp);
    $rows = $c->select("SELECT toString(v) AS v FROM test.stream_blank_line");
    echo "$type $format: $count ", json_encode(array_column($rows, "v")), "\n";
}

foreach (["String", "Nullable(String)", "LowCardinality(String)", "Enum8('' = 0, 'a' = 1, 'b' = 2)"] as $type) {
    load370($c, $type, "a\n\nb\n", "TSV");
}
load370($c, "String", "a\r\n\r\nb\r\n", "CSV");
load370($c, "String", "\n", "CSV");
load370($c, "String", "\nv\n\nb\n", "TSVWithNames");
load370($c, "FixedString(1)", "a\n\nb\n", "TSV");

// A blank line is not a value of these types and is still skipped.
load370($c, "UInt8", "1\n\n2\n\n", "TSV");
load370($c, "Enum8('a' = 1, 'b' = 2)", "a\n\nb\n\n", "CSV");

// What selectToStream() writes for one String column reads back.
foreach (["TSV", "CSV", "TSVWithNames", "CSVWithNames"] as $format) {
    $fp = fopen("php://memory", "w+");
    $c->selectToStream("SELECT arrayJoin(['', 'a', '']) AS v", [], $fp, $format);
    rewind($fp);
    load370($c, "String", stream_get_contents($fp), $format);
}
$c->execute("DROP TABLE test.stream_blank_line");
?>
--EXPECT--
String TSV: 3 ["a","","b"]
Nullable(String) TSV: 3 ["a","","b"]
LowCardinality(String) TSV: 3 ["a","","b"]
Enum8('' = 0, 'a' = 1, 'b' = 2) TSV: 3 ["a","","b"]
String CSV: 3 ["a","","b"]
String CSV: 1 [""]
String TSVWithNames: 2 ["","b"]
FixedString(1) TSV: 3 ["a","","b"]
UInt8 TSV: 2 ["1","2"]
Enum8('a' = 1, 'b' = 2) CSV: 2 ["a","b"]
String TSV: 3 ["","a",""]
String CSV: 3 ["","a",""]
String TSVWithNames: 3 ["","a",""]
String CSVWithNames: 3 ["","a",""]
