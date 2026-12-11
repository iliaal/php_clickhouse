--TEST--
UUID reads preserve both little-endian halves in compact and dashed output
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
$a = '00112233-4455-6677-8899-aabbccddeeff';
$b = 'f1e2d3c4-b5a6-9788-796a-5b4c3d2e1f00';
$sql = "WITH toUUID('$a') AS a, toUUID('$b') AS b " .
    "SELECT a AS event_id, [b, a] AS related_ids";
foreach ([0, ClickHouse::UUID_WITH_DASHES] as $mode) {
    [$x, $y] = $mode ? [$a, $b] : [str_replace('-', '', $a), str_replace('-', '', $b)];
    $expected = [['event_id' => $x, 'related_ids' => [$y, $x]]];
    var_dump($c->select($sql, [], $mode) === $expected);
    var_dump($c->selectStatement($sql, [], "", [], $mode)->toArray() === $expected);
    var_dump(iterator_to_array($c->selectStream($sql, [], "", [], $mode)) === $expected);
    $rows = [];
    $c->selectStreamCallback($sql, function ($row) use (&$rows) {
        $rows[] = $row;
    }, [], "", [], $mode);
    var_dump($rows === $expected);
}

$scalar = "SELECT toUUID('$a') AS a, toUUID('$b') AS b";
$x = str_replace('-', '', $a);
$y = str_replace('-', '', $b);
foreach (['TabSeparated' => "$x\t$y\n", 'CSV' => "$x,$y\r\n"] as $format => $expected) {
    $stream = fopen('php://temp', 'w+');
    $count = $c->selectToStream($scalar, [], $stream, $format);
    rewind($stream);
    var_dump($count === 1 && stream_get_contents($stream) === $expected);
    fclose($stream);
}
?>
--EXPECT--
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
