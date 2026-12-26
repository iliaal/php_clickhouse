--TEST--
Sixteen-bit array reads preserve signed and unsigned words in nested and streamed rows
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . '/_clickhouse.inc'; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
$c = new ClickHouse(clickhouse_test_config());
$sql = "SELECT toUInt8(number) AS id, if(number=0, [], [toInt16(-32768),toInt16(-257),toInt16(-1),toInt16(0),toInt16(256),toInt16(32767)]) AS s, if(number=0, [], [toUInt16(0),toUInt16(255),toUInt16(256),toUInt16(32767),toUInt16(32768),toUInt16(65535)]) AS u FROM numbers(3) ORDER BY id";
$empty = ['id'=>0, 's'=>[], 'u'=>[]];
$full = ['id'=>1, 's'=>[-32768,-257,-1,0,256,32767], 'u'=>[0,255,256,32767,32768,65535]];
$expected = [$empty,$full,array_replace($full,['id'=>2])];
var_dump($c->select($sql) === $expected);
var_dump(iterator_to_array($c->selectStream($sql), false) === $expected);
$rows = [];
$c->selectStreamCallback($sql, static function (array $row) use (&$rows) { $rows[] = $row; });
var_dump($rows === $expected);
$columnSql = "SELECT if(number=0, [], [toUInt16(256),toUInt16(65535)]) AS u FROM numbers(3) ORDER BY number";
var_dump($c->select($columnSql, [], ClickHouse::FETCH_COLUMN) === [[],[256,65535],[256,65535]]);
var_dump($c->select("SELECT [toInt16(-257),toInt16(32767)]", [], ClickHouse::FETCH_ONE) === [-257,32767]);
var_dump($c->select("SELECT number AS id, [toInt16(-257),toInt16(32767)] AS s FROM numbers(2) ORDER BY id", [], ClickHouse::FETCH_KEY_PAIR) === [[-257,32767],[-257,32767]]);
var_dump($c->selectStatement("SELECT [toUInt16(256),toUInt16(65535)]")->fetchOne() === [256,65535]);

$r = $c->select("SELECT [[toInt16(-32768),toInt16(256)],[],[toInt16(-1)]] AS n, [toNullable(toUInt16(65535)),NULL] AS nu, [toUInt32(65536)] AS wide, tuple([toInt16(-257)], [toUInt16(32768)]) AS t, [toUInt8(255)] AS byte")[0];
var_dump($r === ['n'=>[[-32768,256],[],[-1]],'nu'=>[65535,null],'wide'=>[65536],'t'=>[[-257],[32768]],'byte'=>[255]]);
$stream = fopen('php://memory', 'w+');
try {
    $c->selectToStream("SELECT [toUInt16(65535)] AS u", [], $stream);
    echo "unexpected stream acceptance\n";
} catch (ClickHouseException $e) {
    echo $e->getMessage(), "\n";
} finally {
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
selectToStream: column 'u' has unsupported type 'Array(UInt16)'; TSV/CSV cannot represent it
