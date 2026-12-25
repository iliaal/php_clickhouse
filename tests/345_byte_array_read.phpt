--TEST--
Byte array results preserve signed, unsigned and boolean values in nested and streamed rows
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . '/_clickhouse.inc'; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
$c = new ClickHouse(clickhouse_test_config());
$sql = "SELECT number AS id, if(number=0, [], [toInt8(-128),toInt8(-1),toInt8(0),toInt8(127)]) AS s, if(number=0, [], [toUInt8(0),toUInt8(127),toUInt8(128),toUInt8(255)]) AS u, if(number=0, [], [toBool(0),toBool(1),toBool(0)]) AS b FROM numbers(3) ORDER BY id";
$empty = ['id'=>0,'s'=>[],'u'=>[],'b'=>[]];
$full = ['id'=>1,'s'=>[-128,-1,0,127],'u'=>[0,127,128,255],'b'=>[false,true,false]];
$expected = [$empty,$full,array_replace($full,['id'=>2])];
var_dump($c->select($sql) === $expected);
var_dump(iterator_to_array($c->selectStream($sql),false) === $expected);
$rows = [];
$c->selectStreamCallback($sql, static function (array $row) use (&$rows) { $rows[] = $row; });
var_dump($rows === $expected);
$r = $c->select("SELECT [[toInt8(-128),toInt8(127)],[]] AS n, [toNullable(toUInt8(255)),NULL] AS nu, [toUInt16(256),toUInt16(65535)] AS wide, tuple([toBool(1)], [toUInt8(128)]) AS t")[0];
var_dump($r === ['n'=>[[-128,127],[]],'nu'=>[255,null],'wide'=>[256,65535],'t'=>[[true],[128]]]);
?>
--EXPECT--
bool(true)
bool(true)
bool(true)
bool(true)
