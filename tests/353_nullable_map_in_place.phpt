--TEST--
Array(Nullable), Array(LowCardinality) and Map inserts convert cells from the rows without copying them first
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
require __DIR__ . '/_clickhouse.inc';
clickhouse_skip_if_no_server();
?>
--INI--
memory_limit=256M
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
$client = new ClickHouse(clickhouse_test_config());
$client->setDatabase('default');

class Later353 {
    private $act;
    function __construct(callable $act) { $this->act = $act; }
    function __toString(): string { ($this->act)(); return 'object'; }
}

function table353($client, string $type): void {
    $client->execute('DROP TABLE IF EXISTS test_353');
    $client->execute("CREATE TABLE test_353 (id UInt32, v $type) ENGINE = Memory");
}
function attempt353($client, string $type, array $values): void {
    table353($client, $type);
    try {
        $rows = [];
        foreach ($values as $id => $value) $rows[] = [$id, $value];
        $client->insert('test_353', ['id', 'v'], $rows);
        echo implode(' ', $client->select('SELECT toString(v) AS s FROM test_353 ORDER BY id', [], ClickHouse::FETCH_COLUMN)), "\n";
    } catch (ClickHouseException $e) {
        echo $e->getMessage(), "\n";
    }
}

echo "-- memory\n";
$nullable = array_fill(0, 1000, 0.5);
$nullable[7] = null;
$strings = array_fill(0, 1000, 'ab');
$map = [];
for ($i = 0; $i < 1000; ++$i) $map["k$i"] = 'ab';
/* A copy of the 500,000 cells, or of the 500,000 keys alone, takes at least 8 MB
 * on top of the column, which stays below 6 MB, or 9 MB with String keys. */
foreach ([
    ['Array(Nullable(Float32))', $nullable, 8000000], ['Array(LowCardinality(String))', $strings, 8000000],
    ['Map(LowCardinality(String), LowCardinality(String))', $map, 8000000],
    ['Map(LowCardinality(String), Float32)', array_fill_keys(array_keys($map), 0.5), 8000000],
    ['Array(Nullable(String))', $strings, 8000000], ['Map(String, LowCardinality(String))', $map, 12000000],
] as [$type, $row, $limit]) {
    table353($client, $type);
    $rows = [];
    for ($id = 0; $id < 500; ++$id) $rows[] = [$id, $row];
    $before = memory_get_usage();
    $client->insert('test_353', ['id', 'v'], $rows);
    $grown = memory_get_peak_usage() - $before;
    echo $type, ': ', $grown < $limit ? 'no copy' : "grew by $grown bytes", ', ',
        $client->select('SELECT sum(length(v)) FROM test_353', [], ClickHouse::FETCH_ONE), " cells\n";
}
unset($rows);

echo "-- values\n";
attempt353($client, 'Array(Nullable(Int16))', [[1, null, -3], [], [null], [5 => 4, 'k' => '5']]);
attempt353($client, 'Array(Nullable(FixedString(3)))', [[null, 'ab', "a\0b"], ['abc']]);
attempt353($client, 'Array(LowCardinality(String))', [['b', '', 'a'], [], ['a', 7, 'b']]);
attempt353($client, 'Array(LowCardinality(Nullable(String)))', [['b', null, ''], [null, 'b']]);
attempt353($client, 'Map(String, String)', [['a' => 'x', '' => 5], [], ["b\0c" => '']]);
attempt353($client, 'Map(LowCardinality(String), String)', [['a' => 'x', 'b' => 'y'], [], ['b' => 'z', '' => 'w']]);
attempt353($client, 'Map(String, LowCardinality(String))', [['a' => 'x', 'b' => 'y'], [], ['c' => 'x']]);
attempt353($client, 'Map(String, UInt64)', [['a' => '18446744073709551615', 'b' => 2]]);
attempt353($client, 'Map(String, Float32)', [['a' => 0.5, 'b' => '2']]);
attempt353($client, 'Array(Map(String, UInt8))', [[['a' => 1], [], ['b' => 2, 'c' => 3]], []]);
attempt353($client, 'Array(Map(String, UInt8))', [[[['a', 1]]], [['b' => 2]]]);
$hole = ['a' => 'x', 'b' => 'y', 'c' => 'z'];
unset($hole['b']);
attempt353($client, 'Map(String, String)', [$hole, ['b' => 'last']]);

echo "-- nesting: 32 levels of types are allowed\n";
foreach (['Array(Nullable(UInt8))' => [29, [1, null]], 'Array(LowCardinality(String))' => [30, ['a']]] as $type => [$tuples, $value]) {
    for ($i = 0; $i < $tuples; ++$i) $value = [$value];
    attempt353($client, str_repeat('Tuple(', $tuples) . $type . str_repeat(')', $tuples), [$value]);
    ++$tuples;
    attempt353($client, str_repeat('Tuple(', $tuples) . $type . str_repeat(')', $tuples), [[$value]]);
}

echo "-- __toString() that changes later cells\n";
$later = 'before';
$change = new Later353(function () use (&$later) { $later = 'after'; });
attempt353($client, 'Array(Nullable(String))', [[$change, &$later]]);
$later = 'before';
attempt353($client, 'Map(String, String)', [['a' => $change, 'b' => &$later]]);
unset($later);
table353($client, 'Map(String, String)');
$rows = [];
$rows[] = [1, ['a' => new Later353(function () use (&$rows) { $rows[0][1]['b'] = 'after'; $rows[1] = null; }), 'b' => 'before']];
$rows[] = [2, ['c' => 'kept']];
$client->insert('test_353', ['id', 'v'], $rows);
echo implode(' ', $client->select('SELECT toString(v) FROM test_353 ORDER BY id', [], ClickHouse::FETCH_COLUMN)), "\n";
var_dump($rows[1]);

echo "-- errors\n";
$throw = new Later353(function () { throw new ClickHouseException('from __toString'); });
attempt353($client, 'Array(Nullable(UInt8))', [[null, 256]]);
attempt353($client, 'Array(Nullable(UInt8))', [[null, 256], 'text']);
attempt353($client, 'Array(LowCardinality(String))', [['a', null]]);
attempt353($client, 'Array(LowCardinality(FixedString(2)))', [['a', 'abc']]);
attempt353($client, 'Map(String, String)', [['a' => $throw], [7 => 'b']]);
attempt353($client, 'Map(String, String)', [['a' => $throw], ['b' => []]]);
attempt353($client, 'Map(String, UInt8)', [['a' => 256]]);
attempt353($client, 'Map(String, UUID)', [['a' => 'b']]);
attempt353($client, 'Map(UUID, String)', [['a' => 'b']]);
$client->execute('DROP TABLE test_353');
?>
--EXPECT--
-- memory
Array(Nullable(Float32)): no copy, 500000 cells
Array(LowCardinality(String)): no copy, 500000 cells
Map(LowCardinality(String), LowCardinality(String)): no copy, 500000 cells
Map(LowCardinality(String), Float32): no copy, 500000 cells
Array(Nullable(String)): no copy, 500000 cells
Map(String, LowCardinality(String)): no copy, 500000 cells
-- values
[1,NULL,-3] [] [NULL] [4,5]
[NULL,'ab\0','a\0b'] ['abc']
['b','','a'] [] ['a','7','b']
['b',NULL,''] [NULL,'b']
{'a':'x','':'5'} {} {'b\0c':''}
{'a':'x','b':'y'} {} {'b':'z','':'w'}
{'a':'x','b':'y'} {} {'c':'x'}
{'a':18446744073709551615,'b':2}
{'a':0.5,'b':2}
[{'a':1},{},{'b':2,'c':3}] []
[{'a':1}] [{'b':2}]
{'a':'x','c':'z'} {'b':'last'}
-- nesting: 32 levels of types are allowed
((((((((((((((((((((((((((((([1,NULL])))))))))))))))))))))))))))))
ClickHouse column nested-type depth exceeds limit
((((((((((((((((((((((((((((((['a']))))))))))))))))))))))))))))))
ClickHouse column nested-type depth exceeds limit
-- __toString() that changes later cells
['object','before']
{'a':'object','b':'before'}
{'a':'object','b':'before'} {'c':'kept'}
NULL
-- errors
value out of range for UInt8
The inserted data is not an array type
null cannot be assigned to non-Nullable column LowCardinality String
FixedString value exceeds the declared column width
Map(String, *) row entry must have a string key
from __toString
Map value out of range for UInt8
UUID format error
UUID key format error
