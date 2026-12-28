--TEST--
Tuple, Array(Tuple) and ordered Map pair inserts convert fields from the rows without copying them first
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

class Later354 {
    private $act;
    function __construct(callable $act) { $this->act = $act; }
    function __toString(): string { ($this->act)(); return 'object'; }
}

function table354($client, string $type): void {
    $client->execute('DROP TABLE IF EXISTS test_354');
    $client->execute("CREATE TABLE test_354 (id UInt32, v $type) ENGINE = Memory");
}
function attempt354($client, string $type, array $values): void {
    table354($client, $type);
    try {
        $rows = [];
        foreach ($values as $id => $value) $rows[] = [$id, $value];
        $client->insert('test_354', ['id', 'v'], $rows);
        echo implode(' ', $client->select('SELECT toString(v) AS s FROM test_354 ORDER BY id', [], ClickHouse::FETCH_COLUMN)), "\n";
    } catch (ClickHouseException $e) {
        echo $e->getMessage(), "\n";
    }
}

echo "-- memory\n";
/* The list of 200,000 tuples and the columns take about 3 MB, or 12 MB for the
 * Tuple column (20 MB on PHP 7.4), whose rows insert() lists first. Copies of the
 * tuples or of one field bring that to more than 5 MB, and copies of all fields
 * to 13 MB or more, or 26 MB for the Tuple column. */
$pairs = array_fill(0, 1000, ['ab', 1]);
$wide = array_fill(0, 1000, [1, 2, null, 'ab']);
foreach ([
    ['Array(Tuple(LowCardinality(String), UInt8))', $pairs, 200, 'sum(length(v))', 5000000],
    ['Array(Tuple(UInt8, Int8, Nullable(UInt8), LowCardinality(String)))', $wide, 200, 'sum(length(v))', 5000000],
    ['Map(LowCardinality(String), UInt8)', $pairs, 200, 'sum(length(v))', 5000000],
    ['Tuple(UInt8, Int8, Nullable(UInt8), LowCardinality(String))', $wide[0], 200000, 'count()', 24000000],
] as [$type, $row, $count, $sum, $limit]) {
    table354($client, $type);
    $rows = array_fill(0, $count, [$row]);
    $before = memory_get_usage();
    $client->insert('test_354', ['v'], $rows);
    $grown = memory_get_peak_usage() - $before;
    echo $type, ': ', $grown < $limit ? 'no copy' : "grew by $grown bytes", ', ',
        $client->select("SELECT $sum FROM test_354", [], ClickHouse::FETCH_ONE), " tuples\n";
}
unset($rows);

echo "-- values\n";
attempt354($client, 'Tuple(Int16, String)', [[1, 'a'], ['-2', 'b'], [3, 4]]);
attempt354($client, 'Tuple(Int16, String)', [[1, 'a'], [1 => 'b', 0 => '-2'], [3, 4]]);
attempt354($client, 'Tuple(Nullable(Int16), Nullable(FixedString(3)))', [[null, 'ab'], [5, null]]);
attempt354($client, 'Tuple(LowCardinality(String), LowCardinality(Nullable(String)))', [['a', null], ['b', ''], ['a', 'c']]);
attempt354($client, "Tuple(Enum8('x' = 1, 'y' = 2), Array(UInt8), Tuple(String, Map(String, UInt8)))", [['x', [1, 2], ['a', ['k' => 1]]], [2, [], ['b', ['p' => 2, 'q' => 3]]]]);
attempt354($client, 'Array(Tuple(DateTime(\'UTC\'), Decimal(6, 2), Bool))', [[['2024-01-02 03:04:05', 1.25, true]], [], ['k' => [0, '2', false], 9 => [1, 3, 1]]]);
attempt354($client, "Array(Tuple(String, Nullable(Enum8('x' = 1)), Array(String)))", [[['a', 'x', ['b']], ['c', null, []]], [['d', 1, ['e', 'f']]]]);
attempt354($client, 'Array(Tuple(UInt8, Map(String, UInt8)))', [[[1, ['a' => 1]], [2, []]], [[3, [['b', 2]]]]]);
attempt354($client, 'Array(Tuple(UInt8, Map(String, UInt8)))', [[[1, ['a' => 1]], [2, [['b', 2]]]]]);
attempt354($client, 'Array(Tuple(String, UInt8))', [[], []]);
attempt354($client, 'Map(String, UInt8)', [[['a', 1], ['a', '2']], [], [[1 => 3, 0 => 4]]]);
attempt354($client, 'Map(UInt8, Nullable(String))', [[[1, null], [2, 'b']], [['3', 'c']]]);
attempt354($client, 'Map(LowCardinality(String), Array(UInt8))', [[['a', [1]], ['b', []]], [['a', [2, 3]]]]);
$shared = ['s', 1];
attempt354($client, 'Array(Tuple(String, UInt8))', [[$shared, $shared], [$shared]]);

echo "-- references\n";
$cell = 'r';
$tuple = ['t', 2];
attempt354($client, 'Tuple(String, UInt8)', [[&$cell, 1], &$tuple]);
attempt354($client, 'Array(Tuple(String, UInt8))', [[[&$cell, 1], &$tuple]]);
attempt354($client, 'Map(String, UInt8)', [[[&$cell, 1], &$tuple]]);

echo "-- nesting: 32 levels of types are allowed\n";
foreach (['UInt8' => [31, 1], 'Nullable(UInt8)' => [30, null], 'Array(Tuple(UInt8))' => [29, [[1]]]] as $type => [$tuples, $value]) {
    for ($i = 0; $i < $tuples; ++$i) $value = [$value];
    attempt354($client, str_repeat('Tuple(', $tuples) . $type . str_repeat(')', $tuples), [$value]);
    ++$tuples;
    attempt354($client, str_repeat('Tuple(', $tuples) . $type . str_repeat(')', $tuples), [[$value]]);
}

echo "-- __toString() that changes later cells\n";
$later = 'before';
$change = new Later354(function () use (&$later) { $later = 'after'; });
attempt354($client, 'Tuple(String, String)', [[$change, &$later]]);
$later = 'before';
attempt354($client, 'Array(Tuple(String, String))', [[[$change, 'a'], ['b', &$later]]]);
$later = 'before';
attempt354($client, 'Map(String, String)', [[[$change, 'a'], ['b', &$later]]]);
unset($later);
table354($client, 'Array(Tuple(String, Array(String)))');
$rows = [];
$rows[] = [1, [[new Later354(function () use (&$rows) { $rows[0][1][0][1] = ['after']; $rows[1] = null; }), ['before']]]];
$rows[] = [2, [['kept', ['kept']]]];
$client->insert('test_354', ['id', 'v'], $rows);
echo implode(' ', $client->select('SELECT toString(v) FROM test_354 ORDER BY id', [], ClickHouse::FETCH_COLUMN)), "\n";
var_dump($rows[1]);
$rows = null; /* the closure holds $rows by reference */

echo "-- errors\n";
$throw = new Later354(function () { throw new ClickHouseException('from __toString'); });
$hole = ['a', 'b', 1];
unset($hole[1]);
foreach (['Tuple(String, UInt8)' => 0, 'Array(Tuple(String, UInt8))' => 1] as $type => $array) {
    foreach ([[$throw, 1], ['a', 256], ['a', null], ['a'], ['a', 1, 2], ['a', 'k' => 1], $hole, 'text', 7] as $bad) {
        /* The shape of every tuple is checked before any field is converted. */
        attempt354($client, $type, $array ? [[[$throw, 1]], [$bad]] : [[$throw, 1], $bad]);
        attempt354($client, $type, $array ? [[['a', 1], $bad]] : [['a', 1], $bad]);
    }
}
attempt354($client, 'Array(Tuple(String, UInt8))', [[['a', 1]], 'text']);
attempt354($client, 'Array(Tuple(String, UInt8))', [[['a', 256], [$throw, 1]]]);
attempt354($client, 'Map(String, UInt8)', [[['a', 256]]]);
attempt354($client, 'Map(String, UInt8)', [[['a', 1], ['b']]]);
$client->execute('DROP TABLE test_354');
?>
--EXPECT--
-- memory
Array(Tuple(LowCardinality(String), UInt8)): no copy, 200000 tuples
Array(Tuple(UInt8, Int8, Nullable(UInt8), LowCardinality(String))): no copy, 200000 tuples
Map(LowCardinality(String), UInt8): no copy, 200000 tuples
Tuple(UInt8, Int8, Nullable(UInt8), LowCardinality(String)): no copy, 200000 tuples
-- values
(1,'a') (-2,'b') (3,'4')
(1,'a') (-2,'b') (3,'4')
(NULL,'ab\0') (5,NULL)
('a',NULL) ('b','') ('a','c')
('x',[1,2],('a',{'k':1})) ('y',[],('b',{'p':2,'q':3}))
[('2024-01-02 03:04:05',1.25,true)] [] [('1970-01-01 00:00:00',2,false),('1970-01-01 00:00:01',3,true)]
[('a','x',['b']),('c',NULL,[])] [('d','x',['e','f'])]
[(1,{'a':1}),(2,{})] [(3,{'b':2})]
Map rows must consistently use associative arrays or ordered key/value pairs
[] []
{'a':1,'a':2} {} {'4':3}
{1:NULL,2:'b'} {3:'c'}
{'a':[1],'b':[]} {'a':[2,3]}
[('s',1),('s',1)] [('s',1)]
-- references
('r',1) ('t',2)
[('r',1),('t',2)]
{'r':1,'t':2}
-- nesting: 32 levels of types are allowed
(((((((((((((((((((((((((((((((1)))))))))))))))))))))))))))))))
ClickHouse column nested-type depth exceeds limit
((((((((((((((((((((((((((((((NULL))))))))))))))))))))))))))))))
ClickHouse column nested-type depth exceeds limit
((((((((((((((((((((((((((((([(1)])))))))))))))))))))))))))))))
ClickHouse column nested-type depth exceeds limit
-- __toString() that changes later cells
('object','before')
[('object','a'),('b','before')]
{'object':'a','b':'before'}
[('object',['before'])] [('kept',['kept'])]
NULL
-- errors
from __toString
from __toString
from __toString
value out of range for UInt8
from __toString
null cannot be assigned to non-Nullable column UInt8
Tuple row arity does not match the column type
Tuple row arity does not match the column type
Tuple row arity does not match the column type
Tuple row arity does not match the column type
Tuple row is missing a field value
Tuple row is missing a field value
Tuple row is missing a field value
Tuple row is missing a field value
Tuple row must be a PHP array
Tuple row must be a PHP array
Tuple row must be a PHP array
Tuple row must be a PHP array
from __toString
from __toString
from __toString
value out of range for UInt8
from __toString
null cannot be assigned to non-Nullable column UInt8
Tuple row arity does not match the column type
Tuple row arity does not match the column type
Tuple row arity does not match the column type
Tuple row arity does not match the column type
Tuple row is missing a field value
Tuple row is missing a field value
Tuple row is missing a field value
Tuple row is missing a field value
Tuple row must be a PHP array
Tuple row must be a PHP array
Tuple row must be a PHP array
Tuple row must be a PHP array
The inserted data is not an array type
from __toString
value out of range for UInt8
Map(String, *) row entry must have a string key
