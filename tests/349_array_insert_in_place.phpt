--TEST--
Array inserts convert elements from the rows without copying them first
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

class Later349 {
    private $act;
    function __construct(callable $act) { $this->act = $act; }
    function __toString(): string { ($this->act)(); return 'object'; }
}

function table349($client, string $type): void {
    $client->execute('DROP TABLE IF EXISTS test_349');
    $client->execute("CREATE TABLE test_349 (id UInt32, v $type) ENGINE = Memory");
}
function stored349($client): string {
    return json_encode($client->select('SELECT toString(v) AS s FROM test_349 ORDER BY id', [], ClickHouse::FETCH_COLUMN));
}
function attempt349($client, array $rows): void {
    try {
        $client->insert('test_349', ['id', 'v'], $rows);
        echo stored349($client), "\n";
    } catch (ClickHouseException $e) {
        echo $e->getMessage(), "\n";
    }
}

echo "-- same result as rows that hold references\n";
$types = [
    'Int8' => [-128, '7', 127], 'Int16' => [-32768, true, 32767], 'Int32' => [-5, 2.0, 6], 'Int64' => [-9, '10', 11],
    'UInt8' => [0, 1, 255], 'UInt16' => [0, 1, 65535], 'UInt32' => [0, '0x10', 7], 'UInt64' => ['18446744073709551615', 1, 2],
    'Int128' => ['-170141183460469231731687303715884105728', 1, 2], 'UInt128' => ['340282366920938463463374607431768211455', 1, 2],
    'Float32' => [0.5, 1, '-2.25'], 'Float64' => [0.1, 1, '1e10'], 'Bool' => [true, 0, 'true'],
    'Date' => ['2026-01-02', 0, 86400], 'Date32' => ['1950-01-02', 0, 86400],
    "DateTime('UTC')" => ['2026-01-02 03:04:05', 0, 5], "DateTime64(3, 'UTC')" => ['2026-01-02 03:04:05.678', 0, 1.5],
    'UUID' => ['00112233-4455-6677-8899-aabbccddeeff', '00112233445566778899aabbccddeeff', 'ffffffff-ffff-ffff-ffff-ffffffffffff'],
    'IPv4' => ['10.0.0.1', 1, '255.255.255.255'], 'IPv6' => ['::1', 'fe80::2', '::'],
    'Decimal(9,2)' => ['1.25', 2, 3.5], 'Decimal(18,4)' => ['1.25', 2, 3.5], 'Decimal(38,10)' => ['1.25', 2, 3.5],
    'FixedString(4)' => ['ab', 'abcd', ''], 'String' => ['', "a\0b", 12],
    'Nullable(Int32)' => [1, null, 3], 'LowCardinality(String)' => ['a', 'b', 'a'], "Enum8('x' = 1, 'y' = 2)" => ['x', 2, 'y'],
];
$differ = [];
foreach ($types as $type => [$a, $b, $c]) {
    $holes = [$a, $b, $c, $a];
    unset($holes[1]);
    $lists = [[], [$a], [$a, $b, $c], [], ['k' => $c, 9 => $b], $holes, []];
    $plain = $copied = [];
    foreach ($lists as $id => $list) {
        $plain[] = [$id, $list];
        $copy = $list;
        foreach (array_keys($copy) as $key) { $keep[] = &$copy[$key]; }
        $copied[] = [$id, $copy];
        unset($copy);
    }
    table349($client, "Array($type)");
    $client->insert('test_349', ['id', 'v'], $plain);
    $first = stored349($client);
    table349($client, "Array($type)");
    $client->insert('test_349', ['id', 'v'], $copied);
    $counts = $client->select('SELECT length(v) FROM test_349 ORDER BY id', [], ClickHouse::FETCH_COLUMN);
    if ($first !== stored349($client) || $counts !== [0, 1, 3, 0, 2, 3, 0]) $differ[] = $type;
}
echo count($types), ' types, differing: ', json_encode($differ), "\n";

echo "-- nested in a Tuple and in Map pairs\n";
table349($client, 'Tuple(Array(Float64), Array(String))');
attempt349($client, [[1, [[0.5, 1.5], ['a']]], [2, [[], ['b', 'c']]]]);
table349($client, 'Map(String, Array(UInt8))');
attempt349($client, [[1, [['k', [1, 2]], ['l', []]]], [2, [['m', [3]]]]]);
table349($client, 'Array(Tuple(Array(UInt8)))');
attempt349($client, [[1, []], [2, []]]);
/* 32 levels of types are allowed. */
foreach ([30, 31] as $tuples) {
    $value = [1, 2];
    for ($i = 0; $i < $tuples; ++$i) $value = [$value];
    table349($client, str_repeat('Tuple(', $tuples) . 'Array(UInt8)' . str_repeat(')', $tuples));
    attempt349($client, [[1, $value]]);
}

echo "-- __toString() that changes later cells\n";
table349($client, 'Array(String)');
$later = 'before';
attempt349($client, [[1, [new Later349(function () use (&$later) { $later = 'after'; }), &$later]]]);
unset($later);
table349($client, 'Array(String)');
$rows = [];
$rows[] = [1, [new Later349(function () use (&$rows) { $rows[0][1][1] = 'after'; $rows[1] = null; }), 'before']];
$rows[] = [2, ['kept']];
attempt349($client, $rows);
var_dump($rows[1]);

echo "-- errors\n";
table349($client, 'Array(UInt8)');
attempt349($client, [[1, [1, 2]], [2, [3, 256]]]);
attempt349($client, [[1, [1, 2]], [2, 'text']]);
attempt349($client, [[1, [1, 300]], [2, 'text']]);
attempt349($client, [[1, [1, null]]]);
table349($client, 'Array(String)');
attempt349($client, [[1, ['a', ['b']]]]);
attempt349($client, [[1, ['a', new Later349(function () { throw new ClickHouseException('from __toString'); })]]]);
attempt349($client, [[1, ['a']]]);

echo "-- memory\n";
foreach (['Float32' => 0.5, 'String' => 'ab'] as $type => $cell) {
    table349($client, "Array($type)");
    $rows = [];
    for ($id = 0; $id < 500; ++$id) $rows[] = [$id, array_fill(0, 1000, $cell)];
    $before = memory_get_usage();
    $client->insert('test_349', ['id', 'v'], $rows);
    /* A copy of the 500,000 cells would take at least 8 MB on top of the column. */
    $grown = memory_get_peak_usage() - $before;
    echo $type, ': ', $grown < 8000000 ? 'no copy' : "grew by $grown bytes", ', ',
        $client->select('SELECT sum(length(v)) FROM test_349', [], ClickHouse::FETCH_ONE), " cells\n";
}
$client->execute('DROP TABLE test_349');
?>
--EXPECT--
-- same result as rows that hold references
28 types, differing: []
-- nested in a Tuple and in Map pairs
["([0.5,1.5],['a'])","([],['b','c'])"]
["{'k':[1,2],'l':[]}","{'m':[3]}"]
["[]","[]"]
["(((((((((((((((((((((((((((((([1,2]))))))))))))))))))))))))))))))"]
ClickHouse column nested-type depth exceeds limit
-- __toString() that changes later cells
["['object','before']"]
["['object','before']","['kept']"]
NULL
-- errors
value out of range for UInt8
The inserted data is not an array type
The inserted data is not an array type
null cannot be assigned to non-Nullable column UInt8
array cannot be assigned to string column String (scalar or Stringable object required)
from __toString
["['a']"]
-- memory
Float32: no copy, 500000 cells
String: no copy, 500000 cells
