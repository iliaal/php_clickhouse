--TEST--
Composite insert wire layouts retain children, offsets and null maps across fast and copied paths
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . '/_clickhouse.inc'; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
$c = new ClickHouse(clickhouse_test_config());
$c->setDatabase('default');
$c->execute('DROP TABLE IF EXISTS test_356_layout');
function checkLayout($c, $type, $values, $expected) {
    $c->execute('DROP TABLE IF EXISTS test_356_layout');
    $c->execute("CREATE TABLE test_356_layout (id UInt32, v $type) ENGINE=Memory");
    $rows = [];
    foreach ($values as $i => $v) $rows[] = [$i, $v];
    $c->insert('test_356_layout', ['id', 'v'], $rows);
    $actual = $c->select('SELECT toString(v) FROM test_356_layout ORDER BY id', [], ClickHouse::FETCH_COLUMN);
    if ($actual !== $expected) throw new RuntimeException($type . ': ' . json_encode($actual));
}
$ref = 9;
checkLayout($c, 'Nullable(Int16)', [null, -2, 0], [null, '-2', '0']);
checkLayout($c, 'Array(Nullable(Int16))', [[1, null], [], [-3, 4]], ['[1,NULL]', '[]', '[-3,4]']);
checkLayout($c, 'Array(Nullable(Int16))', [[&$ref, null], [], [0]], ['[9,NULL]', '[]', '[0]']);
checkLayout($c, 'Tuple(Nullable(Int16), String, Array(UInt8))',
    [[null, 'a', [1, 2]], [3, 'b', []]], ["(NULL,'a',[1,2])", "(3,'b',[])"]);
checkLayout($c, 'Tuple(Nullable(Int16), String, Array(UInt8))',
    [[2 => [1], 1 => 'c', 0 => &$ref], [null, 'd', []]], ["(9,'c',[1])", "(NULL,'d',[])"]);
checkLayout($c, 'Array(Tuple(Nullable(Int16), String))',
    [[[null, 'a'], [3, 'b']], [], [[-4, 'c']]], ["[(NULL,'a'),(3,'b')]", '[]', "[(-4,'c')]"]);
checkLayout($c, 'Map(String, Int16)',
    [['x' => -2, 'y' => 5], [], ['z' => 0]], ["{'x':-2,'y':5}", '{}', "{'z':0}"]);
checkLayout($c, 'Map(String, Nullable(Int16))',
    [[['x', null], ['x', 3]], [], [['y', -4]]], ["{'x':NULL,'x':3}", '{}', "{'y':-4}"]);
checkLayout($c, 'Map(UInt8, Nullable(Int16))',
    [[[2, &$ref], [3, null]], [], [[4, 0]]], ['{2:9,3:NULL}', '{}', '{4:0}']);
checkLayout($c, 'Point', [[1.5, -2.5], [0, 3]], ['(1.5,-2.5)', '(0,3)']);
checkLayout($c, 'Ring', [[[1, 2], [3, 4]], [], [[5, 6]]], ['[(1,2),(3,4)]', '[]', '[(5,6)]']);
checkLayout($c, 'Polygon', [[[[1, 2], [3, 4]], []], [], [[[5, 6]]]], ['[[(1,2),(3,4)],[]]', '[]', '[[(5,6)]]']);
checkLayout($c, 'MultiPolygon', [[[[[1, 2]]], []], [], [[[[5, 6]]]]], ['[[[(1,2)]],[]]', '[]', '[[[(5,6)]]]']);
echo "13 composite cases OK\n";

// A partially built second child must not publish a view or poison the next insert.
foreach ([
    ['Tuple(UInt8, Nullable(UInt8))', [1, 256], [1, null]],
    ['Array(Tuple(UInt8, Nullable(UInt8)))', [[1, 256]], [[1, null]]],
    ['Map(String, UInt8)', ['k' => 256], ['k' => 0]],
    ['Polygon', [[[1, 'bad']]], [[[1, 2]]]],
] as [$type, $bad, $good]) {
    $c->execute('DROP TABLE test_356_layout');
    $c->execute("CREATE TABLE test_356_layout (v $type) ENGINE=Memory");
    try {
        $c->insert('test_356_layout', ['v'], [[$bad]]);
        throw new RuntimeException("accepted invalid $type");
    } catch (ClickHouseException $e) {}
    if ((int)$c->select('SELECT count() FROM test_356_layout', [], ClickHouse::FETCH_ONE) !== 0) {
        throw new RuntimeException("partial row $type");
    }
    $c->insert('test_356_layout', ['v'], [[$good]]);
    if ((int)$c->select('SELECT count() FROM test_356_layout', [], ClickHouse::FETCH_ONE) !== 1) {
        throw new RuntimeException("reuse $type");
    }
}
$c->execute('DROP TABLE test_356_layout');
echo "4 failure/reuse cases OK\n";
?>
--EXPECT--
13 composite cases OK
4 failure/reuse cases OK
