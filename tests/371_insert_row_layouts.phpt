--TEST--
insert(), insertAssoc(), write() and external tables convert cells from the rows, whatever the rows' layout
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

class Later371 {
    private $act;
    function __construct(callable $act) { $this->act = $act; }
    function __toString(): string { ($this->act)(); return 'object'; }
}

function table371($client, array $columns): void {
    $client->execute('DROP TABLE IF EXISTS test_371');
    foreach ($columns as $name => $type) $definitions[] = "$name $type";
    $client->execute('CREATE TABLE test_371 (' . implode(', ', $definitions) . ') ENGINE = Memory');
}
/* Inserts the rows both as an INSERT block and as an external table. */
function attempt371($client, array $columns, array $rows): void {
    table371($client, $columns);
    foreach (['insert', 'external'] as $way) {
        try {
            if ($way === 'insert') {
                $client->insert('test_371', array_keys($columns), $rows);
                $result = $client->select('SELECT * FROM test_371');
            } else {
                $result = $client->selectWithExternalData('SELECT * FROM e', [['name' => 'e', 'columns' => $columns, 'rows' => $rows]]);
            }
            $text = [];
            foreach ($result as $row) $text[] = json_encode(array_values($row));
            $output[$way] = implode(' ', $text);
        } catch (Throwable $e) {
            $output[$way] = $e->getMessage();
        }
    }
    echo $output['insert'], $output['insert'] === $output['external'] ? '' : " but external: {$output['external']}", "\n";
}

echo "-- memory\n";
/* Rows of one layout need a pointer each, 1.6 MB here, and a copy of the rows or
 * of a column takes at least 3.2 MB. The rows stay, so that no earlier peak hides one. */
$held = [
    'list' => array_fill(0, 200000, [1]),
    'named' => array_fill(0, 200000, ['n' => 1]),
    'decoded' => json_decode('[' . str_repeat('{"n":1},', 199999) . '{"n":1}]', true),
    'named, then a list' => array_fill(0, 200000, ['n' => 1]),
];
$held['named, then a list'][199999] = [1];
table371($client, ['n' => 'UInt8']);
foreach ($held as $layout => $rows) {
    $before = memory_get_usage();
    $client->insert('test_371', ['n'], $rows);
    $grown[$layout] = memory_get_peak_usage() - $before;
}
$copied = array_pop($grown) > 3000000 || getenv('USE_ZEND_ALLOC') === '0';
foreach ($grown as $layout => $bytes) echo "$layout: ", $bytes < 3000000 ? 'no copy' : "grew by $bytes bytes", "\n";
echo 'named, then a list: ', $copied ? 'copied' : 'no copy', "\n";
echo $client->select('SELECT sum(n) FROM test_371', [], ClickHouse::FETCH_ONE), "\n";
unset($held, $rows);

echo "-- layouts\n";
$types = ['a' => 'Int32', 'b' => 'Nullable(String)', 'c' => 'LowCardinality(String)', 'd' => 'Array(Int8)'];
attempt371($client, $types, [[1, 'x', 'l', [1]], [2, null, 'm', []]]);
attempt371($client, $types, [['a' => 1, 'b' => 'x', 'c' => 'l', 'd' => [1]], ['a' => 2, 'b' => null, 'c' => 'm', 'd' => []]]);
attempt371($client, $types, [['d' => [1], 'c' => 'l', 'a' => 1, 'b' => 'x'], ['d' => [], 'c' => 'm', 'a' => 2, 'b' => null]]);
attempt371($client, $types, [['a' => 1, 'b' => 'x', 'c' => 'l', 'd' => [1]], ['c' => 'm', 'b' => null, 'a' => 2, 'd' => []]]);
attempt371($client, $types, [['a' => 1, 'b' => 'x', 'c' => 'l', 'd' => [1]], [2, null, 'm', []]]);
attempt371($client, $types, [[1, 'x', 'l', [1]], ['a' => 2, 'b' => null, 'c' => 'm', 'd' => []]]);
attempt371($client, $types, json_decode('[{"a":1,"b":"x","c":"l","d":[1]},{"a":2,"b":null,"c":"m","d":[]}]', true));

echo "-- holes and integer keys\n";
$two = ['a' => 'Int32', 'b' => 'Int32'];
$again = ['a' => 1, 'b' => 2];
unset($again['a']);
$again['a'] = 3;
attempt371($client, $two, [['a' => 1, 'b' => 2], $again]);
attempt371($client, $two, [$again, ['b' => 5, 'a' => 4]]);
$short = ['z' => 0, 'a' => 1, 'b' => 2];
unset($short['z']);
attempt371($client, $two, [$short, $short]);
attempt371($client, $two, [['a' => 1, 'b' => 2], [1 => 7, 'a' => 3]]);
attempt371($client, $two, [['a' => 1, 'b' => 2], ['a' => 3, 1 => 7]]);
$short = ['a' => 1, 'b' => 2];
unset($short['a']);
attempt371($client, $two, [['a' => 1, 'b' => 2], $short]);
attempt371($client, $two, [['a' => 1, 'b' => 2], ['a' => 1, 'z' => 2]]);
attempt371($client, $two, [['a' => 1, 'z' => 2], ['a' => 1, 'z' => 2]]);
attempt371($client, $two, [['a' => 1], ['a' => 1]]);
attempt371($client, $two, [[1, 2], [3]]);
$short = [1, 2];
unset($short[0]);
attempt371($client, $two, [[1, 2], $short]);

echo "-- write() and insertAssoc()\n";
table371($client, $two);
$client->insertAssoc('test_371', [['b' => 2, 'a' => 1], ['b' => 4, 'a' => 3], ['a' => 5, 'b' => 6]]);
$client->writeStart('test_371', ['b', 'a']);
$client->write([[8, 7], [10, 9]]);
$client->write([]);
$client->writeEnd();
echo json_encode($client->select('SELECT a, b FROM test_371 ORDER BY a', [], ClickHouse::FETCH_KEY_PAIR)), "\n";
$client->writeStart('test_371', ['a', 'b']);
try {
    $client->write([['a' => 1, 'b' => 2]]);
} catch (ClickHouseException $e) {
    echo $e->getMessage(), "\n";
}

echo "-- __toString() that changes later cells\n";
$columns = ['s' => 'String', 't' => 'String'];
foreach (['list', 'named', 'reference to a row'] as $layout) {
    foreach (['insert', 'external'] as $way) {
        $later = 'before';
        $rows = [];
        $change = new Later371(function () use (&$rows, &$later) {
            $rows[1] = ['changed', 'changed'];
            foreach ($rows[0] as $key => $_) $rows[0][$key] = 'changed';
            $rows[0]['more'] = range(1, 100);
            $later = 'after';
        });
        $rows = [['s' => $change, 't' => 'x'], ['s' => 'y', 't' => 'z']];
        if ($layout === 'list') $rows = array_map('array_values', $rows);
        if ($layout === 'reference to a row') $row = &$rows[1];
        table371($client, $columns);
        if ($way === 'insert') $client->insert('test_371', ['s', 't'], $rows);
        $result = $way === 'insert' ? $client->select('SELECT * FROM test_371')
            : $client->selectWithExternalData('SELECT * FROM e', [['name' => 'e', 'columns' => $columns, 'rows' => $rows]]);
        echo "$layout, $way: ", json_encode($result), " $later\n";
        unset($row);
    }
}
/* A cell that is a reference is read when its column starts. */
foreach (['named', 'list'] as $layout) {
    $later = 'before';
    $change = new Later371(function () use (&$later) { $later = 'after'; });
    $rows = [['s' => $change, 't' => 'x'], ['s' => &$later, 't' => &$later]];
    if ($layout === 'list') $rows = [[$change, 'x'], [&$later, &$later]];
    table371($client, $columns);
    $client->insert('test_371', ['s', 't'], $rows);
    echo "reference to a cell, $layout: ", json_encode($client->select('SELECT * FROM test_371')), "\n";
    unset($later);
}

echo "-- the first column's error comes first\n";
attempt371($client, $two, [['a' => 1, 'b' => 'bad'], ['a' => 'worse', 'b' => 2]]);
attempt371($client, $two, [['a' => 'bad', 'b' => 1], ['a' => 2]]);
$client->execute('DROP TABLE test_371');
?>
--EXPECT--
-- memory
list: no copy
named: no copy
decoded: no copy
named, then a list: copied
800000
-- layouts
[1,"x","l",[1]] [2,null,"m",[]]
[1,"x","l",[1]] [2,null,"m",[]]
[1,"x","l",[1]] [2,null,"m",[]]
[1,"x","l",[1]] [2,null,"m",[]]
[1,"x","l",[1]] [2,null,"m",[]]
[1,"x","l",[1]] [2,null,"m",[]]
[1,"x","l",[1]] [2,null,"m",[]]
-- holes and integer keys
[1,2] [3,2]
[3,2] [4,5]
[1,2] [1,2]
[1,2] [3,7]
[1,2] [3,7]
The number of parameters inserted per line is inconsistent
The number of parameters inserted per line is inconsistent
The number of parameters inserted per line is inconsistent
The number of parameters inserted per line is inconsistent
The number of parameters inserted per line is inconsistent
The number of parameters inserted per line is inconsistent
-- write() and insertAssoc()
{"1":2,"3":4,"5":6,"7":8,"9":10}
The number of parameters inserted per line is inconsistent
-- __toString() that changes later cells
list, insert: [{"s":"object","t":"x"},{"s":"y","t":"z"}] after
list, external: [{"s":"object","t":"x"},{"s":"y","t":"z"}] after
named, insert: [{"s":"object","t":"x"},{"s":"y","t":"z"}] after
named, external: [{"s":"object","t":"x"},{"s":"y","t":"z"}] after
reference to a row, insert: [{"s":"object","t":"x"},{"s":"y","t":"z"}] after
reference to a row, external: [{"s":"object","t":"x"},{"s":"y","t":"z"}] after
reference to a cell, named: [{"s":"object","t":"x"},{"s":"before","t":"after"}]
reference to a cell, list: [{"s":"object","t":"x"},{"s":"before","t":"after"}]
-- the first column's error comes first
invalid integer string for Int32
invalid integer string for Int32
