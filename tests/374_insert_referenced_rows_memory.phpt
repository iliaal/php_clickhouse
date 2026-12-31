--TEST--
Rows that are PHP references take no more memory to insert when they share one layout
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
$client->execute('DROP TABLE IF EXISTS test_374');
$client->execute('CREATE TABLE test_374 (n UInt8, a Array(UInt8)) ENGINE = Null');

function referenced374(array $rows): array {
    foreach ($rows as &$row) $row['n'] = 2;
    return $rows;
}
$rows = referenced374(array_fill(0, 100000, ['n' => 1, 'a' => [1]]));
/* The last row's layout sends all rows through a copy of each column. */
$mixed = array_fill(0, 99999, ['n' => 1, 'a' => [1]]);
$mixed[] = ['a' => [1], 'n' => 1];
$mixed = referenced374($mixed);
/* The Array column is copied in both cases, so a list of the rows on top of
 * their own copy would raise the peak by 0.8 MB. */
$ways = [
    'insert' => function (array $rows) use ($client) { $client->insert('test_374', ['n', 'a'], $rows); },
    'external' => function (array $rows) use ($client) {
        $client->selectWithExternalData('SELECT count() FROM e',
            [['name' => 'e', 'columns' => ['n' => 'UInt8', 'a' => 'Array(UInt8)'], 'rows' => $rows]]);
    },
];
foreach ($ways as $way => $run) {
    if (function_exists('memory_reset_peak_usage')) memory_reset_peak_usage();
    $run($mixed);
    $peak = memory_get_peak_usage();
    $run($rows);
    $more = memory_get_peak_usage() - $peak;
    echo "$way: ", $more < 100000 ? 'no more memory' : "$more bytes more", "\n";
}
$client->execute('DROP TABLE test_374');
?>
--EXPECT--
insert: no more memory
external: no more memory
