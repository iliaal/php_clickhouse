--TEST--
insert() keeps the rows it was given when the list of rows is the live symbol table
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
require __DIR__ . '/_clickhouse.inc';
clickhouse_skip_if_no_server();
?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';

class Replace373 {
    function __toString(): string {
        global $t;
        $t = ['changed', 'changed'];
        /* Takes the memory of a row that was freed too early. */
        for ($i = 0; $i < 10; ++$i) $reused[] = [str_repeat('n', 3), $i];
        return 'object';
    }
}

function insert373(array $rows): void {
    unset($GLOBALS['GLOBALS']);
    $client = new ClickHouse(clickhouse_test_config());
    $client->setDatabase('default');
    $client->execute('DROP TABLE IF EXISTS test_373');
    $client->execute('CREATE TABLE test_373 (s String, t String) ENGINE = Memory');
    $client->insert('test_373', ['s', 't'], $rows);
    echo json_encode($client->select('SELECT * FROM test_373')), "\n";
    $client->execute('DROP TABLE test_373');
}

/* Leaves two rows in the symbol table, which PHP before 8.1 passes itself. */
(function () {
    foreach (array_keys($GLOBALS) as $name) if ($name !== 'GLOBALS') unset($GLOBALS[$name]);
    $GLOBALS['s'] = [new Replace373(), 'x'];
    $GLOBALS['t'] = [str_repeat('y', 3), 'z'];
    insert373($GLOBALS);
})();
?>
--EXPECT--
[{"s":"object","t":"x"},{"s":"yyy","t":"z"}]
