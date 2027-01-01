--TEST--
insert() reads a row that is the live symbol table safely while a __toString() makes it grow
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
require __DIR__ . '/_clickhouse.inc';
clickhouse_skip_if_no_server();
?>
--INI--
auto_globals_jit=1
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';

class Grow372 {
    private $value;
    function __construct($value) { $this->value = $value; }
    function __toString(): string {
        for ($i = 0; $i < 100; ++$i) { $name = "more$i"; global $$name; }
        global $t;
        $t = $this->value;
        return 'object';
    }
}
function insert372(array $columns, array $rows): void {
    $client = new ClickHouse(clickhouse_test_config());
    $client->setDatabase('default');
    $client->execute('DROP TABLE IF EXISTS test_372');
    $client->execute('CREATE TABLE test_372 (' . implode(', ', $columns) . ') ENGINE = Memory');
    $client->insert('test_372', array_keys($columns), $rows);
    $row = $client->select('SELECT s, t FROM test_372')[0];
    /* PHP 8.1 and later pass a copy, so there the row keeps its value. */
    echo $row['s'], ' ', $row['t'] === (PHP_VERSION_ID < 80100 ? 'after' : 'before') ? 'as expected' : $row['t'], "\n";
    $client->execute('DROP TABLE test_372');
}

/* This file has no global variables of its own and no mention of the superglobal
 * outside eval(), so its entry comes last in the table and leaves no hole. */
eval('$_SERVER = []; $s = new Grow372("after"); $t = "before";');
/* The second column is read after the first one's __toString(). */
eval('(function (array $table) {
    unset($GLOBALS["GLOBALS"]);
    foreach ($table as $name => $value) {
        $columns[$name] = $name . (is_array($value) ? " Array(String)" : " String");
    }
    insert372($columns, [$table]);
})($GLOBALS);');
?>
--EXPECT--
object as expected
