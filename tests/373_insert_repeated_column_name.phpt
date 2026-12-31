--TEST--
insert() with a column name given twice reads each cell by position before its name
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
if (!function_exists("proc_open")) print "skip proc_open unavailable";
?>
--FILE--
<?php
require __DIR__ . "/_paced_mock.inc";
/* A ClickHouse server refuses INSERT INTO t (a, a), but the client can't count
 * on that. This peer accepts it, and each cell reports when it is read. */
class Cell373 {
    static $read = [];
    private $text;
    function __construct(string $text) { $this->text = $text; }
    function __toString(): string { self::$read[] = $this->text; return $this->text; }
}
function insert373(string $label, array $names, array ...$rows): void {
    Cell373::$read = $schema = [];
    foreach ($names as $i => $_) $schema[] = ["c$i", "String", ""];
    foreach ($rows as &$row) foreach ($row as $key => $text) $row[$key] = new Cell373($text);
    unset($row);
    list($result) = paced_run(["first" => bin2hex(wire_data_block($schema, 0))], [], function ($client) use ($names, $rows) {
        return $client->insert("t", $names, $rows);
    });
    $columns = [];
    foreach (array_chunk(Cell373::$read, count($rows)) as $cells) $columns[] = implode(" ", $cells);
    echo "$label: ", $result === true ? implode(" | ", $columns) : $result, "\n";
}

insert373("integer key, then two names", ["a", "a"], ["a" => "a0", 1 => "p0"], ["a" => "a1", "b" => "b1"]);
insert373("two names, then integer key", ["a", "a"], ["a" => "a0", "b" => "b0"], ["a" => "a1", 1 => "p1"]);
insert373("integer key in each row", ["a", "a"], ["a" => "a0", 1 => "p0"], ["a" => "a1", 1 => "p1"]);
insert373("integer key first", ["a", "a"], [1 => "p0", "a" => "a0"], [1 => "p1", "a" => "a1"]);
insert373("integer key of no column", ["a", "a"], ["a" => "a0", 7 => "x0"], ["a" => "a1", 7 => "x1"]);
insert373("two names in each row", ["a", "a"], ["a" => "a0", "b" => "b0"], ["a" => "a1", "b" => "b1"]);
insert373("a third column", ["b", "a", "a"], ["a" => "a0", "b" => "b0", 2 => "p0"], ["a" => "a1", "b" => "b1", 2 => "p1"]);
insert373("lists", ["a", "a"], ["p0", "q0"], ["p1", "q1"]);
insert373("a missing name", ["a", "a"], ["b" => "b0", 1 => "p0"], ["b" => "b1", 1 => "p1"]);
?>
--EXPECT--
integer key, then two names: a0 a1 | p0 a1
two names, then integer key: a0 a1 | a0 p1
integer key in each row: a0 a1 | p0 p1
integer key first: a0 a1 | p0 p1
integer key of no column: a0 a1 | a0 a1
two names in each row: a0 a1 | a0 a1
a third column: b0 b1 | a0 a1 | p0 p1
lists: p0 p1 | q0 q1
a missing name: exception The number of parameters inserted per line is inconsistent
