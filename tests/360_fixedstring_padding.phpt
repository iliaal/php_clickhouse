--TEST--
FixedString padding preserves interior NULs and binary values across widths and containers
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
if (!function_exists("proc_open")) die("skip proc_open unavailable");
?>
--FILE--
<?php
require __DIR__ . '/_wire_mock.inc';

function fixedFixture(bool $binary): array {
    $widths = [1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 128, 129, 257];
    $rows = 258;
    $columns = $empty = [];
    $expected = array_fill(0, $rows, []);
    foreach ($widths as $width) {
        $type = "FixedString($width)";
        $raw = $nulls = $offsets = '';
        for ($i = 0; $i < $rows; $i++) {
            $length = $width - ($i % ($width + 1));
            // Begin/end with nonzero bytes, with interior zero bytes when possible.
            $prefix = $length ? str_repeat("\x80\0", intdiv($length, 2)) . ($length % 2 ? "\xff" : '') : '';
            if ($length) $prefix[$length - 1] = "\xff";
            $cell = str_pad($prefix, $width, "\0");
            $raw .= $cell;
            $null = $i % 11 === 0;
            $nulls .= $null ? "\1" : "\0";
            $offsets .= wire_u64($i + 1);
            $value = $binary ? $cell : $prefix;
            $expected[$i]["s$width"] = $value;
            $expected[$i]["a$width"] = [$null ? null : $value];
        }
        $columns[] = ["s$width", $type, $raw];
        $columns[] = ["a$width", "Array(Nullable($type))", $offsets . $nulls . $raw];
        $empty[] = ["s$width", $type, ''];
        $empty[] = ["a$width", "Array(Nullable($type))", ''];
    }
    return [wire_data_block($empty, 0) . wire_data_block($columns, $rows) . "\x05", $expected];
}

$readers = [
    'select' => function ($c, $f) { return $c->select('SELECT * FROM t', [], $f); },
    'statement' => function ($c, $f) { return $c->selectStatement('SELECT * FROM t', [], '', [], $f)->toArray(); },
    'iterator' => function ($c, $f) { return iterator_to_array($c->selectStream('SELECT * FROM t', [], '', [], $f), false); },
    'callback' => function ($c, $f) {
        $rows = [];
        $c->selectStreamCallback('SELECT * FROM t', function ($r) use (&$rows) { $rows[] = $r; }, [], '', [], $f);
        return $rows;
    },
];
foreach ([false, true] as $binary) {
    [$response, $expected] = fixedFixture($binary);
    $flags = $binary ? ClickHouse::FIXEDSTRING_BINARY : 0;
    foreach ($readers as $name => $read) {
        [$status, $actual] = wire_run(wire_default_hello_hex(), wire_response_file($response),
            function ($c) use ($read, $flags) { return $read($c, $flags); });
        echo $name, $binary ? ' binary: ' : ' trimmed: ',
            $status === 'ok' && $actual === $expected ? 'ok' : 'wrong', "\n";
    }
}
?>
--EXPECT--
select trimmed: ok
statement trimmed: ok
iterator trimmed: ok
callback trimmed: ok
select binary: ok
statement binary: ok
iterator binary: ok
callback binary: ok
