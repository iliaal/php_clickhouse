--TEST--
Time and Time64 string formatting preserves sign, precision and hour-width boundaries
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php if (!function_exists('proc_open')) die('skip proc_open unavailable'); ?>
--FILE--
<?php
require __DIR__ . '/_wire_mock.inc';
// Explicit little-endian bytes also cover values outside a 32-bit PHP integer.
$types = [
    'Time' => [
        '00000000' => '00:00:00',
        '01000000' => '00:00:01',
        'ffffffff' => '-00:00:01',
        '3b000000' => '00:00:59',
        'c5ffffff' => '-00:00:59',
        '3f7e0500' => '99:59:59',
        '407e0500' => '100:00:00',
        'c081faff' => '-100:00:00',
        '7fee3600' => '999:59:59',
        '8111c9ff' => '-999:59:59',
        '80ee3600' => '1000:00:00',
        '8011c9ff' => '-1000:00:00',
        'ffffff7f' => '596523:14:07',
        '00000080' => '-596523:14:08',
    ],
    'Time64(0)' => [
        '0000000000000000' => '00:00:00',
        '0100000000000000' => '00:00:01',
        'ffffffffffffffff' => '-00:00:01',
        '3b00000000000000' => '00:00:59',
        'c5ffffffffffffff' => '-00:00:59',
        '3f7e050000000000' => '99:59:59',
        '407e050000000000' => '100:00:00',
        'c081faffffffffff' => '-100:00:00',
        '7fee360000000000' => '999:59:59',
        '8111c9ffffffffff' => '-999:59:59',
        '80ee360000000000' => '1000:00:00',
        '8011c9ffffffffff' => '-1000:00:00',
        'ffffffffffffff7f' => '2562047788015215:30:07',
        '0000000000000080' => '-2562047788015215:30:08',
    ],
    'Time64(3)' => [
        '0000000000000000' => '00:00:00.000',
        '0100000000000000' => '00:00:00.001',
        'ffffffffffffffff' => '-00:00:00.001',
        '6ce8000000000000' => '00:00:59.500',
        '9417ffffffffffff' => '-00:00:59.500',
        'ff29751500000000' => '99:59:59.999',
        '002a751500000000' => '100:00:00.000',
        '00d68aeaffffffff' => '-100:00:00.000',
        'ffa393d600000000' => '999:59:59.999',
        '015c6c29ffffffff' => '-999:59:59.999',
        '00a493d600000000' => '1000:00:00.000',
        '005c6c29ffffffff' => '-1000:00:00.000',
        'ffffffffffffff7f' => '2562047788015:12:55.807',
        '0000000000000080' => '-2562047788015:12:55.808',
    ],
    'Time64(6)' => [
        '0000000000000000' => '00:00:00.000000',
        '0100000000000000' => '00:00:00.000001',
        'ffffffffffffffff' => '-00:00:00.000001',
        'e0e58b0300000000' => '00:00:59.500000',
        '201a74fcffffffff' => '-00:00:59.500000',
        'ff0facd153000000' => '99:59:59.999999',
        '0010acd153000000' => '100:00:00.000000',
        '00f0532eacffffff' => '-100:00:00.000000',
        'ff9fb83046030000' => '999:59:59.999999',
        '016047cfb9fcffff' => '-999:59:59.999999',
        '00a0b83046030000' => '1000:00:00.000000',
        '006047cfb9fcffff' => '-1000:00:00.000000',
        'ffffffffffffff7f' => '2562047788:00:54.775807',
        '0000000000000080' => '-2562047788:00:54.775808',
    ],
    'Time64(9)' => [
        '0000000000000000' => '00:00:00.000000000',
        '0100000000000000' => '00:00:00.000000001',
        'ffffffffffffffff' => '-00:00:00.000000001',
        '00f379da0d000000' => '00:00:59.500000000',
        '000d8625f2ffffff' => '-00:00:59.500000000',
        'ff7f1e086b470100' => '99:59:59.999999999',
        '00801e086b470100' => '100:00:00.000000000',
        '0080e1f794b8feff' => '-100:00:00.000000000',
        'ffff30512eca0c00' => '999:59:59.999999999',
        '0100cfaed135f3ff' => '-999:59:59.999999999',
        '000031512eca0c00' => '1000:00:00.000000000',
        '0000cfaed135f3ff' => '-1000:00:00.000000000',
        'ffffffffffffff7f' => '2562047:47:16.854775807',
        '0000000000000080' => '-2562047:47:16.854775808',
    ],
];
$columns = $scalar = $want = $wantScalar = [];
$count = count(reset($types));
foreach ($types as $type => $cells) {
    $bytes = implode('', array_map('hex2bin', array_keys($cells)));
    $columns[] = $scalar[] = [$type, $type, $bytes];
    $nulls = $offsets = '';
    $offsets = wire_u64(...range(1, $count));
    foreach (array_values($cells) as $i => $text) {
        $nulls .= $i === 1 ? "\1" : "\0";
        $wantScalar[$i][$type] = $want[$i][$type] = $text;
        $want[$i]["n$type"] = $i === 1 ? null : $text;
        $want[$i]["a$type"] = [[$text]];
        $want[$i]["m$type"] = [[7, $text]];
        $want[$i]["k$type"] = [[$text, 7]];
    }
    $columns[] = ["n$type", "Nullable($type)", $nulls . $bytes];
    $columns[] = ["a$type", "Array(Tuple($type))", $offsets . $bytes];
    $columns[] = ["m$type", "Map(UInt8, $type)", $offsets . str_repeat("\7", $count) . $bytes];
    $columns[] = ["k$type", "Map($type, UInt8)", $offsets . $bytes . str_repeat("\7", $count)];
}
$flags = ClickHouse::DATE_AS_STRINGS | ClickHouse::MAP_AS_PAIRS;
$readers = [
    'select' => function ($c) use ($flags) { return $c->select('SELECT 1', [], $flags); },
    'statement' => function ($c) use ($flags) { return $c->selectStatement('SELECT 1', [], '', [], $flags)->toArray(); },
    'iterator' => function ($c) use ($flags) { return iterator_to_array($c->selectStream('SELECT 1', [], '', [], $flags)); },
    'callback' => function ($c) use ($flags) {
        $rows = [];
        $c->selectStreamCallback('SELECT 1', function ($row) use (&$rows) { $rows[] = $row; }, [], '', [], $flags);
        return $rows;
    },
];
foreach ($readers as $name => $op) {
    [$status, $rows] = wire_run(wire_default_hello_hex(), wire_response_file(wire_select_response($columns, $count)), $op);
    echo "$name: ", ($status === 'ok' && $rows === $want) ? 'ok' : 'mismatch', "\n";
}
[$status, $lines] = wire_run(wire_default_hello_hex(), wire_response_file(wire_select_response($scalar, $count)), function ($c) {
    $fp = fopen('php://memory', 'w+');
    $c->selectToStream('SELECT 1', [], $fp, 'TSV');
    rewind($fp);
    return stream_get_contents($fp);
});
$expected = '';
foreach ($wantScalar as $row) $expected .= implode("\t", $row) . "\n";
echo 'TSV: ', ($status === 'ok' && $lines === $expected) ? 'ok' : 'mismatch', "\n";
?>
--EXPECT--
select: ok
statement: ok
iterator: ok
callback: ok
TSV: ok
