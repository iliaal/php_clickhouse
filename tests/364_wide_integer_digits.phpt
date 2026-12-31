--TEST--
Int128, UInt128 and Decimal(38, S) values keep every digit at each length
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . '/_clickhouse.inc'; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
$c = new ClickHouse(clickhouse_test_config());

function check364(ClickHouse $c, string $type, array $texts) {
    $rows = $c->select("SELECT arrayJoin(CAST(['" . implode("','", $texts) . "'], 'Array($type)')) AS v");
    $bad = 0;
    foreach ($texts as $i => $text) {
        if ($rows[$i]['v'] === $text) continue;
        if ($bad++ < 3) echo "$type: expected $text, got {$rows[$i]['v']}\n";
    }
    echo $type, ': ', count($rows), ' values, ', $bad, " wrong\n";
}

// Zeros and nines around each power of ten, with zeros inside, up to 38 digits.
$digits = ['0'];
for ($n = 1; $n <= 38; $n++) {
    $digits[] = '1' . str_repeat('0', $n - 1);
    $digits[] = str_repeat('9', $n);
    $digits[] = substr('12345678901234567890123456789012345678', 0, $n);
    if ($n > 1) $digits[] = '4' . str_repeat('0', $n - 2) . '7';
}
$edges = [
    '18446744073709551615',                    // 2^64 - 1
    '18446744073709551616',                    // 2^64
    '18446744073709551616000000000',           // 2^64 * 10^9
    '170141183460469231731687303715884105727', // 2^127 - 1
];
$unsigned = array_merge($digits, $edges, [
    '170141183460469231731687303715884105728', // 2^127
    '340282366920938463463374607431768211455', // 2^128 - 1
]);
$signed = array_merge($digits, $edges);
foreach (array_merge(array_slice($digits, 1), $edges) as $text) $signed[] = "-$text";
$signed[] = '-170141183460469231731687303715884105728';

check364($c, 'UInt128', $unsigned);
check364($c, 'Int128', $signed);
foreach ([0, 1, 18, 38] as $scale) {
    $decimals = [];
    foreach ($digits as $text) {
        $text = str_pad($text, $scale + 1, '0', STR_PAD_LEFT);
        if ($scale) $text = substr($text, 0, -$scale) . '.' . substr($text, -$scale);
        $decimals[] = $text;
        if (trim($text, '0.') !== '') $decimals[] = "-$text";
    }
    check364($c, "Decimal(38, $scale)", $decimals);
}
?>
--EXPECT--
UInt128: 158 values, 0 wrong
Int128: 312 values, 0 wrong
Decimal(38, 0): 303 values, 0 wrong
Decimal(38, 1): 303 values, 0 wrong
Decimal(38, 18): 303 values, 0 wrong
Decimal(38, 38): 303 values, 0 wrong
