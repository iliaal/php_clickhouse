--TEST--
Decimal, 128-bit integer and UUID text inserts store exact values and refuse malformed text
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . '/_clickhouse.inc'; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
$client = new ClickHouse(clickhouse_test_config());
$failed = 0;

function stored(ClickHouse $client, string $type, array $cells): array
{
    $client->execute('DROP TABLE IF EXISTS test_361');
    $client->execute("CREATE TABLE test_361 (id UInt32, v $type) ENGINE = Memory");
    $rows = [];
    foreach ($cells as $id => $cell) $rows[] = [$id, $cell];
    $client->insert('test_361', ['id', 'v'], $rows);
    return $client->select('SELECT toString(v) FROM test_361 ORDER BY id', [], ClickHouse::FETCH_COLUMN);
}

function same(string $name, array $got, array $want): void
{
    global $failed;
    foreach ($want as $i => $text) {
        if (($got[$i] ?? null) === $text) continue;
        $failed++;
        echo "FAIL $name row $i: got ", var_export($got[$i] ?? null, true), ", want $text\n";
    }
}

function refused(ClickHouse $client, string $type, string $cell, string $message): void
{
    global $failed;
    try {
        $client->selectWithExternalData('SELECT 1', [['name' => 't', 'columns' => ['v' => $type], 'rows' => [[$cell]]]]);
        $got = 'stored';
    } catch (ClickHouseException $e) {
        $got = $e->getMessage();
    }
    if ($got === $message) return;
    $failed++;
    echo "FAIL $type ", json_encode($cell, JSON_INVALID_UTF8_SUBSTITUTE), ": $got\n";
}

/* Around 2^64 / 10, 2^64, ten times 2^64, 2^96 and 2^127, where the sum moves to the high half. */
$integers = ['0', '9', '10', '1844674407370955160', '1844674407370955161', '1844674407370955162',
    '18446744073709551609', '18446744073709551610', '18446744073709551615', '18446744073709551616', '18446744073709551619',
    '18446744073709551620', '184467440737095516160', '184467440737095516169', '79228162514264337593543950335',
    '79228162514264337593543950336', '99999999999999999999999999999999999999'];
$wide = ['170141183460469231731687303715884105727'];
$widest = ['340282366920938463463374607431768211449', '340282366920938463463374607431768211455'];
same('UInt128', stored($client, 'UInt128', [...$integers, ...$wide, ...$widest, '000' . $integers[10]]),
    [...$integers, ...$wide, ...$widest, $integers[10]]);
$negative = array_map(static fn ($n) => "-$n", array_slice($integers, 1));
$negative[] = '-170141183460469231731687303715884105728';
same('Int128', stored($client, 'Int128', [...$integers, ...$wide, ...$negative]), [...$integers, ...$wide, ...$negative]);
same('Decimal(38,0)', stored($client, 'Decimal(38,0)', [...$integers, ...array_slice($negative, 0, -1)]),
    [...$integers, ...array_slice($negative, 0, -1)]);

$decimals = ['19.99', '-19.99', '0.000000000000000001', '-0.000000000000000001', '18.446744073709551615', '18.446744073709551616',
    '18.446744073709551619', '184467440737095516.16', '99999999999999999999.999999999999999999', '-99999999999999999999.999999999999999999'];
same('Decimal(38,18)', stored($client, 'Decimal(38,18)', [...$decimals, '007.50', 5]), [...$decimals, '7.5', '5']);
same('Decimal(18,4)', stored($client, 'Decimal(18,4)', ['99999999999999.9999', '-99999999999999.9999', '.5', '5.', 12]),
    ['99999999999999.9999', '-99999999999999.9999', '0.5', '5', '12']);
same('Decimal(9,2)', stored($client, 'Decimal(9,2)', ['9999999.99', '-9999999.99', '0.01']), ['9999999.99', '-9999999.99', '0.01']);

$uuid = '01234567-89ab-cdef-fedc-ba9876543210';
$ones = 'ffffffff-ffff-ffff-ffff-ffffffffffff';
$plain = str_replace('-', '', $uuid);
same('UUID', stored($client, 'UUID', [$uuid, strtoupper($uuid), $plain, strtoupper($plain), $ones]), [$uuid, $uuid, $uuid, $uuid, $ones]);

foreach ([$uuid, $plain] as $text) {
    for ($i = 0; $i < strlen($text); $i++) {
        /* The bytes on both sides of 0-9, A-F and a-f, a dash, NUL, 0xFF and "0" with its top bit set. */
        foreach (["/", ":", "@", "G", "`", "g", "-", "\0", "\xff", "\xb0"] as $byte) {
            if ($text[$i] === $byte) continue;
            $cell = $text;
            $cell[$i] = $byte;
            refused($client, 'UUID', $cell, 'UUID format error');
        }
    }
    refused($client, 'UUID', substr($text, 0, -1), 'UUID format error');
    refused($client, 'UUID', $text . '0', 'UUID format error');
}
refused($client, 'UUID', '', 'UUID format error');

foreach (['340282366920938463463374607431768211456', '340282366920938463463374607431768211459', '340282366920938463463374607431768211460',
    '999999999999999999999999999999999999999'] as $text) {
    refused($client, 'UInt128', $text, 'UInt128 string overflows the 128-bit range');
}
refused($client, 'Int128', '170141183460469231731687303715884105728', 'Int128 string exceeds 2^127-1');
refused($client, 'Int128', '-170141183460469231731687303715884105729', 'Int128 string is below -2^127');

$client->execute('DROP TABLE IF EXISTS test_361');
echo $failed ? "$failed failed\n" : "OK\n";
?>
--EXPECT--
OK
