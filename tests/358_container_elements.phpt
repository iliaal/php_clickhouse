--TEST--
Array and Map elements match the same values read as cells
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . '/_clickhouse.inc'; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
$c = new ClickHouse(clickhouse_test_config());

function same358(string $label, $actual, $expected) {
    if (serialize($actual) !== serialize($expected)) {
        echo $label, " differs\n";
        var_dump($actual, $expected);
    }
}

// Each list has nine values, so its array outgrows the smallest PHP table.
$lists = [
    'Int8' => '-128,-1,0,1,127,2,3,4,5',
    'UInt8' => '0,1,127,128,255,2,3,4,5',
    'Bool' => 'true,false,true,true,false,false,true,false,true',
    'Int16' => '-32768,-1,0,1,32767,2,3,4,5',
    'UInt16' => '0,1,32767,32768,65535,2,3,4,5',
    'Int32' => '-2147483648,-1,0,1,2147483647,2,3,4,5',
    'UInt32' => '0,1,2147483647,2147483648,4294967295,2,3,4,5',
    'Int64' => "'-9223372036854775808',-1,0,1,'9223372036854775807',2,3,4,5",
    'UInt64' => "0,1,'9223372036854775807','9223372036854775808','18446744073709551615',2,3,4,5",
    'Float32' => "0.1,'-0','inf',1.5,-2.5,2,3,4,5",
    'Float64' => "0.1,'-0','-inf',1e300,5e-324,2,3,4,5",
    'String' => "'','a','a\\0b','longer than one short word','0','7','-7','x','y'",
    'DateTime' => '0,1,86400,2147483647,2147483648,4294967295,3,4,5',
    // These have no direct reader.
    'Date' => '0,1,2,3,4,5,6,7,65535',
    'FixedString(3)' => "'','a','ab','abc','0','7','x','y','z'",
    'Decimal(9, 2)' => '0,1.25,-1.25,3,4,5,6,7,8',
    'UUID' => implode(',', array_map(function ($i) { return "'00000000-0000-0000-0000-00000000000$i'"; }, range(1, 9))),
];
$flagSets = [0, ClickHouse::DATE_AS_STRINGS, ClickHouse::MAP_AS_PAIRS];
$types = 0;
foreach ($lists as $type => $list) {
    $literals = str_getcsv($list, ',', "'", '');
    foreach ([$type, "Nullable($type)", "SimpleAggregateFunction(any, $type)"] as $full) {
        $casts = [];
        foreach ($literals as $i => $literal) {
            $value = $type === 'DateTime' || $type === 'Date' ? $literal : "'$literal'";
            $casts[] = $full[0] === 'N' && $i % 4 === 2 ? "CAST(NULL, '$full')" : "CAST($value, '$full')";
        }
        foreach ($flagSets as $flags) {
            $cells = [];
            foreach ($casts as $i => $cast) $cells[] = "$cast AS c$i";
            $cells = array_values($c->select('SELECT ' . implode(', ', $cells), [], $flags)[0]);
            // Four rows, so later arrays start inside the shared element column.
            $rows = $c->select("SELECT arraySlice(v, 1, n) AS a, arraySlice(v, n + 1) AS b, [a, b] AS nested,
                    arrayMap(x -> tuple(x), a) AS tuples
                FROM (SELECT CAST([" . implode(', ', $casts) . "], 'Array($full)') AS v, arrayJoin([0, 1, 8, 9]) AS n) ORDER BY n",
                [], $flags);
            foreach ([0, 1, 8, 9] as $row => $n) {
                $a = array_slice($cells, 0, $n);
                $b = array_slice($cells, $n);
                same358("Array($full) $n/$flags", $rows[$row], ['a' => $a, 'b' => $b, 'nested' => [$a, $b],
                    'tuples' => array_map(function ($x) { return [$x]; }, $a)]);
            }
            if ($flags !== ClickHouse::MAP_AS_PAIRS) continue;
            $pairs = [];
            foreach ($cells as $i => $cell) $pairs[] = [$i, $cell];
            $map = $c->select("SELECT mapFromArrays(CAST(range(9), 'Array(UInt8)'), CAST([" . implode(', ', $casts) . "], 'Array($full)')) AS m",
                [], $flags);
            same358("Map(UInt8, $full)", $map, [['m' => $pairs]]);
        }
        $types++;
    }
}
echo "$types element types\n";

// Maps as PHP arrays: integer-like String keys become PHP integers.
same358('string map', $c->select("SELECT map('7', 'a', 'k', '', '', 'c') AS m, map('x', toUInt64('18446744073709551615'), 'y', 0) AS n
    FROM numbers(2)"), array_fill(0, 2, ['m' => [7 => 'a', 'k' => '', '' => 'c'], 'n' => ['x' => '18446744073709551615', 'y' => 0]]));
same358('integer map', $c->select("SELECT map(toInt64(-1), 1.5, toInt64(3), 2.) AS m"), [['m' => [-1 => 1.5, 3 => 2.0]]]);

// An empty nullable LowCardinality string reads as NULL inside an array.
same358('low cardinality', $c->select("SELECT CAST(['', 'a', NULL], 'Array(LowCardinality(Nullable(String)))') AS a"), [['a' => [null, 'a', null]]]);

// Arrays take further elements like any PHP list.
$list = $c->select('SELECT range(8)', [], ClickHouse::FETCH_ONE);
$list[] = 'next';
same358('append', $list, [0, 1, 2, 3, 4, 5, 6, 7, 'next']);

// An element that fails releases the ones read before it.
foreach (["[map('a', 1), map('b', 1, 'b', 2)]", "[map('a', 'x'), map('b', 'y', 'b', 'z')]"] as $duplicate) {
    try {
        $c->select("SELECT $duplicate");
        echo "duplicate key accepted\n";
    } catch (ClickHouseException $e) {
        echo substr($e->getMessage(), 0, 44), "\n";
    }
}

// The nesting limit stays 32 levels, and Nullable is one of them.
foreach ([['1', 31], ["'x'", 31], ['toNullable(1)', 30], ['toDate(1)', 31], ["map('k', 1)", 30]] as [$leaf, $deepest]) {
    foreach ([$deepest, $deepest + 1] as $levels) {
        try {
            $value = $c->select('SELECT ' . str_repeat('[', $levels) . $leaf . str_repeat(']', $levels), [],
                ClickHouse::FETCH_ONE | ClickHouse::MAP_AS_PAIRS);
            for ($depth = 0; is_array($value) && $value !== [['k', 1]]; $depth++) $value = $value[0];
            echo "$leaf at $levels: read $depth levels\n";
        } catch (ClickHouseException $e) {
            echo "$leaf at $levels: ", $e->getMessage(), "\n";
        }
    }
}

// Empty arrays allocate no element table.
$used = [];
foreach (['emptyArrayString()', "['a']"] as $expression) {
    $before = memory_get_usage();
    $kept[] = $c->select("SELECT $expression FROM numbers(10000)", [], ClickHouse::FETCH_COLUMN);
    $used[] = memory_get_usage() - $before;
}
var_dump($used[0] * 2 <= $used[1]);
?>
--EXPECT--
51 element types
Map decoding would collapse two entries onto
Map decoding would collapse two entries onto
1 at 31: read 31 levels
1 at 32: ClickHouse column nested-type depth exceeds limit
'x' at 31: read 31 levels
'x' at 32: ClickHouse column nested-type depth exceeds limit
toNullable(1) at 30: read 30 levels
toNullable(1) at 31: ClickHouse column nested-type depth exceeds limit
toDate(1) at 31: read 31 levels
toDate(1) at 32: ClickHouse column nested-type depth exceeds limit
map('k', 1) at 30: read 30 levels
map('k', 1) at 31: ClickHouse column nested-type depth exceeds limit
bool(true)
