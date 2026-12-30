--TEST--
Raw and formatted temporal cells match across array, nullable, tuple, and map-pair readers
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php if (!function_exists('proc_open')) die('skip proc_open unavailable'); ?>
--FILE--
<?php
require __DIR__ . '/_wire_mock.inc';
$types = [
    'Date' => ["\0\0\1\0\2\0", [0,86400,172800], ['1970-01-01','1970-01-02','1970-01-03']],
    'Date32' => ["\xff\xff\xff\xff\0\0\0\0\1\0\0\0", [-86400,0,86400], ['1969-12-31','1970-01-01','1970-01-02']],
    'Time' => ["\xff\xff\xff\xff\0\0\0\0\1\0\0\0", [-1,0,1], ['-00:00:01','00:00:00','00:00:01']],
    'DateTime64(9)' => [str_repeat("\xff",8).wire_u64(0,1), [-1,0,1], ['1969-12-31 23:59:59.999999999','1970-01-01 00:00:00.000000000','1970-01-01 00:00:00.000000001']],
    'DateTime64(0)' => [str_repeat("\xff",8).wire_u64(0,1), [-1,0,1], ['1969-12-31 23:59:59','1970-01-01 00:00:00','1970-01-01 00:00:01']],
    'Time64(9)' => [str_repeat("\xff",8).wire_u64(0,1), [-1,0,1], ['-00:00:00.000000001','00:00:00.000000000','00:00:00.000000001']],
    'Time64(3)' => [str_repeat("\xff",8).wire_u64(0,1), [-1,0,1], ['-00:00:00.001','00:00:00.000','00:00:00.001']],
];
foreach ($types as $type => [$bytes,$raw,$formatted]) {
    // Empty first row, two elements in the second, one in the third.
    $offsets = wire_u64(0,2,3);
    $nulls = "\0\1\0";
    $columns = [
        ['a',"Array($type)",$offsets.$bytes],
        ['n',"Array(Nullable($type))",$offsets.$nulls.$bytes],
        ['t',"Array(Tuple($type))",$offsets.$bytes],
        ['m',"Map(UInt8, $type)",$offsets."\0\1\2".$bytes],
        ['k',"Map($type, UInt8)",$offsets.$bytes."\0\1\2"],
        ['s',"Array(SimpleAggregateFunction(any, $type))",$offsets.$bytes],
    ];
    foreach ([0 => $raw, ClickHouse::DATE_AS_STRINGS => $formatted] as $flags => $v) {
        $want = [
            ['a'=>[],'n'=>[],'t'=>[],'m'=>[],'k'=>[],'s'=>[]],
            ['a'=>[$v[0],$v[1]],'n'=>[$v[0],null],'t'=>[[$v[0]],[$v[1]]],'m'=>[[0,$v[0]],[1,$v[1]]],'k'=>[[$v[0],0],[$v[1],1]],'s'=>[$v[0],$v[1]]],
            ['a'=>[$v[2]],'n'=>[$v[2]],'t'=>[[$v[2]]],'m'=>[[2,$v[2]]],'k'=>[[$v[2],2]],'s'=>[$v[2]]],
        ];
        [$status,$rows] = wire_run(wire_default_hello_hex(), wire_response_file(wire_select_response($columns,3)),
            function ($c) use ($flags) { return $c->select('SELECT 1', [], $flags | ClickHouse::MAP_AS_PAIRS); });
        if ($status !== 'ok' || serialize($rows) !== serialize($want)) {
            echo "$type/$flags mismatch\n";
            var_dump($status,$rows,$want);
        }
    }
}
// No invalid precision is allowed to reach the planned reader.
foreach (['DateTime64(10)', 'Nullable(Time64(10))', 'Array(DateTime64(10))', 'Array(Nullable(Time64(10)))'] as $type) {
    [$status,$message] = wire_run(wire_default_hello_hex(), wire_response_file(wire_select_response([['bad',$type,'']],0)),
        function ($c) { return $c->select('SELECT 1'); });
    if ($status !== 'exception' || $message !== 'unsupported column type: ' . $type) {
        echo "invalid precision mismatch $type\n";
        var_dump($status,$message);
    }
}
echo "temporal containers matched\n";
?>
--EXPECT--
temporal containers matched
