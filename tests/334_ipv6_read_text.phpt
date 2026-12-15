--TEST--
IPv6 reads print glibc inet_ntop() text for zero runs, run ties and embedded IPv4
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
if (!function_exists("proc_open")) print "skip proc_open unavailable";
?>
--FILE--
<?php
require __DIR__ . "/_wire_mock.inc";

/* Group lists and the text glibc inet_ntop(AF_INET6) gives for them. */
$cases = [
    [[0, 0, 0, 0, 0, 0, 0, 0], "::"],
    [[0, 0, 0, 0, 0, 0, 0, 1], "::1"],
    [[0, 0, 0, 0, 0, 0, 0, 2], "::2"],
    [[0, 0, 0, 0, 0, 0, 0x102, 0x304], "::1.2.3.4"],
    [[0, 0, 0, 0, 0, 0xffff, 0x102, 0x304], "::ffff:1.2.3.4"],
    [[0, 0, 0, 0, 0, 0xffff, 0, 0], "::ffff:0.0.0.0"],
    [[0, 0, 0, 0, 0, 0xffff, 0xffff, 0xffff], "::ffff:255.255.255.255"],
    [[0, 0, 0, 0, 0, 0xffff, 0x0a63, 0x6409], "::ffff:10.99.100.9"],
    [[0, 0, 0, 0, 0, 0xfffe, 0x102, 0x304], "::fffe:102:304"],
    [[0, 0, 0, 0, 0xffff, 0, 0x102, 0x304], "::ffff:0:102:304"],
    [[1, 0, 0, 0, 0, 0, 0, 0], "1::"],
    [[1, 0, 0, 2, 0, 0, 3, 4], "1::2:0:0:3:4"],
    [[1, 0, 0, 2, 0, 0, 0, 3], "1:0:0:2::3"],
    [[1, 2, 0, 0, 3, 4, 5, 6], "1:2::3:4:5:6"],
    [[1, 0, 2, 3, 4, 5, 6, 7], "1:0:2:3:4:5:6:7"],
    [[1, 0xf, 0x10, 0xff, 0x100, 0xfff, 0x1000, 0xffff], "1:f:10:ff:100:fff:1000:ffff"],
    [[0x2001, 0xdb8, 0, 0, 0, 0, 0, 1], "2001:db8::1"],
    [[0xfe80, 0, 0, 0, 0, 0, 1, 2], "fe80::1:2"],
];
$column = "";
foreach ($cases as $case) $column .= pack("n*", ...$case[0]);
$response = bin2hex(wire_select_response([
    ["ip", "IPv6", $column],
    ["ips", "Array(IPv6)", wire_u64(...range(1, count($cases))) . $column],
], count($cases)));

$r = wire_run(wire_default_hello_hex(), $response, wire_select_op());
echo $r[0], isset($r[2]) ? " " . $r[2] : "", "\n";
$bad = 0;
foreach ($cases as $i => $case) {
    $row = $r[1][$i];
    if ($row["ip"] !== $case[1] || $row["ips"] !== [$case[1]]) {
        ++$bad;
        echo "row $i: ", json_encode($row["ip"]), " expected ", json_encode($case[1]), "\n";
    }
}
echo "mismatches: $bad of ", count($cases), "\n";

$mock = wire_mock_start(wire_default_hello_hex(),
    bin2hex(wire_select_response([["ip", "IPv6", $column]], count($cases))));
$client = new ClickHouse(wire_mock_config($mock[2]));
$stream = fopen("php://memory", "w+");
$client->selectToStream("SELECT * FROM t", [], $stream);
rewind($stream);
$lines = explode("\n", rtrim(stream_get_contents($stream), "\n"));
unset($client);
echo wire_mock_stop($mock) === "" ? "stream ok" : "stream mock failed", "\n";
var_dump($lines === array_column($cases, 1));
?>
--EXPECT--
ok
mismatches: 0 of 18
stream ok
bool(true)
