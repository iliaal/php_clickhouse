--TEST--
Numeric connection options refuse fractions instead of truncating them
--EXTENSIONS--
clickhouse
--FILE--
<?php
// "client" means option parsing accepted the value and the connect to a closed port failed.
function probe(array $options): string
{
    try {
        new ClickHouse($options + ["host" => "127.0.0.1", "port" => 1, "retry_count" => 0]);
        return "connected";
    } catch (ClickHouseException $e) {
        $m = $e->getMessage();
        foreach (["whole number", "out of", "compression"] as $marker) {
            if (strpos($m, $marker) !== false) return $m;
        }
        return "client";
    }
}

$cases = [
    ["receive_timeout" => 0.5],
    ["receive_timeout" => "0.5"],
    ["receive_timeout" => -0.5],
    ["receive_timeout" => "1.5s"],
    ["connect_timeout" => 0.5],
    ["send_timeout" => 1.5],
    ["operation_timeout" => "0.25"],
    ["retry_timeout" => 1.5],
    ["retry_count" => 2.5],
    ["tcp_keepalive_idle" => 1.5],
    ["tcp_keepalive_intvl" => "1.5"],
    ["tcp_keepalive_cnt" => 1.5],
    ["max_compression_chunk_size" => 1.5],
    ["receive_timeout_ms" => 1.5],
    ["receive_timeout_ms" => "1.5"],
    ["connect_timeout_ms" => "0.5"],
    ["send_timeout_ms" => "2.5"],
    ["operation_timeout_ms" => "2.5"],
    ["port" => 1.5],
    ["port" => "1.5"],
    ["endpoints" => [["host" => "127.0.0.1", "port" => 1.5]]],
    ["compression" => 1.5],
    ["compression" => "1.5"],
    ["retry_timeout" => 9223372036854775808.0],
    ["receive_timeout" => NAN],
    ["receive_timeout" => INF],
    ["receive_timeout" => 4294967.0],
    ["receive_timeout" => 4294968.0],
    ["receive_timeout" => "4294968"],
    ["receive_timeout_ms" => 4294967295.0],
    ["receive_timeout_ms" => 4294967296.0],
    ["receive_timeout_ms" => "4294967296"],
    ["receive_timeout" => 2.0],
    ["receive_timeout" => "2.0"],
    ["receive_timeout" => " 2"],
    ["receive_timeout" => "2s"],
    ["receive_timeout" => true],
    ["receive_timeout_ms" => "1e3"],
    ["port" => 1.0],
    ["port" => "1"],
    ["port" => 0.0],
    ["port" => 65536.0],
    ["endpoints" => [["host" => "127.0.0.1", "port" => 1.0]]],
    ["endpoints" => [["host" => "127.0.0.1", "port" => 0]]],
];
foreach ($cases as $case) {
    $key = key($case);
    $value = current($case);
    $shown = $key === "endpoints" ? "[port " . var_export($value[0]["port"], true) . "]" : var_export($value, true);
    echo "$key $shown: ", probe($case), "\n";
}
?>
--EXPECT--
receive_timeout 0.5: receive_timeout must be a whole number
receive_timeout '0.5': receive_timeout must be a whole number
receive_timeout -0.5: receive_timeout must be a whole number
receive_timeout '1.5s': receive_timeout must be a whole number
connect_timeout 0.5: connect_timeout must be a whole number
send_timeout 1.5: send_timeout must be a whole number
operation_timeout '0.25': operation_timeout must be a whole number
retry_timeout 1.5: retry_timeout must be a whole number
retry_count 2.5: retry_count must be a whole number
tcp_keepalive_idle 1.5: tcp_keepalive_idle must be a whole number
tcp_keepalive_intvl '1.5': tcp_keepalive_intvl must be a whole number
tcp_keepalive_cnt 1.5: tcp_keepalive_cnt must be a whole number
max_compression_chunk_size 1.5: max_compression_chunk_size must be a whole number
receive_timeout_ms 1.5: receive_timeout_ms must be a whole number
receive_timeout_ms '1.5': receive_timeout_ms must be a whole number
connect_timeout_ms '0.5': connect_timeout_ms must be a whole number
send_timeout_ms '2.5': send_timeout_ms must be a whole number
operation_timeout_ms '2.5': operation_timeout_ms must be a whole number
port 1.5: port must be a whole number
port '1.5': port must be a whole number
endpoints [port 1.5]: Endpoint port must be a whole number
compression 1.5: compression out of range; expected 0 (none), 1 (lz4), or 2 (zstd)
compression '1.5': Unknown compression name; expected 'lz4', 'zstd', 'none', 0, 1, 2, true, or false
retry_timeout 9.223372036854776E+18: retry_timeout out of range
receive_timeout NAN: receive_timeout out of range
receive_timeout INF: receive_timeout out of range
receive_timeout 4294967.0: client
receive_timeout 4294968.0: receive_timeout out of range
receive_timeout '4294968': receive_timeout out of range
receive_timeout_ms 4294967295.0: client
receive_timeout_ms 4294967296.0: receive_timeout_ms out of range
receive_timeout_ms '4294967296': receive_timeout_ms out of range
receive_timeout 2.0: client
receive_timeout '2.0': client
receive_timeout ' 2': client
receive_timeout '2s': client
receive_timeout true: client
receive_timeout_ms '1e3': client
port 1.0: client
port '1': client
port 0.0: port out of 1..65535 range
port 65536.0: port out of 1..65535 range
endpoints [port 1.0]: client
endpoints [port 0]: Endpoint port out of 1..65535 range
