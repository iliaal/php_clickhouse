--TEST--
Connection config: host/port precede endpoints, endpoint port, passwd alias, integer compression
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
if (!function_exists("proc_open")) print "skip proc_open unavailable";
?>
--FILE--
<?php
require __DIR__ . "/_wire_mock.inc";

/* A listener that never answers: the client's connect lands in the backlog,
 * its hello is buffered, and the handshake read times out. */
function silent(): array
{
    $s = stream_socket_server("tcp://127.0.0.1:0", $errno, $error);
    if (!$s) throw new RuntimeException("$errno: $error");
    $name = stream_socket_get_name($s, false);
    return [$s, (int)substr(strrchr($name, ":"), 1)];
}

/* Bytes the client sent to $s, or null when it never connected. */
function received($s): ?string
{
    $peer = @stream_socket_accept($s, 0);
    if ($peer === false) return null;
    stream_set_timeout($peer, 1);
    $data = (string)fread($peer, 65536);
    fclose($peer);
    return $data;
}

function attempt(array $cfg): string
{
    $cfg += ["retry_count" => 1, "retry_timeout" => 0,
        "connect_timeout_ms" => 1000, "receive_timeout_ms" => 300];
    try {
        $c = new ClickHouse($cfg);
        unset($c);
        return "connected";
    } catch (ClickHouseException $e) {
        return strpos($e->getMessage(), "compression") !== false ? "config: " . $e->getMessage() : "connect-failed";
    }
}

// host/port is tried before the endpoints list.
$mock = wire_mock_start(wire_default_hello_hex(), "");
[$s, $port] = silent();
echo "host first: ", attempt(["host" => "127.0.0.1", "port" => $mock[2],
    "endpoints" => [["host" => "127.0.0.1", "port" => $port]]]), ", endpoint ",
    received($s) === null ? "untried" : "tried", "\n";
echo wire_mock_stop($mock);

// Without host, the top-level port is not an endpoint.
$mock = wire_mock_start(wire_default_hello_hex(), "");
[$s, $port] = silent();
echo "no host: ", attempt(["port" => $port,
    "endpoints" => [["host" => "127.0.0.1", "port" => $mock[2]]]]), ", top-level port ",
    received($s) === null ? "untried" : "tried", "\n";
echo wire_mock_stop($mock);

// An endpoint without a port does not inherit the top-level port.
[$s, $port] = silent();
attempt(["port" => $port, "endpoints" => [["host" => "127.0.0.1"]]]);
echo "portless endpoint: top-level port ", received($s) === null ? "untried" : "tried", "\n";

// password is an alias for passwd; passwd wins when both are set.
foreach ([["passwd" => "pw-passwd", "password" => "pw-alias"], ["password" => "pw-alias"]] as $auth) {
    [$s, $port] = silent();
    attempt(["host" => "127.0.0.1", "port" => $port] + $auth);
    $hello = (string)received($s);
    echo implode("+", array_keys($auth)), ": sent ",
        strpos($hello, "pw-passwd") !== false ? "passwd" : (strpos($hello, "pw-alias") !== false ? "password" : "none"), "\n";
}

// compression accepts 0, 1 and 2 as well as names and booleans.
foreach ([0, 1, 2, 3, -1] as $value) {
    [$s, $port] = silent();
    echo "compression $value: ", attempt(["host" => "127.0.0.1", "port" => $port, "compression" => $value]), "\n";
    received($s);
}
?>
--EXPECT--
host first: connected, endpoint untried
no host: connected, top-level port untried
portless endpoint: top-level port untried
passwd+password: sent passwd
password: sent password
compression 0: connect-failed
compression 1: connect-failed
compression 2: connect-failed
compression 3: config: compression out of range; expected 0 (none), 1 (lz4), or 2 (zstd)
compression -1: config: compression out of range; expected 0 (none), 1 (lz4), or 2 (zstd)
