# Read-only Git smart HTTP for a single synthetic commit on the private network.
# Caddy terminates TLS. Pass only fetch requests to the packaged Git executable.
use strict;
use warnings;
use IO::Socket::INET;

my $server = IO::Socket::INET->new(LocalPort => 8080, Listen => 8, ReuseAddr => 1) or die $!;
$SIG{CHLD} = 'IGNORE';
$SIG{TERM} = sub { exit };
while (my $client = $server->accept()) {
    my $pid = fork();
    next unless defined $pid && $pid == 0;
    $SIG{CHLD} = 'DEFAULT';
    alarm 15;
    my $line = <$client> // '';
    my $advertise = $line =~ m{^GET /demo.git/info/refs\?service=git-upload-pack HTTP/1\.1\r\n$};
    exit unless $advertise || $line =~ m{^POST /demo.git/git-upload-pack HTTP/1\.1\r\n$};
    my $length = 0;
    while (<$client>) {
        last if /^\r\n$/;
        $length = $1 if /^Content-Length: (\d+)\r\n$/i;
    }
    exit if $length > 65536;
    open my $body, '+>', undef or die $!;
    my $data;
    exit unless read($client, $data, $length) == $length;
    print $body $data;
    seek $body, 0, 0 or die $!;
    open STDIN, '<&', $body or die $!;
    open STDOUT, '>&', $client or die $!;
    $| = 1;
    print "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/x-git-upload-pack-";
    print $advertise ? "advertisement\r\n\r\n001e# service=git-upload-pack\n0000" : "result\r\n\r\n";
    exec 'git', 'upload-pack', '--stateless-rpc', ($advertise ? ('--advertise-refs') : ()), '/tmp/repo';
    die $!;
}
