use v5.40;
use Test2::V0;
use HTTP::Tiny;
use Test::Pod ();
use Time::HiRes qw(sleep);

my $example = 'examples/job-server.pl';
Test::Pod::pod_file_ok($example);

my @lib = map { "-I$_" } grep { !ref } @INC;
my $pid = open my $server, '-|', $^X, @lib, $example, 0 or die "server: $!";
END {
    if ($pid) {
        kill 'TERM', $pid;
        close $server;
    }
}

local $SIG{ALRM} = sub { die "job server timed out\n" };
alarm 20;
my $line = <$server> // die "server exited before listening\n";
my ($port) = $line =~ /port (\d+)/ or die $line;
my $url = "http://127.0.0.1:$port/";
my $client = HTTP::Tiny->new(no_proxy => ['127.0.0.1'], keep_alive => 0, timeout => 5);

sub status () {
    my $response = $client->get($url);
    die $response->{content} unless $response->{success};
    return $response->{content};
}

sub wait_for ($pattern) {
    while (1) {
        my $text = status();
        return $text if $text =~ $pattern;
        sleep 0.05;
    }
}

for my $sales ('10 20', '7 8') {
    is $client->post($url, { content => $sales })->{status}, 202, "queued $sales";
}

my $start = status();
like $start, qr/total=- largest=-/, 'HTTP responds before either worker finishes';
my ($tick) = $start =~ /ticks=(\d+)/;
my $next = wait_for(qr/ticks=(?!$tick\b)\d+/);
like $next, qr/total=- largest=-/, 'timer advances while both workers are busy';
like wait_for(qr/largest=8\b/), qr/total=- /, 'both largest jobs finish before the first total';
like wait_for(qr/total=30\b/), qr/largest=8\b/, 'first total arrives';
like wait_for(qr/total=15\b/), qr/largest=8\b/, 'second total follows on the same queue';

kill 'TERM', $pid;
close $server;
undef $pid;
alarm 0;
done_testing;
