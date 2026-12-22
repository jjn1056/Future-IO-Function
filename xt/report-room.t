use v5.40;
use Test2::V0;
use File::Copy qw(copy);
use File::Spec;
use File::Temp qw(tempdir);
use Future::IO::Impl::IOAsync;
use Future::IO::Function;
use IO::Async::Loop;
use IO::Handle;
use JSON::PP qw(decode_json);
use POSIX qw(WNOHANG);

alarm 35;
my $pagi = File::Spec->rel2abs($ENV{PAGI_DIR} // '../PAGI');
require "$pagi/t/lib/ExampleConnection.pm";
my $source = "$pagi/examples/22-report-room";
my $room = tempdir(CLEANUP => 1);
copy("$source/index.html", "$room/index.html") or die "copy index.html: $!";

sub contents ($name) {
    open my $fh, '<:raw', "$source/$name" or die "$source/$name: $!";
    local $/;
    return scalar <$fh>;
}

sub write_copy ($name, $text) {
    open my $fh, '>:raw', "$room/$name" or die "$room/$name: $!";
    print {$fh} $text or die "write $name: $!";
    close $fh or die "close $name: $!";
}

# Keep the example's SQL, including its check for zero rows after rollback.
# Return the data directly and pause between inserts until viewers have left.
my $ledger = contents('ledger.pl');
$ledger =~ s/sleep 6;/main::pause_ledger();/ or die 'Missing ledger pause';
$ledger =~ s/print encode_json\((.*)\);/return $1;/g == 2 or die 'Unexpected ledger results';
$ledger =~ s/^\s*exit;\s*$//m or die 'Missing ledger exit';
write_copy('ledger.pl', $ledger);

pipe(my $started, my $notify) or die "pipe: $!";
pipe(my $wait, my $release) or die "pipe: $!";
defined $started->blocking(0) or die "nonblocking read: $!";
sub pause_ledger () {
    syswrite($notify, '+') == 1 or die "notify: $!";
    sysread($wait, my $byte, 1) == 1 or die "wait: $!";
}

my $pool = Future::IO::Function->new(
    max_workers => 1,
    keep_fds => [$notify, $wait],
    code => sub ($mode) {
        local @ARGV = ($mode);
        my $result = do "$room/ledger.pl" or die $@ || $!;
        return $result;
    },
);

# Replace only the example's process launcher. Preserve Batch::report and
# the HTTP, SSE and lifespan handlers in the disposable copies.
sub Batch::run_ledger ($mode) { $pool->call(args => [$mode]) }
sub Batch::stop () { $pool->stop }
my $batch = contents('Batch.pm');
$batch =~ s/^async sub run_ledger .*?^}\n//ms or die 'Missing run_ledger';
write_copy('Batch.pm', $batch);
my $app_code = contents('app.pl');
$app_code =~ s/(await \$current->\{finished\} if \$current;)/$1\n            await Batch::stop();/
    or die 'Missing lifespan wait';
write_copy('app.pl', $app_code);
my $app = do "$room/app.pl" or die $@ || $!;
my $loop = IO::Async::Loop->new;

sub request ($method, $path, $status) {
    my @sent;
    $app->(
        { type => 'http', method => $method, path => $path,
          'pagi.connection' => ExampleConnection->new },
        sub { die 'unexpected receive' },
        sub ($event) { push @sent, $event; Future->done },
    )->get;
    is $sent[0]{status}, $status, "$method $path";
    return decode_json($sent[-1]{body});
}

sub viewer ($path) {
    my $conn = ExampleConnection->new;
    my @sent;
    my $call = $app->(
        { type => 'sse', method => 'GET', path => $path, 'pagi.connection' => $conn },
        sub { die 'unexpected receive' },
        sub ($event) { push @sent, $event; Future->done },
    );
    return ($call, $conn, \@sent);
}

sub shutdown_room () {
    my @incoming = qw(lifespan.startup lifespan.shutdown);
    my @sent;
    my $call = $app->(
        { type => 'lifespan', state => {} },
        sub { Future->done({ type => shift @incoming }) },
        sub ($event) { push @sent, $event->{type}; Future->done },
    );
    ok !$call->is_ready, 'shutdown waits for the transaction';
    is \@sent, ['lifespan.startup.complete'], 'no early shutdown acknowledgement';
    syswrite($release, '+') == 1 or die "release: $!";
    $loop->await($call);
    $call->get;
    is $sent[-1], 'lifespan.shutdown.complete', 'shutdown acknowledged';
    is request('GET', '/state', 200)->{status}, 'rolled_back', 'rollback with no viewers';
    is $pool->workers, 0, 'pool stopped';
    is waitpid(-1, WNOHANG), -1, 'pool reaped';
}

my %diagnostic = (
    sales => 'committed, 2 matches',
    empty => 'committed, 0 matches',
    fail  => 'Duplicate ticket, rolled back. Verified zero sales remain.',
);
for my $mode (qw(sales empty fail)) {
    subtest $mode => sub {
        my @warnings;
        local $SIG{__WARN__} = sub { push @warnings, @_ };
        my $id = request('POST', "/run/$mode", 202)->{id};
        is Future::IO->read_exactly($started, 1)->get, '+', 'first insert pending commit';
        my ($first, $gone, $departed) = viewer("/watch/$id");
        my ($second, $short, $timed) = viewer("/watch/$id/short");
        my ($third, $stay, $sent) = viewer("/watch/$id");
        is request('GET', '/state', 200)->{waiting}, 3, 'three viewers';
        $gone->end;
        ok $first->is_done && !$second->is_ready && !$third->is_ready, 'one disconnect';
        is request('POST', '/run/sales', 409)->{id}, $id, 'batch still active';
        $loop->await($second);
        $second->get;
        is $timed->[-2]{event}, 'withdrawn', 'two-second deadline private to one viewer';
        is request('GET', '/state', 200)->{waiting}, 1, 'one viewer remains';

        if ($mode eq 'fail') {
            $stay->end;
            ok $third->is_done, 'last viewer left before rollback';
            is request('GET', '/state', 200)->{waiting}, 0, 'no viewers';
            shutdown_room();
            is scalar @$sent, 2, 'no rollback delivery after disconnect';
        } else {
            syswrite($release, '+') == 1 or die "release: $!";
            $loop->await($third);
            $third->get;
            is $sent->[-2]{event}, 'result', 'remaining viewer received report';
            my $rows = decode_json($sent->[-2]{data});
            is $rows, $mode eq 'empty' ? [] : [
                { ticket => 101, cents => 1200 }, { ticket => 102, cents => 1850 },
            ], 'committed report';
            is request('GET', '/state', 200)->{status}, 'committed', 'transaction committed';
            is $pool->workers_idle, 1, 'worker available for reuse';
        }
        is scalar @$departed, 2, 'no delivery after disconnect';
        is \@warnings, ["Batch $id: $diagnostic{$mode}\n"], 'one batch outcome reported';
    };
}

done_testing;
