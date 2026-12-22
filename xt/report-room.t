use v5.40;
use Test2::V0;
use File::Spec;
use Future::IO::Impl::IOAsync;
use Future::IO::Function;
use IO::Async::Loop;
use JSON::PP qw(decode_json);
use POSIX qw(WNOHANG);

# Use the example as shipped, including its six-second pause between
# inserts. Each batch now owns its own child.
alarm 45;
my $pagi = File::Spec->rel2abs($ENV{PAGI_DIR} // '../PAGI');
my $room = "$pagi/examples/22-report-room";
skip_all 'Set PAGI_DIR to a PAGI checkout with the report room and its test helper'
    unless $ENV{PAGI_DIR} || (-f "$room/app.pl" && -f "$pagi/t/lib/ExampleConnection.pm");
require "$pagi/t/lib/ExampleConnection.pm";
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
    $loop->await($call);
    $call->get;
    is $sent[-1], 'lifespan.shutdown.complete', 'shutdown acknowledged';
    is request('GET', '/state', 200)->{status}, 'rolled_back', 'rollback with no viewers';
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
            $loop->await($third);
            $third->get;
            is $sent->[-2]{event}, 'result', 'remaining viewer received report';
            my $rows = decode_json($sent->[-2]{data});
            is $rows, $mode eq 'empty' ? [] : [
                { ticket => 101, cents => 1200 }, { ticket => 102, cents => 1850 },
            ], 'committed report';
            is request('GET', '/state', 200)->{status}, 'committed', 'transaction committed';
        }
        is waitpid(-1, WNOHANG), -1, 'batch child already collected';
        is scalar @$departed, 2, 'no delivery after disconnect';
        is \@warnings, ["Batch $id: $diagnostic{$mode}\n"], 'one batch outcome reported';
    };
}

done_testing;
