use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver 'UV';
use NoIOAsync;
use Future::IO::Function;

alarm 15;
my $fn = Future::IO::Function->new(code => sub { return ($$, 2 * $_[0]) });
my ($pid, $n) = $fn->call(args => [21])->get;
is $n, 42;
is [$fn->call(args => [22])->get], [$pid, 44], 'same worker with the UV backend';
$fn->stop->get;
is $fn->workers, 0;
ok !$INC{'IO/Async/Loop.pm'}, 'no IO::Async dependency';

subtest 'UV drains queued work across cancellation and recycling' => sub {
    my $pool = Future::IO::Function->new(
        max_workers      => 2,
        max_worker_calls => 5,
        code             => sub { return ($$, 2 * $_[0]) },
    );
    my @calls = map { $pool->call(args => [$_]) } 1..31;
    is $pool->workers_busy, 2, 'the first two calls have been assigned';
    $calls[0]->cancel;
    $calls[25]->cancel;
    $pool->stop->get;

    my (@results, %pids);
    for my $call (@calls) {
        next if $call->is_cancelled;
        my ($pid, $value) = $call->get;
        ++$pids{$pid};
        push @results, $value;
    }
    is \@results, [map { 2 * $_ } grep { $_ != 1 && $_ != 26 } 1..31], 'correct recipients';
    # After five full workers, the final five calls can split between
    # two processes if one slot frees up while the other is still busy.
    ok keys(%pids) == 6 || keys(%pids) == 7, 'six or seven workers serve thirty assignments';
    ok !(grep { $_ > 5 } values %pids), 'no worker exceeds the call limit';
    is $pool->workers, 0, 'shutdown reaped every worker';
    is $NoIOAsync::attempts, 0, 'no implicit IO::Async import' if $INC{'NoIOAsync.pm'};
};

subtest 'one worker counts assigned cancellation at the recycling boundary' => sub {
    for my $total (31, 32) {
        my $pool = Future::IO::Function->new(max_workers => 1, max_worker_calls => 5, code => sub { $$ });
        my @calls = map { $pool->call(args => [$_]) } 1..$total;
        $calls[0]->cancel;
        $calls[25]->cancel;
        $pool->stop->get;

        my %pids;
        for my $call (@calls) {
            next if $call->is_cancelled;
            ++$pids{scalar $call->get};
        }
        my $expected = $total == 31 ? [4, 5, 5, 5, 5, 5] : [1, 4, 5, 5, 5, 5, 5];
        is [sort { $a <=> $b } values %pids], $expected, "$total submissions, one queued removal";
        is $pool->workers, 0;
    }
};

done_testing;
