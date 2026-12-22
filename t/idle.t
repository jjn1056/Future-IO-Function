use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use PoolWorker;
use Future::IO::Function;
use Scalar::Util qw(weaken);

alarm 20;

# Intercept just the pool countdown. Preserve the backend's zero timer
# used to construct Futures and its other internal timers.
my (@workers, @timers, $factory);
my $sleep = \&Future::IO::sleep;
no warnings 'redefine';
local *Future::IO::sleep = sub {
    return $sleep->(@_) unless $_[1] == 0.25;
    push @timers, $factory->();
    return $timers[-1];
};
local *Future::IO::Function::Worker::new = sub {
    push @workers, PoolWorker->new;
    return $workers[-1];
};
local *Future::IO::Function::Worker::send_encoded = sub { Future->done };

sub pool {
    @workers = ();
    @timers = ();
    $factory = sub { Future->new };
    return Future::IO::Function->new(min_workers => 0, code => sub {}, idle_timeout => 0.25, @_);
}

subtest 'timeout validation and disabling' => sub {
    for my $bad (-1, 'Inf', 'NaN', 'two', []) {
        like dies { pool(idle_timeout => $bad) }, qr/idle_timeout/;
    }
    for my $off (undef, 0) {
        my $pool = pool(idle_timeout => $off);
        my $job = $pool->call(args => []);
        $workers[0]->answer(1);
        is scalar @timers, 0;
        my $stop = $pool->stop;
        $workers[0]->collect;
        $stop->get;
    }
};

subtest 'reuse cancels the old deadline and starts a full interval' => sub {
    my $pool = pool();
    my $job = $pool->call(args => []);
    $workers[0]->answer(1);
    is scalar @timers, 1;
    my $next = $pool->call(args => []);
    ok $timers[0]->is_cancelled;
    $workers[0]->answer(2);
    is scalar $next->get, 2;
    is scalar @timers, 2;
    $timers[1]->done;
    is [$pool->workers, $pool->workers_idle], [1, 0], 'retiring until collected';
    $workers[0]->collect;
    is $pool->workers, 0;
    $pool->stop->get;
};

subtest 'an existing timer survives partial use at the floor' => sub {
    my $pool = pool(min_workers => 2, max_workers => 3);
    my @jobs = map { $pool->call(args => []) } 1..3;
    $_->answer(1) for @workers;
    is $pool->workers_idle, 3;
    is scalar @timers, 1, 'one countdown';
    my $held = $pool->call(args => []);
    ok !$workers[0]{reply}->is_ready, 'lowest ID takes the call';
    ok !$timers[0]->is_ready, 'two idle workers keep the countdown';
    $timers[0]->done;
    is $workers[2]{stops}, 1, 'highest idle ID closes';
    is [$pool->workers_busy, $pool->workers_idle], [1, 1];
    $workers[2]->collect;
    is $pool->workers, 2;
    $workers[0]->answer(2);
    is scalar @timers, 1, 'no new countdown at minimum';
    my $stop = $pool->stop;
    $_->collect for @workers[0,1];
    is [$stop->get], [];
};

subtest 'closing workers do not count toward the floor' => sub {
    my $pool = pool(min_workers => 1, max_workers => 2);
    my @jobs = map { $pool->call(args => []) } 1..2;
    $_->answer(1) for @workers;
    $workers[1]{exit}->done;
    $timers[0]->done;
    is $pool->workers_idle, 1, 'live worker preserved';
    my $stop = $pool->stop;
    $_->collect for @workers;
    $stop->get;
};

subtest 'one retirement per tick, shutdown cancels the next' => sub {
    my $pool = pool(max_workers => 3);
    my @jobs = map { $pool->call(args => []) } 1..3;
    $_->answer(1) for @workers;
    is scalar @timers, 1;
    my $stop;
    $timers[0]->on_done(sub { $stop = $pool->stop });
    $timers[0]->done;
    is scalar @timers, 2, 'one new interval after expiry';
    ok $timers[1]->is_cancelled, 'cancelled on shutdown';
    is [map { $_->{stops} } @workers], [1, 1, 1];
    $_->collect for @workers;
    is [$stop->get], [];
};

subtest 'a stale timer cannot close a newly assigned slot' => sub {
    my $pool = pool();
    my $next;
    $factory = sub { Future->new->on_done(sub { $next = $pool->call(args => []) }) };
    my $first = $pool->call(args => []);
    $workers[0]->answer(1);
    $timers[0]->done;
    is $pool->workers_busy, 1;
    ok !$workers[0]{stops};
    my $stop = $pool->stop;
    $workers[0]->answer(2);
    $workers[0]->collect;
    is scalar $next->get, 2;
    $stop->get;
};

for my $mode (qw(throw fail delayed)) {
    subtest "timer failure ($mode) waits for another dispatch" => sub {
        my $pool = pool();
        my $attempts = 0;
        $factory = sub {
            return Future->new if $attempts++;
            die "timer refused\n" if $mode eq 'throw';
            return Future->fail("timer refused\n") if $mode eq 'fail';
            return Future->new;
        };
        my $first = $pool->call(args => []);
        is warnings {
            $workers[0]->answer(1);
            $timers[0]->fail("timer refused\n") if $mode eq 'delayed';
        }, [match qr/timer refused/];
        is scalar $first->get, 1;
        is $attempts, 1, 'no retry loop';
        my $next = $pool->call(args => []);
        $workers[0]->answer(2);
        is $attempts, 2, 'retry after new work';
        my $stop = $pool->stop;
        $workers[0]->collect;
        is [$stop->get], [];
    };
}

subtest 'the countdown cannot keep the pool alive' => sub {
    my $pool = pool();
    my $weak = $pool;
    weaken $weak;
    my $job = $pool->call(args => []);
    $workers[0]->answer(1);
    undef $pool;
    ok !defined $weak, 'owner released';
    ok $timers[0]->is_cancelled, 'timer released';
    $workers[0]->collect;
};

done_testing;
