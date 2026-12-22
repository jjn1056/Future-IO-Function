use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO::Function;
use Scalar::Util qw(weaken);

alarm 30;

subtest 'queue one snapshot per call and release cancelled packets immediately' => sub {
    pipe(my $read, my $write) or die $!;
    my @started;
    my $pool = Future::IO::Function->new(
        max_workers => 1,
        keep_fds => [$read],
        code => sub {
            my ($id, $value) = @_;
            push @started, $id;
            if ($id == 1) {
                sysread($read, my $byte, 1) == 1 or die 'no byte';
            }
            return @started if $id == 4;
            return $value;
        },
    );
    my $first = $pool->call(args => [1]);
    my $cancelled_future;
    my $preparations = 0;
    my $prepare = \&Future::IO::Channel::encode;
    no warnings 'redefine';
    local *Future::IO::Channel::encode = sub {
        my $packet = $prepare->(@_);
        ++$preparations if $_[1][0] == 2;
        return $packet;
    };

    my $input = { n => 7 };
    my $second = $pool->call(args => [2, $input]);
    is $preparations, 1, 'prepared at submission';
    $input->{n} = 99;
    {
        my $third = $pool->call(args => [3]);
        $cancelled_future = $third;
        weaken($cancelled_future);
        is $pool->pending, 2, 'both packets queued';
        $third->cancel;
        is $pool->pending, 1, 'cancellation removes the pending packet';
    }
    ok !defined $cancelled_future, 'pool released cancelled observer';
    my $last = $pool->call(args => [4]);
    syswrite($write, 'x') == 1 or die $!;
    $pool->stop->get;
    ok $first->is_done;
    is scalar $second->get, { n => 7 }, 'original snapshot';
    is $preparations, 1, 'no second preparation at dispatch';
    is [$last->get], [1, 2, 4], 'third request removed, FIFO preserved';
};

subtest 'dispatch during cancellation skips the cancelled request' => sub {
    my @started;
    my $pool = Future::IO::Function->new(max_workers => 1, code => sub { push @started, @_; return @started });
    my ($first, $second, $last) = map { $pool->call(args => [$_]) } 1..3;
    # Future runs cancellation callbacks in reverse registration order.
    # Start draining before the pool has removed the second queue entry.
    my $stop;
    $second->on_cancel(sub { $stop = $pool->stop });
    $first->on_done(sub { $second->cancel });
    $first->get;
    $stop->get;
    ok $second->is_cancelled, 'second caller has left';
    is [$last->get], [1, 3], 'cancelled work never reached the child';
};

{
    package Local::Freeze;
    sub STORABLE_freeze { $_[0]{hook}->(); return 'x' }
    sub STORABLE_thaw   {}
}

subtest 'priority is fixed before a reentrant serializer runs' => sub {
    my $serial = 0;
    my $pool = Future::IO::Function->new(max_workers => 1, codec => 'Storable', code => sub { ++$serial });
    my $options = { priority => 1 };
    my ($higher, $lower, $workers);
    my $arg = bless { hook => sub {
        $options->{priority} = -1;
        $higher = $pool->call(args => [], priority => 2);
        $lower = $pool->call(args => []);
        $workers = $pool->workers;
    } }, 'Local::Freeze';
    my $outer = $pool->call(args => [$arg], %$options);
    is $workers, 0, 'even a higher priority waits for preparation';
    is [map { scalar $_->get } $higher, $outer, $lower], [1, 2, 3], 'rank once prepared';
    $pool->stop->get;
};

subtest 'exit_on_die applies to the assigned invocation' => sub {
    for my $invalid (2, 'maybe', []) {
        like dies { Future::IO::Function->new(code => sub {}, exit_on_die => $invalid) },
            qr/exit_on_die/;
    }
    for my $retire (0, 1) {
        my $count = 0;
        my $pool = Future::IO::Function->new(
            max_workers => 1,
            exit_on_die => $retire,
            code => sub { die ['duplicate', 'ledger', ++$count] },
        );
        my $first = $pool->call(args => []);
        my ($idle, $next);
        $first->on_fail(sub {
            $idle = $pool->workers_idle;
            $next = $pool->call(args => []);
        });
        is [$first->await->failure], ['duplicate', 'ledger', 1], 'structured exception';
        is $idle, $retire ? 0 : 1, 'retirement decided before callbacks';
        is [$next->await->failure], ['duplicate', 'ledger', $retire ? 1 : 2],
            "worker counter with exit_on_die => $retire";
        $pool->stop->get;
    }
};

subtest 'abandoned exception still retires the worker' => sub {
    pipe(my $read, my $write) or die $!;
    my $count = 0;
    my $pool = Future::IO::Function->new(
        max_workers => 1,
        keep_fds => [$read], exit_on_die => 1, max_worker_calls => 2,
        code => sub {
            ++$count;
            return $count unless @_;
            sysread($read, my $byte, 1) == 1 or die 'no byte';
            die "broken\n";
        },
    );
    my $abandoned = $pool->call(args => ['fail']);
    $abandoned->cancel;
    my @later = map { $pool->call(args => []) } 1..3;
    my $warnings = warnings {
        syswrite($write, 'x') == 1 or die $!;
        $pool->stop->get;
    };
    is $warnings, [match qr/Abandoned worker call failed: broken/], 'one warning';
    is [map { scalar $_->get } @later], [1, 2, 1], 'fresh worker counts each call once';
};

subtest 'shutdown during preparation waits for the accepted call' => sub {
    my $pool = Future::IO::Function->new(codec => 'Storable', code => sub { 42 });
    my $stop;
    my $arg = bless { hook => sub { $stop = $pool->stop } }, 'Local::Freeze';
    my $first = $pool->call(args => [$arg]);
    ok !$stop->is_ready, 'shutdown deferred during the first submission';
    is (($pool->call(args => [])->failure)[1], 'stopped', 'later work refused');
    is [$stop->get], [], 'shutdown waiter drives the backend';
    ok $first->is_done, 'accepted call completed before shutdown';
    is scalar $first->get, 42;
    is $pool->workers, 0, 'no worker outlived shutdown';
};

for my $fail (0, 1) {
    subtest $fail ? 'failed preparation unblocks later work' : 'nested submission keeps FIFO' => sub {
        my @started;
        my $pool = Future::IO::Function->new(
            max_workers => 1,
            codec => 'Storable', code => sub { push @started, $_[0]; return @started },
        );
        my ($second, $workers);
        my $arg = bless { hook => sub {
            $second = $pool->call(args => [2]);
            $workers = $pool->workers;
            die "cannot freeze\n" if $fail;
        } }, 'Local::Freeze';
        my $first = $pool->call(args => [1, $arg]);
        is $workers, 0, 'no dispatch past a pending preparation';
        is [$second->get], $fail ? [2] : [1, 2], 'nested work runs in submission order';
        if ($fail) {
            is [$first->failure], [match(qr/cannot freeze/), 'encode'], 'failed reservation removed';
        }
        else {
            is [$first->get], [1], 'outer submission ran first';
        }
        $pool->stop->get;
    };
}

subtest 'shutdown waits for delivery even when the worker is already reaped' => sub {
    my $pool = Future::IO::Function->new(max_workers => 1, code => sub { 42 });
    # Hold the real reply until Routine has finished cleanup. Its next
    # stop then settles synchronously inside the pool's completion path.
    my $recv = \&Future::IO::Function::Worker::recv;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::recv = sub {
        my ($routine) = @_;
        my $reply = $recv->($routine);
        return $routine->stop->then(sub { return $reply });
    };

    my @order;
    my $call = $pool->call(args => []);
    $call->on_ready(sub { push @order, 'call' });
    my $stop = $pool->stop;
    $stop->on_ready(sub { push @order, 'stop' });
    $stop->get;
    is \@order, ['call', 'stop'], 'last call was settled before shutdown';
    is $call->get, 42;
};

subtest 'shutdown releases cancelled and settled observers independently' => sub {
    pipe(my $read, my $write) or die $!;
    my $pool = Future::IO::Function->new(
        keep_fds => [$read],
        code => sub { sysread($read, my $byte, 1) == 1 or die 'no byte' },
    );
    my $work = $pool->call(args => []);
    my @weak;
    for (1..100) {
        my $observer = $pool->stop;
        push @weak, $observer;
        weaken $weak[-1];
        $observer->cancel;
    }
    is scalar(grep { defined } @weak), 0, 'cancelled observers released while blocked';

    my $first = $pool->stop;
    my $second = $pool->stop;
    my $third = $pool->stop;
    my $nested;
    $first->on_done(sub {
        $second->cancel;
        $nested = $pool->stop;
    });
    ok !$first->is_ready, 'shutdown pending without the cancelled observers';
    syswrite($write, 'x') == 1 or die $!;
    is [$third->get], [], 'later waiter still completes';
    ok $work->is_done && $first->is_done, 'accepted work completed';
    ok $second->is_cancelled, 'callback cancelled the next waiter';
    ok $nested->is_done && $nested != $first, 'reentrant stop returns a fresh result';
    for (1..100) {
        my $observer = $pool->stop;
        push @weak, $observer;
        weaken $weak[-1];
    }
    is scalar(grep { defined } @weak), 0, 'settled observers also released';
    is $pool->workers, 0;
};

done_testing;
