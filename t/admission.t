use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use PoolWorker;
use Future::IO::Function;
use Scalar::Util qw(weaken);

alarm 30;
my $class = 'Future::IO::Function';

{
    package Local::Freeze;
    sub STORABLE_freeze { $_[0]{hook}->(); return 'x' }
    sub STORABLE_thaw   {}
}

subtest 'only the constructor accepts a positive integer limit or undef' => sub {
    for my $value (0, -1, 1.5, 'Inf', 'NaN', 'invalid', []) {
        like dies { $class->new(code => sub {}, max_pending => $value) }, qr/max_pending/;
    }
    my $pool = $class->new(code => sub {});
    like dies { $pool->configure(max_pending => 2) }, qr/max_pending/;
    is $pool->pending, 0;
    my ($first, $second) = map { $pool->when_writable } 1..2;
    ok $first != $second && $first->is_done && $second->is_done;
    is [$first->get], [];
    is $pool->workers, 0, 'checking space does not activate the pool';
    $pool->stop->get;
};

for my $options ({}, { max_pending => undef }, { max_pending => 2 }) {
    my $bounded = defined $options->{max_pending};
    subtest $bounded ? 'a full queue rejects before freezing' : 'unlimited admission' => sub {
        pipe(my $read, my $write) or die $!;
        my @seen;
        my $pool = $class->new(
            min_workers => 0, max_workers => 1,
            %$options, codec => 'Storable', keep_fds => [$read],
            code => sub {
                push @seen, $_[0];
                sysread($read, my $byte, 1) == 1 or die 'no byte' if $_[0] == 0;
                return @seen;
            },
        );
        my $running = $pool->call(args => [0]);
        is $pool->pending, 0;
        my $low = $pool->call(args => [1]);
        my $high = $pool->call(args => [2], priority => 1);
        is $pool->pending, 2;
        like dies { my $f = $pool->call(args => [], priority => []) }, qr/priority/;
        my $frozen = 0;
        my $arg = bless { hook => sub { ++$frozen } }, 'Local::Freeze';
        my $urgent = $pool->call(args => [3, $arg], priority => 2);
        weaken $arg;
        ok !defined $arg, 'the pool never retains the original argument';
        is $frozen, $bounded ? 0 : 1;
        is $pool->pending, $bounded ? 2 : 3;
        my $wait = $pool->when_writable;
        if ($bounded) {
            is [$urgent->failure], [match(qr/\S/), 'overloaded', 2];
            ok !$wait->is_ready;
        }
        else {
            ok $wait->is_done;
        }
        $running->cancel;
        is $pool->workers_busy, 1, 'cancelled assignment still owns its reply';
        ok !$wait->is_ready if $bounded;
        my $stop = $pool->stop;
        ok !$stop->is_ready;
        is (($wait->failure)[1], 'stopped', 'stop closes admission before drain') if $bounded;
        is (($pool->when_writable->failure)[1], 'stopped');
        is (($pool->call(args => [])->failure)[1], 'stopped', 'even while full');
        syswrite($write, 'x') == 1 or die $!;
        $stop->get;
        is [$low->get], $bounded ? [0, 2, 1] : [0, 3, 2, 1], 'priority without eviction or replay';
        is [$high->get], $bounded ? [0, 2] : [0, 3, 2];
        is $pool->pending, 0;
    };
}

subtest 'a failed freeze releases the reservation before notifying producers' => sub {
    my $pool = $class->new(min_workers => 0, max_workers => 1, max_pending => 1, codec => 'Storable', code => sub { @_ });
    my ($pending, $rejected, $wait, $available, $later);
    my $arg = bless { hook => sub {
        $pending = $pool->pending;
        $rejected = $pool->call(args => ['nested']);
        $wait = $pool->when_writable;
        $wait->on_done(sub {
            $available = $pool->pending;
            $later = $pool->call(args => ['later']);
        });
        die "freeze failed\n";
    } }, 'Local::Freeze';
    my $first = $pool->call(args => [$arg]);
    is $pending, 1;
    is [$rejected->failure], [match(qr/\S/), 'overloaded', 1];
    is [$first->failure], [match(qr/freeze failed/), 'encode'];
    is [$wait->get], [];
    is $available, 0;
    is [$later->get], ['later'];
    $pool->stop->get;
};

subtest 'withdrawal wakes one group and assignment wakes the next' => sub {
    my $worker = PoolWorker->new;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub { $worker };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = $class->new(min_workers => 0, max_workers => 1, max_pending => 1, code => sub {});
    my $first = $pool->call(args => []);
    my $withdraw = $pool->call(args => []);
    my @weak;
    for (1..100) {
        my $wait = $pool->when_writable;
        push @weak, $wait;
        weaken $weak[-1];
        $wait->cancel;
    }
    is scalar(grep { defined } @weak), 0, 'cancelled waiters released while full';
    my ($a, $b, $c) = map { $pool->when_writable } 1..3;
    my ($next, $racer, $later, @state);
    $a->on_done(sub {
        $b->cancel;
        $next = $pool->call(args => []);
        $later = $pool->when_writable;
        $later->on_done(sub { @state = ($pool->pending, $pool->workers_busy) });
    });
    $c->on_done(sub { $racer = $pool->call(args => []) });
    $withdraw->cancel;
    is [$a->get, $c->get], [];
    ok $b->is_cancelled;
    is [$racer->failure], [match(qr/\S/), 'overloaded', 1], 'notification reserves no space';
    ok !$later->is_ready, 'a new waiter belongs to the next transition';
    $worker->answer('first');
    is [$first->get], ['first'];
    is \@state, [0, 1], 'the next assignment is busy before notification';
    ok !$next->is_ready;
    $worker->answer('second');
    is [$next->get], ['second'];
    my $stop = $pool->stop;
    $worker->collect;
    $stop->get;
    my $weak = $pool;
    weaken $weak;
    undef $pool;
    ok !defined $weak, 'no owner retained by writable waits';
};

for my $nested (0, 1) {
    subtest "stop reaches undelivered writable observers (nested $nested)" => sub {
        my $worker = PoolWorker->new;
        no warnings 'redefine';
        local *Future::IO::Function::Worker::new = sub { $worker };
        local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
        my $pool = $class->new(min_workers => 0, max_workers => 1, max_pending => 1, code => sub {});
        my $running = $pool->call(args => []);
        my $queued = $pool->call(args => []);
        my ($first, $second) = map { $pool->when_writable } 1..2;
        my ($stop, @remaining);
        my $close = sub {
            $stop = $pool->stop;
            for my $wait ($second, @remaining) {
                ok $wait->is_failed, 'stop failed the pending observer before returning';
                is (($wait->failure)[1], 'stopped') if $wait->is_failed;
            }
        };
        $first->on_done(sub {
            return $close->() unless $nested;
            my $job = $pool->call(args => []);
            my $inner = $pool->when_writable;
            push @remaining, $pool->when_writable;
            $inner->on_done($close);
            $job->cancel;
        });
        $queued->cancel;
        ok $first->is_done && !$stop->is_ready;
        $worker->answer('drained');
        $worker->collect;
        is [$running->get, $stop->get], ['drained'];
        weaken $pool;
        ok !defined $pool, 'delivery released the pool';
    };
}

subtest 'a launch can fill the queue again before returning its worker' => sub {
    my $worker = PoolWorker->new;
    my $pool = $class->new(min_workers => 0, max_workers => 1, max_pending => 1, codec => 'Storable', code => sub {});
    my ($before, $second, $during);
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        $second = $pool->call(args => []);
        $during = $pool->when_writable;
        return $worker;
    };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $arg = bless { hook => sub { $before = $pool->when_writable } }, 'Local::Freeze';
    my $first = $pool->call(args => [$arg]);
    ok $before->is_done, 'the first assignment freed a place';
    ok !$during->is_ready, 'the new waiter missed that transition';
    $worker->answer('first');
    ok $during->is_done;
    $worker->answer('second');
    is [$first->get, $second->get], ['first', 'second'];
    my $stop = $pool->stop;
    $worker->collect;
    $stop->get;
};

subtest 'stop closes admission even inside a launch' => sub {
    my $worker = PoolWorker->new;
    my $pool = $class->new(min_workers => 0, max_workers => 1, max_pending => 1, codec => 'Storable', code => sub {});
    my ($wait, $during, $stop, $closed);
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        my $withdraw = $pool->call(args => []);
        $during = $pool->when_writable;
        $wait->on_fail(sub { $withdraw->cancel });
        $stop = $pool->stop;
        $closed = $wait->is_failed && $during->is_failed;
        return $worker;
    };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $arg = bless { hook => sub { $wait = $pool->when_writable } }, 'Local::Freeze';
    my $call = $pool->call(args => [$arg]);
    ok $closed;
    is (($wait->failure)[1], 'stopped');
    is (($during->failure)[1], 'stopped', 'withdrawal during stop cannot reopen admission');
    $worker->answer('first');
    $worker->collect;
    is [$call->get, $stop->get], ['first'];
};

subtest 'the same limit spans a restart' => sub {
    pipe(my $read, my $write) or die $!;
    my $value = 1;
    my $pool = $class->new(
        min_workers => 0, max_workers => 1,
        max_pending => 2, keep_fds => [$read],
        code => sub {
            sysread($read, my $byte, 1) == 1 or die 'no byte' if @_;
            return $value;
        },
    );
    my $running = $pool->call(args => ['hold']);
    my $old = $pool->call(args => []);
    $value = 2;
    my $restart = $pool->restart;
    my $new = $pool->call(args => [], priority => 5);
    is $pool->pending, 2;
    is [$pool->call(args => [])->failure], [match(qr/\S/), 'overloaded', 2];
    my $wait = $pool->when_writable;
    syswrite($write, 'x') == 1 or die $!;
    is [$wait->get], [], 'the capacity wait drives the backend';
    is [$restart->get], [];
    is [$running->get, $old->get, $new->get], [1, 1, 2];
    $pool->stop->get;
};

done_testing;
