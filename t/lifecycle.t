use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use PoolWorker;
use Future::IO::Function;
use POSIX ();
use Scalar::Util qw(weaken);

alarm 20;

subtest 'stop owns shutdown even when the last pool reference leaves scope' => sub {
    my ($stop, $pid, $weak);
    {
        my $fn = Future::IO::Function->new(code => sub { $$ });
        $weak = $fn;
        weaken($weak);
        $pid = $fn->call(args => [])->get;
        $stop = $fn->stop;
    }
    Future->wait_any($stop->without_cancel, Future::IO->sleep(2))->await;
    ok $stop->is_done, 'worker reaped before stop completes';
    ok !defined $weak, 'the stopped function was released';
    is waitpid($pid, POSIX::WNOHANG()), -1;
};

subtest 'abandoned failures are visible during shutdown' => sub {
    my $fn = Future::IO::Function->new(code => sub { die "transaction failed\n" });
    my $work = $fn->call(args => []);
    $work->cancel;
    is warnings { $fn->stop->get }, [match qr/transaction failed/], 'one abandoned failure';
    is $fn->workers, 0;
};

subtest 'an abandoned exchange keeps its place until its reply arrives' => sub {
    pipe(my $read, my $write) or die $!;
    my $fn = Future::IO::Function->new(
        min_workers => 0, max_workers => 1,
        keep_fds => [$read],
        code => sub {
            if ($_[0] == 42) {
                sysread($read, my $byte, 1) == 1 or die 'no byte';
            }
            return $_[0];
        },
    );
    my $abandoned = $fn->call(args => [42]);
    $abandoned->cancel;
    my $following = $fn->call(args => [43]);
    is $fn->workers_busy, 1, 'cancellation left the exchange in flight';
    ok !$following->is_ready;
    syswrite($write, 'x') == 1 or die $!;
    is warnings { $fn->stop->get }, [], 'abandoned success is silent';
    is scalar $following->get, 43, 'no stolen replies';
    ok $abandoned->is_cancelled;
};

subtest 'a read failure still waits for child cleanup' => sub {
    my $fn = Future::IO::Function->new(min_workers => 0, max_workers => 1, code => sub { $$ });
    my $pid = $fn->call(args => [])->get;
    {
        no warnings 'redefine';
        local *Future::IO::Function::Worker::recv = sub { Future->fail("broken read\n", 'io') };
        my $work = $fn->call(args => [])->await;
        like scalar $work->failure, qr/broken read/;
    }
    $fn->stop->get;
    is waitpid($pid, POSIX::WNOHANG()), -1;
};

subtest 'a completion callback can enqueue a call and start shutdown' => sub {
    my $fn = Future::IO::Function->new(code => sub { return 1 + $_[0] });
    my ($next, $stop);
    my $first = $fn->call(args => [1]);
    $first->on_done(sub {
        $next = $fn->call(args => [$_[0]]);
        $stop = $fn->stop;
    });
    $first->get;
    $stop->get;
    is scalar $next->get, 3;
    is $fn->workers, 0;
};

# Lose the status of just this launch, after the backend collected the child.
sub call_without_status {
    my ($fn, @args) = @_;
    my $waitpid = \&Future::IO::waitpid;
    no warnings 'redefine';
    local *Future::IO::waitpid = sub {
        return $waitpid->(@_)->then(sub { Future->fail("missing status\n") });
    };
    return $fn->call(args => [@args]);
}

for my $lost (0, 1) {
    subtest $lost ? 'failed launch loses status' : 'failed launch delays replacement' => sub {
        my $pool = Future::IO::Function->new(min_workers => 0, max_workers => 1, code => sub { $$ });
        my (@registered, $first_wait);
        my $real = \&Future::IO::waitpid;
        no warnings 'redefine';
        local *Future::IO::waitpid = sub {
            push @registered, $_[1];
            my $wait = $real->(@_);
            return $wait if @registered > 1;
            $first_wait = $wait;
            return $lost ? $wait->then(sub { Future->fail("missing status\n") }) : $wait;
        };
        my $failed;
        {
            local *Future::IO::poll = sub { Future->fail("status refused\n") };
            $failed = $pool->call(args => []);
        }
        is [$failed->failure], [match(qr/status refused/), 'worker'], 'launch failed immediately';
        is [$pool->workers, $pool->workers_busy, $pool->workers_idle], [1, 0, 0],
            'gated worker still counts against the limit';
        my $next = $lost ? undef : $pool->call(args => []);
        is scalar @registered, 1, 'no replacement before cleanup';
        $pool->stop->cancel;
        my $stop = $pool->stop;
        ok !$first_wait->is_ready && !$stop->is_ready, 'shutdown waits for the registered child';
        my @failure = $stop->await->failure;
        ok $first_wait->is_done, 'backend finished before shutdown';
        if ($lost) {
            is [@failure[1..4]], ['worker', $registered[0], undef, undef], 'original PID on stop';
            like $failure[0], qr/missing status/, 'cleanup error reaches stop';
            is scalar @registered, 1, 'no retry after status loss';
        }
        else {
            is \@failure, [], 'collected aborted launch is a call failure only';
            is scalar @registered, 2, 'one backend wait per launch';
            is scalar $next->get, $registered[1], 'replacement served the queued call';
        }
        is [$pool->stop->failure], \@failure, 'repeat stop is stable';
        is $pool->workers, 0;
        is waitpid($_, POSIX::WNOHANG()), -1, 'already collected' for @registered;
    };
}

subtest 'a lost status waits for queued work and the last worker after owner loss' => sub {
    pipe(my $read, my $write) or die $!;
    my $pool = Future::IO::Function->new(
        max_workers => 2, max_worker_calls => 1, keep_fds => [$read],
        code => sub {
            return 1 + $_[0] if @_;
            sysread($read, my $byte, 1) == 1 or die 'no byte';
            return $$;
        },
    );
    my $weak_pool = $pool;
    weaken($weak_pool);
    my $held = $pool->call(args => []);
    my $first = call_without_status($pool, 1);
    my ($reentrant, $cancelled, $shutdown, $late);
    $first->on_done(sub {
        $reentrant = $pool->call(args => [$_[0]]);
        $cancelled = $pool->stop;
        $shutdown = $pool->stop;
        $cancelled->cancel;
        $late = $pool->call(args => [3]);
        undef $pool;
    });
    is scalar $first->get, 2, 'first reply delivered';
    # With one call per worker the callback needs a replacement, so the
    # failed cleanup must already have reached the pool when it replies.
    is scalar $reentrant->get, 3, 'callback submission drained';
    is (($late->failure)[1], 'stopped', 'new work rejected');
    ok $cancelled->is_cancelled, 'independent shutdown observers';
    ok defined $weak_pool, 'pool retained through cleanup';
    ok !$shutdown->is_ready, 'other worker still owned';
    syswrite($write, 'x') == 1 or die $!;
    my @failure = $shutdown->await->failure;
    is $failure[1], 'worker', 'cleanup failure retained';
    like $failure[0], qr/missing status/, 'backend error preserved';
    ok $held->is_done, 'held reply delivered before shutdown';
    ok !defined $weak_pool, 'last owner released after cleanup';
    is waitpid(-1, POSIX::WNOHANG()), -1, 'no child left';
};

subtest 'shutdown remembers a failed retirement before stop' => sub {
    my $pool = Future::IO::Function->new(min_workers => 0, max_workers => 1, max_worker_calls => 1, code => sub { $$ });
    my $pid = call_without_status($pool)->get;
    isnt scalar $pool->call(args => [])->get, $pid, 'replacement handled the next call';
    my @failure = $pool->stop->await->failure;
    is [@failure[1..4]], ['worker', $pid, undef, undef], 'original worker details';
    like $failure[0], qr/missing status/, 'first failure survives successful cleanup';
    is [$pool->stop->failure], \@failure, 'stable result for later observers';
    is $pool->workers, 0;
    is waitpid($pid, POSIX::WNOHANG()), -1, 'real wait ran before injection';
};

subtest 'a call failure stays on its own Future' => sub {
    my $pool = Future::IO::Function->new(code => sub { die "call failed\n" });
    my $failed = $pool->call(args => []);
    is [$pool->stop->get], [], 'shutdown succeeded';
    is [$failed->failure], ["call failed", 'error'];
    is $pool->workers, 0;
};

{
    package Undecodable;
    sub STORABLE_freeze { 'bad' }
    sub STORABLE_thaw   { die "bad reply\n" }
}

subtest 'a broken reply cannot hide an independent failure to reap' => sub {
    for my $lost (0, 1) {
        my $pool = Future::IO::Function->new(
            min_workers => 0, max_workers => 1,
            codec => 'Storable', code => sub { bless {}, 'Undecodable' },
        );
        my $call = $lost ? call_without_status($pool) : $pool->call(args => []);
        my $stop = $pool->stop;
        like scalar $call->await->failure, qr/bad reply/, 'decode failure on the call';
        if ($lost) {
            like scalar $stop->await->failure, qr/missing status/, 'shutdown reports lost status';
            is (($stop->failure)[1], 'worker');
        }
        else {
            is [$stop->get], [], 'no duplicate transport failure at shutdown';
        }
        is $pool->workers, 0;
    }
};

subtest 'a transport failure during cleanup leaves the delivered reply intact' => sub {
    my $pool = Future::IO::Function->new(min_workers => 0, max_workers => 1, codec => 'Storable', code => sub {});
    no warnings 'redefine';
    local *Future::IO::Function::_Worker::runloop = sub {
        my ($code, $in, $out) = @_;
        $in->recv;
        $out->send(['r', 42]);
        $out->send(bless {}, 'Undecodable');
    };
    my $call = $pool->call(args => []);
    is [$pool->stop->await->failure], [match(qr/bad reply/), 'worker'];
    is scalar $call->get, 42;
    is $pool->workers, 0;
};

for my $drain (0, 1) {
    subtest $drain ? 'stop interrupts warming' : 'lost startup cleanup ends admission' => sub {
        my $worker = PoolWorker->new;
        my $real_start = \&Future::IO::Function::Worker::new;
        my $launches = 0;
        no warnings 'redefine';
        local *Future::IO::Function::Worker::new = sub {
            return $worker unless $launches++;
            die "partial launch\n";
        };
        my $pool = Future::IO::Function->new(min_workers => 2, code => sub { 42 });
        my $start = $pool->start;
        my $accepted = $pool->call(args => []);
        if ($drain) {
            # Let ordinary demand start one real worker as soon as capacity allows.
            local *Future::IO::Function::Worker::new = $real_start;
            my $stop = $pool->stop;
            is (($start->failure)[1], 'stopped');
            ok !$stop->is_ready, 'drain waits for partial startup';
            $worker->collect;
            is [$stop->get], [];
            is scalar $accepted->get, 42;
        }
        else {
            my $other = $pool->call(args => []);
            my $observer;
            $accepted->on_fail(sub {
                $other->cancel;
                $observer = $pool->stop;
                ok !$observer->is_ready, 'held calls are delivered before shutdown';
            });
            $worker->collect('status missing', 'reap', 123);
            ok $other->is_cancelled, 'one failure can cancel the next observer';
            is (($start->failure)[1], 'worker');
            is (($accepted->failure)[1], 'worker');
            is (($pool->call(args => [])->failure)[1], 'stopped');
            is [$pool->stop->failure], ['status missing', 'worker', 123];
        }
        is $launches, 2, 'no warming after shutdown';
        is $pool->workers, 0;
    };
}

subtest 'interrupted startup still accounts for failed rollback' => sub {
    my ($partial, $busy) = (PoolWorker->new, PoolWorker->new);
    my $attempts = 0;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        ++$attempts;
        return $partial if $attempts == 1;
        die "partial launch\n" if $attempts == 2;
        return $busy if $attempts == 3;
        die "unexpected launch\n";
    };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = Future::IO::Function->new(min_workers => 2, max_workers => 2, code => sub {});
    my $start = $pool->start;
    my ($first, $queued) = map { $pool->call(args => []) } 1..2;
    my $stop = $pool->stop;
    is (($start->failure)[1], 'stopped');
    is [$pool->workers, $pool->workers_busy], [2, 1], 'one draining call beside rollback';
    $partial->collect('status missing', 'reap', 123);
    is [$queued->failure], ['status missing', 'worker', 123], 'held job sees lost status';
    is $attempts, 3, 'no launch after failed collection';
    ok !$stop->is_ready, 'assigned call still owns its reply';
    $busy->answer(42);
    $busy->collect;
    is scalar $first->get, 42;
    is [$stop->failure], ['status missing', 'worker', 123];
};

subtest 'a previous lost status also prevents restart' => sub {
    my $worker = PoolWorker->new;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub { $worker };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = Future::IO::Function->new(min_workers => 0, max_workers => 1, code => sub {}, max_worker_calls => 1);
    my $first = $pool->call(args => []);
    $worker->answer(42);
    $worker->collect('missing status', 'reap', 123);
    is scalar $first->get, 42;
    is [$pool->restart->failure], ['missing status', 'worker', 123];
    is (($pool->start->failure)[1], 'stopped');
    is [$pool->stop->failure], ['missing status', 'worker', 123];
};

subtest 'stop preserves both sides of mixed configuration without warming' => sub {
    pipe(my $gate, my $release) or die $!;
    my $pool = Future::IO::Function->new(
        min_workers => 0, max_workers => 1,
        keep_fds => [$gate],
        code => sub {
            sysread($gate, my $byte, 1) == 1 or die 'no byte' if @_;
            return 'old';
        },
    );
    my $first = $pool->call(args => ['wait']);
    my $second = $pool->call(args => []);
    my $change = $pool->configure(code => sub { 'new' }, min_workers => 3, max_workers => 3);
    my $start = $pool->start;
    my $later = $pool->call(args => [], priority => 10);
    is $pool->workers, 1, 'higher limit waits with the new code';
    my $stop = $pool->stop;
    for my $operation ($start, $change, $pool->configure, $pool->restart, $pool->start) {
        is (($operation->failure)[1], 'stopped');
    }
    ok !$stop->is_ready;
    syswrite($release, 'x') == 1 or die $!;
    is [$stop->get], [];
    is [$first->get, $second->get, $later->get], [qw(old old new)];
    is $pool->workers, 0;
};

for my $resize (0, 1) {
    subtest $resize ? 'stop supersedes a resize' : 'restart cannot pass failed cleanup' => sub {
        my $worker = PoolWorker->new;
        my $launches = 0;
        no warnings 'redefine';
        local *Future::IO::Function::Worker::new = sub { ++$launches; $worker };
        local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
        my $pool = Future::IO::Function->new(min_workers => 0, max_workers => 1, code => sub {});
        my $first = $pool->call(args => []);
        $worker->answer(42);
        my $transition = $resize ? $pool->configure(max_worker_calls => 1) : $pool->restart;
        my $start = $pool->start;
        my $held = $resize ? $pool->stop : $pool->call(args => []);
        ok !$held->is_ready;
        $worker->collect('status missing', 'reap', 123);
        my $category = $resize ? 'stopped' : 'worker';
        is (($transition->failure)[1], $category);
        is (($start->failure)[1], $category);
        is [$held->failure], ['status missing', 'worker', 123];
        is (($pool->call(args => [])->failure)[1], 'stopped');
        is [$pool->stop->failure], [$held->failure];
        is $launches, 1, 'no new worker';
        is scalar $first->get, 42;
    };
}

done_testing;
