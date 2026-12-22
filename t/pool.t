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

subtest 'default pool starts one worker and grows to eight' => sub {
    my $pool = $class->new(code => sub { return $_[0] });
    $pool->start->get;
    is $pool->workers_idle, 1;
    my @jobs = map { $pool->call(args => [$_]) } 1..9;
    is [$pool->workers_busy, $pool->pending], [8, 1];
    is [map { $_->get } @jobs], [1..9];
    $pool->stop->get;
};

subtest 'a lazy start checks the backend even with no minimum' => sub {
    local $Future::IO::IMPL = 'Local::NoBackend';
    my $pool = $class->new(min_workers => 0, code => sub {});
    is [$pool->start->failure], [match(qr/poll/), 'worker'];
    is $pool->workers, 0;
    is [$pool->stop->get], [];
};

subtest 'bounds and explicit zero' => sub {
    for my $bad (undef, [], -1, 1.5, 'two') {
        like dies { $class->new(code => sub {}, min_workers => $bad) }, qr/min_workers/;
    }
    like dies { $class->new(code => sub {}, min_workers => 3, max_workers => 2) },
        qr/max_workers/;
    my $pool = $class->new(code => sub {}, min_workers => 0);
    is [$pool->start->get], [];
    is $pool->workers, 0;
    $pool->stop->get;
    is (($pool->start->failure)[1], 'stopped', 'shutdown is terminal');
};

subtest 'three prestarted workers enter the callback in parallel' => sub {
    pipe(my $ready, my $signal) or die $!;
    pipe(my $gate, my $release) or die $!;
    my $pool = $class->new(
        min_workers => 3, max_workers => 3, keep_fds => [$signal, $gate],
        code => sub {
            syswrite($signal, 'x') == 1 or die $!;
            sysread($gate, my $byte, 1) == 1 or die 'no byte';
            return $$;
        },
    );
    is $pool->workers, 0, 'constructor launches nothing';
    is [$pool->start->get], [];
    is [$pool->start->get], [], 'already running';
    is $pool->workers_idle, 3;
    my @jobs = map { $pool->call(args => []) } 1..4;
    is [$pool->workers, $pool->workers_busy], [3, 3], 'fixed pool queues the fourth job';
    for (1..3) {
        sysread($ready, my $byte, 1) == 1 or die 'missing signal';
    }
    syswrite($release, 'xxxx') == 4 or die $!;
    $pool->stop->get;
    my %pids = map { scalar($_->get) => 1 } @jobs[0..2];
    is scalar(keys %pids), 3;
    ok $pids{$jobs[3]->get}, 'fourth job reused one of the original three';
};

subtest 'only a prepared submission activates the pool' => sub {
    my $pool = $class->new(min_workers => 2, codec => 'Storable', code => sub { 42 });
    is (($pool->call(args => [sub {}])->failure)[1], 'encode');
    is $pool->workers, 0;
    my $first = $pool->call(args => []);
    is [$pool->workers_busy, $pool->workers_idle], [1, 1];
    is scalar $first->get, 42;
    $pool->stop->get;
};

subtest 'each prestarted worker runs its initializer' => sub {
    pipe(my $read, my $write) or die $!;
    my $pool = $class->new(
        min_workers => 2, keep_fds => [$write],
        init_code => sub { syswrite($write, 'i') == 1 or die $!; die "no database\n" },
        code => sub { die 'must not run' },
    );
    is [$pool->start->get], [];
    my $job = $pool->call(args => []);
    my $stop = $pool->stop;
    is [$job->await->failure], [match(qr/no database/), 'init'];
    $stop->get;
    close $write or die $!;
    local $/;
    is scalar <$read>, 'ii', 'both workers initialized even though only one received a call';
};

subtest 'a partial launch rolls back additions, retaining healthy workers' => sub {
    my @workers;
    my $refuse = 0;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        die "launch refused\n" if $refuse;
        push @workers, PoolWorker->new;
        return $workers[-1];
    };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = $class->new(min_workers => 3, code => sub {});
    $pool->start->get;
    $refuse = 1;
    is warnings { $_->collect for @workers[1,2] },
        [map { match qr/launch refused/ } 1..2], 'one replacement attempt per lost worker';
    is $pool->workers_idle, 1;
    $refuse = 0;
    my $first;
    {
        my $start = \&Future::IO::Function::Worker::new;
        local *Future::IO::Function::Worker::new = sub {
            die "partial launch\n" if @workers == 4;
            return $start->(@_);
        };
        $first = $pool->start;
    }
    is [$pool->workers, $pool->workers_idle], [2, 1], 'closing addition still counted';
    ok !$first->is_ready, 'failure waits for collection';
    my @weak;
    for (1..100) {
        my $other = $pool->start;
        push @weak, $other;
        weaken $weak[-1];
        $other->cancel;
    }
    is scalar(grep { defined } @weak), 0, 'cancelled start observers unlinked';
    my $second = $pool->start;
    my $last = $pool->start;
    $first->on_fail(sub { $second->cancel });
    my $accepted = $pool->call(args => []);
    $workers[3]->collect;
    is [$first->failure], [match(qr/partial launch/), 'worker'];
    ok $second->is_cancelled, 'an earlier callback can cancel the next observer';
    is [$last->failure], [$first->failure], 'same operation';
    ok $workers[0]{reply}, 'existing worker retained and assigned';
    $workers[0]->answer(17);
    is scalar $accepted->get, 17;
    $pool->start->get;
    is $pool->workers_idle, 3, 'explicit start restores the minimum';
    my $stop = $pool->stop;
    $_->collect for @workers[0,4,5];
    is [$stop->get], [];
};

subtest 'losing an unused replacement suspends refill until demand' => sub {
    my @workers;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        push @workers, PoolWorker->new;
        return $workers[-1];
    };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = $class->new(min_workers => 1, code => sub {});
    $pool->start->get;
    $workers[0]->collect;
    is scalar @workers, 2, 'one replacement';
    is warnings {
        $workers[1]{exit}->fail('worker died', 'worker');
        $workers[1]->collect;
    }, [match qr/worker died/], 'one warning';
    is $pool->workers, 0, 'no fork loop';
    my $job = $pool->call(args => []);
    is $pool->workers_busy, 1;
    $workers[2]->answer(23);
    is scalar $job->get, 23;
    my $stop = $pool->stop;
    $workers[2]->collect;
    is [$stop->get], [];
};

for my $reason ('lower maximum', 'idle expiry') {
    subtest "retiring an unused replacement for $reason leaves refill enabled" => sub {
        my @workers;
        my $timer = Future->new;
        my $sleep = \&Future::IO::sleep;
        no warnings 'redefine';
        local *Future::IO::sleep = sub { $_[1] == 10 ? $timer : $sleep->(@_) };
        local *Future::IO::Function::Worker::new = sub {
            push @workers, PoolWorker->new;
            return $workers[-1];
        };
        my $pool = $class->new(min_workers => 2, code => sub {});
        $pool->start->get;
        $workers[1]->collect;
        is scalar @workers, 3, 'one automatic replacement';
        my $expiry = $reason eq 'idle expiry';
        my $resize = $pool->configure(min_workers => 1,
            $expiry ? (idle_timeout => 10) : (max_workers => 1));
        $timer->done if $expiry;
        is $workers[2]{stops}, 1, 'highest idle ID retires';
        $workers[2]->collect;
        is [$resize->get], [];
        $workers[0]->collect;
        is $pool->workers_idle, 1, 'the remaining worker gets a replacement';
        my $stop = $pool->stop;
        $_->collect for @workers[3..$#workers];
        is [$stop->get], [];
    };
}

for my $minimum (1, 2) {
    subtest "reducing the minimum to $minimum retains only outstanding vacancies" => sub {
        my @workers;
        my $refuse = 0;
        no warnings 'redefine';
        local *Future::IO::Function::Worker::new = sub {
            die "launch refused\n" if $refuse;
            push @workers, PoolWorker->new;
            return $workers[-1];
        };
        my $pool = $class->new(min_workers => $minimum + 1, code => sub {});
        $pool->start->get;
        $refuse = 1;
        is warnings { $_->collect for @workers[1..$minimum] },
            [map { match qr/launch refused/ } 1..$minimum];
        $refuse = 0;
        is [$pool->configure(min_workers => $minimum)->get], [];
        is $pool->workers_idle, 1, 'no retry for a suspended vacancy';
        $workers[0]->collect;
        is $pool->workers_idle, 1, 'only the newly lost worker gets a replacement';
        my $stop = $pool->stop;
        $_->collect for @workers[$minimum + 1..$#workers];
        is [$stop->get], [];
    };
}

subtest 'a failed replacement is still closing when the minimum falls' => sub {
    my @workers;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        push @workers, PoolWorker->new;
        return $workers[-1];
    };
    my $pool = $class->new(min_workers => 2, code => sub {});
    $pool->start->get;
    $workers[1]->collect;
    $workers[2]{exit}->done;
    is [$pool->configure(min_workers => 1)->get], [];
    $workers[0]->collect;
    is $pool->workers, 1, 'closing replacement still occupies capacity';
    $workers[2]->collect;
    is $pool->workers_idle, 1, 'late collection cannot suspend the new vacancy';
    my $stop = $pool->stop;
    $_->collect for @workers[3..$#workers];
    is [$stop->get], [];
};

for my $renewal ('start', 'submission') {
    subtest "$renewal renews demand before a lost replacement finishes cleanup" => sub {
        my @workers;
        no warnings 'redefine';
        local *Future::IO::Function::Worker::new = sub {
            push @workers, PoolWorker->new;
            return $workers[-1];
        };
        my $pool = $class->new(min_workers => 1, max_workers => 1, code => sub {});
        $pool->start->get;
        $workers[0]->collect;
        $workers[1]{exit}->done;
        my $wait = $renewal eq 'start' ? $pool->start : $pool->call(args => []);
        ok !$wait->is_ready, 'cleanup holds the only slot';
        $wait->cancel if $renewal eq 'submission';
        $workers[1]->collect;
        is [$wait->get], [] if $renewal eq 'start';
        is $pool->workers_idle, 1, 'cleanup cannot reinstate the old suspension';
        my $stop = $pool->stop;
        $_->collect for @workers[2..$#workers];
        is [$stop->get], [];
    };
}

subtest 'a pending replacement can become surplus before its write fails' => sub {
    my @workers;
    my $write = Future->new;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        push @workers, PoolWorker->new;
        return $workers[-1];
    };
    local *Future::IO::Function::Worker::send_encoded = sub {
        return @workers == 3 ? $write : Future->done;
    };
    my $pool = $class->new(min_workers => 2, module => 'List::Util', func => 'sum');
    $pool->start->get;
    $workers[1]->collect;
    is [$pool->workers, $pool->workers_idle], [2, 1];
    is [$pool->configure(min_workers => 1)->get], [];
    is warnings { $write->fail('write failed', 'io') }, [match qr/write failed/];
    $workers[2]->collect;
    is scalar @workers, 3, 'no replacement needed yet';
    $workers[0]->collect;
    is $pool->workers_idle, 1, 'later loss still triggers a replacement';
    my $stop = $pool->stop;
    $_->collect for @workers[3..$#workers];
    is [$stop->get], [];
};

for my $loss ('failed launches', 'pending cleanup') {
    subtest "a pending write shares the new minimum with $loss" => sub {
        my @workers;
        my $write = Future->new;
        my $refuse = 0;
        no warnings 'redefine';
        local *Future::IO::Function::Worker::new = sub {
            die "launch refused\n" if $refuse;
            push @workers, PoolWorker->new;
            return $workers[-1];
        };
        local *Future::IO::Function::Worker::send_encoded = sub {
            return @workers == 5 ? $write : Future->done;
        };
        my $pool = $class->new(min_workers => 4, max_workers => 5, module => 'List::Util', func => 'sum');
        $pool->start->get;
        $workers[1]->collect;
        if ($loss eq 'failed launches') {
            $refuse = 1;
            is warnings { $_->collect for @workers[2, 3] },
                [map { match qr/launch refused/ } 1..2];
            $refuse = 0;
        }
        else {
            $_->collect for @workers[2, 3];
            $_->{exit}->done for @workers[5, 6];
        }
        my $resize = $pool->configure(min_workers => 3);
        $write->done;
        if ($loss eq 'pending cleanup') {
            $_->collect for @workers[5, 6];
        }
        is [$resize->get], [];
        is $pool->workers_idle, 2, 'the pending launch counted, one vacancy remains suspended';
        $workers[0]->collect;
        is $pool->workers_idle, 2, 'only the new loss is replaced';
        my $stop = $pool->stop;
        $_->collect for grep { !$_->{closed}->is_ready } @workers;
        is [$stop->get], [];
    };
}

subtest 'a failed demand launch takes precedence over unattended refill' => sub {
    my $worker = PoolWorker->new;
    my $attempts = 0;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        return $worker unless $attempts++;
        die "no worker\n";
    };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = $class->new(max_workers => 1, min_workers => 1, max_worker_calls => 1, code => sub {});
    my $first = $pool->call(args => []);
    my $second = $pool->call(args => []);
    $worker->answer(42);
    is scalar $first->get, 42;
    ok !$second->is_ready, 'closing slot still occupies capacity';
    is warnings { $worker->collect }, [], 'assigned launch failure belongs to the call';
    is [$second->failure], [match(qr/no worker/), 'worker'];
    is $attempts, 2, 'no extra unattended attempt';
    is [$pool->stop->get], [];
};

for my $failures (1, 2) {
    subtest "demand fills a missing slot after $failures failed launches" => sub {
        my @workers;
        my $refuse = 0;
        no warnings 'redefine';
        local *Future::IO::Function::Worker::new = sub {
            if ($refuse) {
                --$refuse;
                die "launch refused\n";
            }
            push @workers, PoolWorker->new;
            return $workers[-1];
        };
        local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
        my $pool = $class->new(max_workers => 2, min_workers => 2, max_worker_calls => 1, code => sub {});
        my ($a, $b) = map { $pool->call(args => []) } 1..2;
        my @failed = map { $pool->call(args => []) } 1..$failures;
        my $last = $pool->call(args => []);
        $refuse = $failures;
        $workers[0]->answer('A');
        $workers[0]->collect;
        is (($_->failure)[1], 'worker') for @failed;
        is $pool->workers_busy, 2, 'next queued call filled the slot';
        $workers[1]->answer('B');
        $workers[1]->collect;
        is $pool->workers_idle, 1, 'the other worker still gets a replacement';
        my $stop = $pool->stop;
        $workers[2]->answer('C');
        $_->collect for @workers[2..$#workers];
        is [$a->get, $b->get, $last->get], [qw(A B C)];
        is [$stop->get], [];
    };
}

done_testing;
