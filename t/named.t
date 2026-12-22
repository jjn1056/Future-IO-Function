use strict;
use warnings;
use Test2::V0;
use File::Temp qw(tempfile);
use lib 't/lib';
use Driver;
use PoolWorker;
use Future::IO::Function;
use Scalar::Util qw(weaken);

alarm 45;
my $class = 'Future::IO::Function';
my @named = (module => 'NamedWorker', func => 'report');

subtest 'invalid descriptions fail without activating the pool' => sub {
    local $Future::IO::IMPL = 'Local::NoBackend';
    for my $bad (
        [module => 'List::Util'], [func => 'sum'],
        [@named, module => 'List/Util.pm'], [@named, func => 'main::func'],
        [@named, code => sub {}], [@named, init_code => sub {}],
        [code => sub {}, init_func => 'init'], [@named, setup => [fork => 1]],
        [@named, model => 'thread'], [model => 'spawn', code => sub {}],
        [@named, model => 'spawn', keep_fds => []], [@named, model => 'spawn', setup => []],
    ) {
        like dies { $class->new(@$bad) }, qr/code|module|func|model|setup|spawn/;
    }
    for my $init (undef, '', [], {}, sub {}, [undef], ['A::init'], '../bad') {
        like dies { $class->new(@named, init_func => $init) }, qr/init_func/;
    }
    like dies { $class->new(@named, init_func => [init => sub {}], codec => 'Storable') },
        qr/encode|CODE/;
    like dies { $class->new(@named, init_func => [init => 'a' x 1024], max_frame_size => 512) },
        qr/frame size/;
    like dies { $class->new(@named, max_frame_size => 1) }, qr/frame size/;
};

for my $model (qw(fork spawn)) {
    subtest "named initialization precedes requests under $model" => sub {
        my ($fh, $path) = tempfile(UNLINK => 1);
        my $pool = $class->new(@named, model => $model, init_func => ['record_init', $path]);
        $pool->start->get;
        $pool->stop->get;
        is scalar <$fh>, 'ready', 'worker initialized without a request';
    };

    subtest "named calls and initialization under $model" => sub {
        my $sum = $class->new(model => $model, module => 'List::Util', func => 'sum');
        is scalar $sum->call(args => [10, 20, 30])->get, 60;
        $sum->stop->get;

        my $arg = { label => ['old'] };
        my $pool = $class->new(max_workers => 1, @named, model => $model, min_workers => 1,
            max_worker_calls => 2, init_func => ['init', $arg]);
        $arg->{label}[0] = 'changed';
        is [$pool->start->get], [];
        ok !$INC{'NamedWorker.pm'}, 'application module not loaded in parent';
        for my $n (1, 2, 1) {
            is [$pool->call(args => ['first', undef])->get], [{label => ['old']}, $n, 'first', undef],
                'snapshot reused and only application calls count';
        }
        $pool->configure(init_func => 'init')->get;
        is [$pool->call(args => [])->get], [undef, 1], 'initializer by name without arguments';
        $pool->stop->get;
        ok !$INC{'NamedWorker.pm'};
    };

    subtest "application lookup and init failures under $model belong to a call" => sub {
        for my $case (
            [module => 'NoSuch::NamedWorker', qr/NamedWorker/],
            [func => 'missing_entry', qr/missing_entry/],
            [init_func => 'missing_init', qr/missing_init/],
            [init_func => 'fail_init', qr/cannot initialize/],
        ) {
            my ($key, $value, $error) = @$case;
            my $pool = $class->new(max_workers => 1, @named, model => $model, min_workers => 1, $key => $value);
            is [$pool->start->get], [], 'startup makes no test call';
            my $job = $pool->call(args => []);
            my $stop = $pool->stop;
            is [$job->await->failure], [match($error), 'init'];
            is [$stop->get], [];
            is $pool->workers, 0;
        }
    };
}

subtest 'fork setup precedes application load and is isolated' => sub {
    local $ENV{PARENT_ONLY} = 'parent';
    my $env = { NAMED_WORKER => 'worker' };
    my $pool = $class->new(@named, func => 'environment', setup => [env => $env]);
    $env->{NAMED_WORKER} = 'late';
    is [$pool->call(args => [])->get], ['worker', undef];
    is $ENV{PARENT_ONLY}, 'parent';
    $pool->configure(setup => [env => { NAMED_WORKER => 'new' }])->get;
    is [$pool->call(args => [])->get], ['new', undef];
    $pool->stop->get;

    my $broken = $class->new(code => sub { die 'must not run' },
        setup => [chdir => 't/named.t']);
    is (($broken->call(args => [])->await->failure)[1], 'worker');
    $broken->stop->get;
};

# Each launch holds only its first send. Fail if an argument overtakes it.
sub controlled {
    my ($test) = @_;
    my @workers;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        my ($class, %launch) = @_;
        is [@launch{qw(module func)}], ['NamedWorker', 'report'];
        die "unexpected launch\n" if @workers > 4;
        push @workers, PoolWorker->new;
        return $workers[-1];
    };
    local *Future::IO::Function::Worker::send_encoded = sub {
        my ($worker, $packet) = @_;
        ++$worker->{writes};
        return $worker->{config} = Future->new unless $worker->{config};
        die "overlapping sends\n" unless $worker->{config}->is_done;
        return Future->done;
    };
    $test->(\@workers);
}

subtest 'minimum writes gate availability on start, resize and restart' => sub {
    controlled(sub {
        my ($workers) = @_;
        my $pool = $class->new(@named, min_workers => 1, max_workers => 3);
        my $send = \&Future::IO::Function::Worker::send_encoded;
        no warnings 'redefine';
        local *Future::IO::Function::Worker::send_encoded = sub {
            is $pool->workers_idle, 0, 'the first write starts with no slot available'
                if @$workers == 1;
            return $send->(@_);
        };
        my $start = $pool->start;
        $pool->start->cancel;
        my $withdrawn = $pool->call(args => []);
        $withdrawn->cancel;
        is [$pool->workers, $pool->workers_busy, $pool->workers_idle], [1, 0, 0];
        ok !$start->is_ready;
        $workers->[0]{config}->done;
        is [$start->get], [];
        is $workers->[0]{writes}, 1;
        my $resize = $pool->configure(min_workers => 2);
        is [$pool->workers, $pool->workers_idle], [2, 1];
        ok !$resize->is_ready;
        $workers->[1]{config}->done;
        is [$resize->get], [];
        my $restart = $pool->restart;
        $_->collect for @$workers[0, 1];
        $workers->[3]{config}->done;
        ok !$restart->is_ready;
        $workers->[2]{config}->done;
        is [$restart->get], [];
        is $pool->workers_idle, 2;
        my $stop = $pool->stop;
        $_->collect for @$workers[2, 3];
        is [$stop->get], [];
    });
};

subtest 'minimum write failure rolls back before demand gets a fresh worker' => sub {
    controlled(sub {
        my ($workers) = @_;
        my $pool = $class->new(max_workers => 1, @named, min_workers => 1);
        my $start = $pool->start;
        my $job = $pool->call(args => []);
        $workers->[0]{config}->fail('write failed', 'io');
        is $workers->[0]{writes}, 1;
        ok !$start->is_ready && !$job->is_ready;
        $workers->[0]->collect;
        is [$start->failure], [match(qr/write failed/), 'worker'];
        is $pool->workers_busy, 1;
        $workers->[1]{config}->done;
        $workers->[1]->answer('reply');
        is [$job->get], ['reply'];
        my $stop = $pool->stop;
        $workers->[1]->collect;
        is [$stop->get], [];
    });
};

subtest 'a loss while another startup write is pending aborts that pass' => sub {
    controlled(sub {
        my ($workers) = @_;
        my $pool = $class->new(@named, min_workers => 2);
        my $start = $pool->start;
        $workers->[0]{config}->done;
        $workers->[0]->collect;
        is scalar @$workers, 2, 'no retry during startup';
        ok !$start->is_ready;
        $workers->[1]{config}->done;
        $workers->[1]->collect;
        is (($start->failure)[1], 'worker');
        is [$pool->stop->get], [];
    });
};

subtest 'an unattended configuration failure warns once and suspends replacement' => sub {
    controlled(sub {
        my ($workers) = @_;
        my $pool = $class->new(max_workers => 1, @named, min_workers => 1);
        my $start = $pool->start;
        $workers->[0]{config}->done;
        $start->get;
        $workers->[0]->collect;
        is $pool->workers_idle, 0;
        my @warnings;
        local $SIG{__WARN__} = sub { push @warnings, [$_[0], $pool->workers_idle] };
        {
            $workers->[1]{config}->fail('write failed', 'io');
            $workers->[1]{exit}->fail('worker exited', 'worker');
            $workers->[1]->collect;
        }
        is \@warnings, [[match(qr/write failed/), 0]], 'failure is visible before the warning';
        is scalar @$workers, 2;
        is $pool->workers, 0;
        is [$pool->stop->get], [];
    });
};

for my $mode (qw(idle cancel reply failure)) {
    subtest "dropping the owner during a replacement write ($mode)" => sub {
        controlled(sub {
            my ($workers) = @_;
            my $pool = $class->new(max_workers => 1, @named, min_workers => 1);
            my $start = $pool->start;
            $workers->[0]{config}->done;
            $start->get;
            $workers->[0]->collect;
            my $replacement = $workers->[1];
            my $job = $mode eq 'idle' ? undef : $pool->call(args => []);
            is [$pool->workers_busy, $pool->workers_idle], [0, 0];
            my $weak = $pool;
            weaken($weak);
            undef $pool;
            ok defined $weak, 'queued work keeps the pool alive' if $job;
            $job->cancel if $mode eq 'cancel';
            if (!$job || $job->is_cancelled) {
                ok !defined $weak, 'an unused replacement has no claim on the pool';
                $replacement->{config}->done;
                is $replacement->{writes}, 1;
                return;
            }
            if ($mode eq 'failure') {
                is warnings { $replacement->{config}->fail('write failed', 'io') },
                    [match qr/write failed/];
                $replacement->collect;
                $replacement = $workers->[2];
                ok $replacement, 'demand launches after the failed replacement' or return;
            }
            $replacement->{config}->done;
            ok $replacement->{reply}, 'the queued request reached the available worker' or return;
            $replacement->answer(42);
            is [$job->get], [42];
            ok !defined $weak, 'the completed Future releases the pool';
        });
    };
}

subtest 'stop supersedes minimum startup and waits for the pending write' => sub {
    controlled(sub {
        my ($workers) = @_;
        my $pool = $class->new(max_workers => 1, @named, min_workers => 1);
        my $start = $pool->start;
        my $stop = $pool->stop;
        is (($start->failure)[1], 'stopped');
        ok !$stop->is_ready;
        $workers->[0]{config}->done;
        is $workers->[0]{stops}, 1;
        ok !$stop->is_ready;
        $workers->[0]->collect;
        is [$stop->get], [];
    });
};

for my $fail (0, 1) {
    subtest "assigned write owns its exchange through shutdown (failure $fail)" => sub {
        controlled(sub {
            my ($workers) = @_;
            my $pool = $class->new(min_workers => 0, max_workers => 1, @named, max_worker_calls => 2);
            my $job = $pool->call(args => [1]);
            my $worker = $workers->[0];
            is [$pool->workers, $pool->workers_busy, $pool->workers_idle], [1, 1, 0];
            my $next;
            unless ($fail) {
                $job->cancel;
                $next = $pool->call(args => [2]);
            }
            my $stop = $pool->stop;
            $pool->stop->cancel;
            is $worker->{writes}, 1;
            ok !$stop->is_ready;
            if ($fail) {
                $worker->{config}->fail('cannot configure', 'io');
                is [$job->failure], [match(qr/cannot configure/), 'worker'];
                is $worker->{writes}, 1;
            } else {
                $worker->{config}->done;
                is $worker->{writes}, 2;
                $worker->answer('first');
                ok !$next->is_ready && $job->is_cancelled;
                is $worker->{writes}, 3;
                $worker->answer('second');
                is [$next->get], ['second'];
            }
            is $worker->{stops}, 1;
            ok !$stop->is_ready;
            $worker->collect;
            is [$stop->get], [];
            is scalar @$workers, 1;
        });
    };
}

done_testing;
