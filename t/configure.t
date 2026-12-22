use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use PoolWorker;
use Future::IO::Function;

alarm 30;
my $class = 'Future::IO::Function';

subtest 'cold changes are lazy and validate the merged settings' => sub {
    my $pool = $class->new(code => sub { die 'original' });
    my $count;
    {
        local $Future::IO::IMPL = 'Local::NoBackend';
        is [$pool->configure->get], [];
        is [$pool->configure(
            code => sub { ++$count }, init_code => sub { $count = 10 },
            min_workers => 2, max_workers => 2,
        )->get], [];
    }
    is $pool->workers, 0;
    like dies { $pool->configure('only') }, qr/pairs/;
    for my $key (qw(codec max_frame_size keep_fds model typo)) {
        like dies { $pool->configure($key => 1) }, qr/$key/;
    }
    for my $bad (
        [min_workers => 3], [max_workers => 1], [idle_timeout => -2],
        [max_worker_calls => 0], [exit_on_die => []], [init_code => 1], [code => 1],
    ) {
        like dies { $pool->configure(code => sub { 'bad' }, @$bad) },
            qr/min_workers|max_workers|idle_timeout|max_worker_calls|exit_on_die|code/;
    }
    $pool->start->get;
    is $pool->workers_idle, 2;
    is scalar $pool->call(args => [])->get, 11;
    like dies { $pool->configure(code => sub { 'bad' }, max_workers => 1) }, qr/max_workers/;
    is scalar $pool->call(args => [])->get, 12;
    is [$pool->configure(init_code => sub { $count = 20 })->get], [];
    is scalar $pool->call(args => [])->get, 21;
    $pool->stop->get;
};

{
    package Local::Configure;
    sub STORABLE_freeze { $_[0]{hook}->() if $_[0]{hook}; return 'captured' }
    sub STORABLE_thaw   { $_[0]{value} = $_[2] }
}

subtest 'initializer freeze cannot silently overwrite a nested change' => sub {
    my $pool = $class->new(max_workers => 1, module => 'NamedWorker', func => 'report', codec => 'Storable');
    my $nested;
    my $arg = bless { hook => sub { $nested = $pool->configure(max_workers => 3) } },
        'Local::Configure';
    is [$pool->configure(init_func => ['init', $arg])->get], [];
    is (($nested->failure)[1], 'busy', 'outer validation owns the change');
    like dies { $pool->configure(min_workers => 2) }, qr/max_workers/;
    is [$pool->configure(max_workers => 3, min_workers => 2)->get], [], 'guard released';
    my ($result) = $pool->call(args => [])->get;
    is $result->{value}, 'captured';
    $pool->stop->get;
};

subtest 'nested validation still rejects malformed options without reentering the codec' => sub {
    my $pool = $class->new(module => 'NamedWorker', func => 'report', codec => 'Storable');
    my (@errors, $nested, $rename);
    my $inner = bless { hook => sub { die "recursive freeze\n" } }, 'Local::Configure';
    my $outer = bless { hook => sub {
        for my $bad ([max_workers => 0], [model => 'spawn'], [init_func => []],
                     [func => 'main::bad'], [setup => [bad => 1]]) {
            eval { $pool->configure(@$bad) };
            push @errors, $@;
        }
        $nested = $pool->configure(init_func => ['init', $inner]);
        no warnings 'redefine';
        local *Future::IO::Channel::_decode = sub { die "recursive thaw\n" };
        $rename = $pool->configure(func => 'reversed');
    } }, 'Local::Configure';
    is [$pool->configure(init_func => ['init', $outer])->get], [];
    is \@errors, [map { match(qr/$_/) } qw(max_workers model init_func func setup)];
    is (($nested->failure)[1], 'busy');
    is (($rename->failure)[1], 'busy');
    is $pool->workers, 0;
    $pool->stop->get;
};

subtest 'switching worker forms replaces the old initializer atomically' => sub {
    my $pool = $class->new(code => sub { 'old' }, init_code => sub { die 'old init' });
    my $arg = { label => 'first' };
    {
        local $Future::IO::IMPL = 'Local::NoBackend';
        is [$pool->configure(module => 'NamedWorker', func => 'report',
            init_func => ['init', $arg])->get], [];
    }
    $arg->{label} = 'later';
    $pool->configure(idle_timeout => 30)->get;
    is [$pool->call(args => [])->get], [{label => 'first'}, 1];
    like dies { $pool->configure(code => sub {}, func => 'report') }, qr/code/;
    like dies { $pool->configure(init_code => sub {}) }, qr/init_code/;
    like dies { $pool->configure(init_func => []) }, qr/init_func/;
    like dies { $pool->configure(func => 'main::wrong') }, qr/func/;
    is [$pool->call(args => [])->get], [{label => 'first'}, 2], 'invalid updates left the worker alone';
    my $old = $pool->call(args => []);
    my $restart = $pool->configure(func => 'reversed');
    my $new = $pool->call(args => []);
    is [$restart->get], [];
    is [$old->get], [{label => 'first'}, 3];
    is [$new->get], [1, {label => 'first'}], 'a partial change kept the captured initializer';
    is [$pool->configure(code => sub { 'callback' })->get], [];
    is [$pool->call(args => [])->get], ['callback'];
    like dies { $pool->configure(init_func => 'init') }, qr/init_func/;
    like dies { $pool->configure(func => 'report') }, qr/module/;
    $pool->configure(module => 'NamedWorker', func => 'report')->get;
    is [$pool->call(args => [])->get], [undef, 1], 'the old initializer is gone';
    $pool->stop->get;

    my $spawn = $class->new(model => 'spawn', module => 'List::Util', func => 'sum');
    like dies { $spawn->configure(code => sub {}) }, qr/spawn/;
    like dies { $spawn->configure(setup => []) }, qr/spawn/;
    is scalar $spawn->call(args => [1,2])->get, 3;
    $spawn->stop->get;
};

subtest 'a live shrink retires surplus busy workers and waits for collection' => sub {
    my @workers;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        push @workers, PoolWorker->new;
        return $workers[-1];
    };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = $class->new(code => sub {});
    $pool->start->get;
    is [$pool->configure(min_workers => 3, max_workers => 3)->get], [];
    is $pool->workers_idle, 3;
    my ($a, $b, $c) = map { $pool->call(args => []) } 1..3;
    my $resize = $pool->configure(min_workers => 1, max_workers => 1);
    my $start = $pool->start;
    is (($pool->configure(idle_timeout => 5)->failure)[1], 'busy');
    is (($pool->restart->failure)[1], 'busy');
    my $queued = $pool->call(args => []);
    $workers[0]->answer(1);
    $workers[1]->answer(2);
    is [$pool->workers, $pool->workers_busy, $pool->workers_idle], [3, 1, 0];
    is [map { $_->{stops} } @workers], [1, 1, undef];
    $workers[1]->collect;
    ok !$start->is_ready && !$resize->is_ready;
    $workers[0]->collect;
    is [$resize->get, $start->get], [];
    $workers[2]->answer(3);
    $workers[2]->answer(4);
    is [$a->get, $b->get, $c->get, $queued->get], [1..4];
    is scalar @workers, 3, 'no extra launch';
    my $stop = $pool->stop;
    $workers[2]->collect;
    is [$stop->get], [];
};

for my $lower_limit (0, 1) {
    subtest $lower_limit ? 'a shrink accounts for a newly scheduled retirement'
                         : 'a shrink accounts for an assigned last call' => sub {
        my @workers;
        no warnings 'redefine';
        local *Future::IO::Function::Worker::new = sub {
            die "unnecessary launch\n" if @workers >= 3;
            push @workers, PoolWorker->new;
            return $workers[-1];
        };
        local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
        my $pool = $class->new(code => sub {}, min_workers => 3,
            max_worker_calls => $lower_limit ? 3 : 2);
        my $first = $pool->call(args => []);
        $workers[0]->answer(1);
        my $last = $pool->call(args => []);
        my $other = $pool->call(args => []);
        my $resize = $pool->configure(min_workers => 2, max_workers => 2, max_worker_calls => 2);
        is $pool->workers_idle, 1, 'healthy idle slot preserved';
        $workers[1]->answer(3);
        is $pool->workers_idle, 2, 'healthy busy slot preserved after its reply';
        $workers[0]->answer(2);
        is $pool->workers, 3, 'the retiring worker still occupies its slot';
        ok !$resize->is_ready;
        $_->collect for grep { $_->{stops} } @workers;
        is [$resize->get], [];
        is $pool->workers_idle, 2;
        is [$first->get, $last->get, $other->get], [1..3];
        my $stop = $pool->stop;
        $_->collect for @workers[1, 2];
        is [$stop->get], [];
    };
}

subtest 'the next assignment owns the new policies' => sub {
    my $count = 0;
    my $pool = $class->new(min_workers => 0, max_workers => 1, code => sub { die ['failed', 'app', ++$count] });
    my $first = $pool->call(args => []);
    is [$pool->configure(exit_on_die => 1)->get], [];
    my $second = $pool->call(args => []);
    is [$first->await->failure], ['failed', 'app', 1];
    is [$second->await->failure], ['failed', 'app', 2], 'first failure reused the worker';
    $pool->configure(exit_on_die => 0, max_worker_calls => 2)->get;
    my $third = $pool->call(args => []);
    is [$third->await->failure], ['failed', 'app', 1];
    my $fourth = $pool->call(args => []);
    $pool->configure(max_worker_calls => 5)->get;
    is [$fourth->await->failure], ['failed', 'app', 2];
    is [$pool->call(args => [])->await->failure], ['failed', 'app', 1], 'raising limit kept assigned retirement';
    is [$pool->configure(max_worker_calls => 1)->get], [];
    is $pool->workers, 0, 'lower limit retires before reuse and waits for collection';
    $pool->stop->get;
};

subtest 'policy changes leave failed refill suspended' => sub {
    my $worker = PoolWorker->new;
    my $attempts = 0;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        die "replacement failed\n" if $attempts++;
        return $worker;
    };
    my $pool = $class->new(code => sub {}, min_workers => 1);
    $pool->start->get;
    is warnings { $worker->collect }, [match qr/replacement failed/];
    is [$pool->configure(exit_on_die => 1)->failure], [];
    is $attempts, 2;
    $pool->stop->get;
};

subtest 'an unrelated change does not wait for an assigned last call' => sub {
    my $worker = PoolWorker->new;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub { $worker };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = $class->new(min_workers => 0, max_workers => 1, code => sub {}, max_worker_calls => 1);
    my $call = $pool->call(args => []);
    my $config = $pool->configure(exit_on_die => 1);
    ok $config->is_done;
    $worker->answer(1);
    $worker->collect;
    is [$config->get, $call->get], [1];
    $pool->stop->get;
};

subtest 'timer replacement, disabling, restart and shrinking an idle pool' => sub {
    my $pool = $class->new(code => sub { 1 }, min_workers => 2);
    my @timers;
    my $sleep = \&Future::IO::sleep;
    no warnings 'redefine';
    local *Future::IO::sleep = sub {
        return $sleep->(@_) unless $_[1] == 10 || $_[1] == 20;
        push @timers, Future->new;
        return $timers[-1];
    };
    $pool->start->get;
    $pool->configure(min_workers => 0, idle_timeout => 10)->get;
    is scalar @timers, 1;
    $pool->configure(exit_on_die => 1)->get;
    ok !$timers[0]->is_ready, 'a policy change preserves the running countdown';
    $pool->configure(idle_timeout => 20)->get;
    ok $timers[0]->is_cancelled;
    $pool->configure(idle_timeout => undef)->get;
    ok $timers[1]->is_cancelled;
    $pool->configure(max_workers => 1, idle_timeout => 10)->get;
    is $pool->workers_idle, 1;
    is scalar @timers, 3;
    my $restart = $pool->restart;
    ok $timers[2]->is_cancelled;
    is (($pool->configure(exit_on_die => 1)->failure)[1], 'busy');
    is [$restart->get], [];
    is $pool->workers, 0;
    $pool->stop->get;
};

done_testing;
