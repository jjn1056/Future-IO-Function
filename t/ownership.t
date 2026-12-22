use v5.26;
use strict;
use warnings;
use Test2::V0;
use Scalar::Util qw(weaken);
use lib 't/lib';
use Driver;
use PoolWorker;
use Future::IO::Function;
use Future::Selector 0.05;

alarm 20;

subtest 'one selector owns concurrent work, including retirement' => sub {
    my (@workers, @selectors, @waits, @pins);
    my $new = Future::Selector->can('new');
    my $select = Future::Selector->can('select');
    my $retain = Future->can('retain');
    no warnings qw(once redefine);
    local *Future::Selector::new = sub {
        my $selector = $new->(@_);
        push @selectors, $selector;
        weaken $selectors[-1];
        return $selector;
    };
    local *Future::Selector::select = sub {
        my $next = $select->(@_);
        push @waits, $next;
        weaken $waits[-1];
        return $next;
    };
    local *Future::retain = sub {
        push @pins, scalar caller if caller eq 'Future::IO::Function';
        goto &$retain;
    };
    local *Future::IO::Function::Worker::new = sub {
        push @workers, PoolWorker->new;
        return $workers[-1];
    };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };

    my $pool = Future::IO::Function->new(min_workers => 0, code => sub {}, max_workers => 2);
    my ($one, $two) = ($pool->call(args => []), $pool->call(args => []));
    is scalar @selectors, 1, 'two concurrent calls share an owner';
    $workers[0]{reply}->fail("read error\n", 'io');
    is (($one->failure)[1], 'worker', 'a lost reply stays local');
    ok !$two->is_ready, 'the sibling keeps its assignment';
    $workers[1]->answer(2);
    is [$two->get], [2];
    ok defined $waits[-1], 'still waiting on failed worker cleanup';
    $workers[0]->collect;
    is scalar(grep { defined } @waits), 0, 'no outstanding selection while idle';

    my $next = $pool->call(args => []);
    my $shutdown = $pool->stop;
    $workers[1]->answer(3);
    ok !$shutdown->is_ready, 'the reply does not finish shutdown';
    $workers[1]->collect;
    is [$next->get, $shutdown->get], [3];
    is scalar @selectors, 1, 'a later call reuses the selector';
    undef $pool;
    ok !defined $selectors[0], 'no remaining activity';
    is \@pins, [], 'no independently retained exchange or join';
};

subtest 'an abandoned assignment still reports a failure and collects once' => sub {
    my $worker = PoolWorker->new;
    no warnings qw(once redefine);
    local *Future::IO::Function::Worker::new = sub { $worker };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = Future::IO::Function->new(min_workers => 0, max_workers => 1, code => sub {}, max_worker_calls => 1);
    my $job = $pool->call(args => []);
    $job->cancel;
    weaken $pool;
    is warnings { $worker->{reply}->done(['e', 'declined', 'transaction']) },
        [match qr/Abandoned worker call failed: declined/];
    is $worker->{stops}, 1;
    $worker->collect;
    ok !defined $pool, 'collection releases the last owner';
};

subtest 'an application callback exception cannot lose a sibling' => sub {
    my @workers;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        push @workers, PoolWorker->new;
        return $workers[-1];
    };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = Future::IO::Function->new(min_workers => 0, code => sub {}, max_workers => 2);
    my ($first, $second) = ($pool->call(args => []), $pool->call(args => []));
    $first->on_done(sub { die "caller failed\n" });
    my $stop = $pool->stop;
    like dies { $workers[0]->answer(1) }, qr/caller failed/;
    $workers[1]->answer(2);
    $_->collect for @workers;
    ok $second->is_done, 'sibling still received its reply';
    ok $stop->is_done, 'cleanup still reached the pool';
};

subtest 'a cancelled worker write cannot strand a caller' => sub {
    my $worker = PoolWorker->new;
    my $write = Future->new;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub { $worker };
    local *Future::IO::Function::Worker::send_encoded = sub { $write };
    my $pool = Future::IO::Function->new(min_workers => 0, max_workers => 1, code => sub {});
    my $call = $pool->call(args => []);
    my $stop = $pool->stop;
    $write->cancel;
    ok $call->is_failed, 'loss reaches the affected call';
    is (($call->failure)[1], 'worker');
    $worker->collect;
    ok $stop->is_done, 'cleanup still completes';
};

subtest 'the pool owns a failed launch until collection' => sub {
    my ($status, $wait) = (Future->new, Future->new);
    my @pins;
    my $retain = Future->can('retain');
    no warnings qw(once redefine);
    local *Future::retain = sub {
        push @pins, scalar caller if caller =~ /^Future::IO::(?:Routine|Function)/;
        goto &$retain;
    };
    local *Future::IO::Routine::_Fork::launch = sub {
        return { launch_error => "gate failed\n", pid => 43, wait => $wait, status => $status };
    };
    my $pool = Future::IO::Function->new(min_workers => 0, max_workers => 1, code => sub {});
    my $job = $pool->call(args => []);
    like scalar $job->failure, qr/gate failed/;
    my $stop = $pool->stop;
    undef $pool;
    $status->done(undef);
    ok !$stop->is_ready, 'the registered PID still counts';
    $wait->done(0);
    ok $stop->is_done, 'the selector collected the failed launch';
    is \@pins, [], 'a handled launch failure has an owner';
};

done_testing;
