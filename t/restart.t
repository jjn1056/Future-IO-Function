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

subtest 'a cold restart warms once even when another restart joins it' => sub {
    my $worker = PoolWorker->new;
    my $pool = $class->new(code => sub {}, min_workers => 1);
    my $again;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        $again = $pool->restart;
        return $worker;
    };
    is [$pool->restart->get], [];
    ok $again->is_done;
    is $pool->workers_idle, 1;
    my $stop = $pool->stop;
    $worker->collect;
    $stop->get;
};

subtest 'a restart drains earlier calls before copying parent state' => sub {
    pipe(my $gate, my $release) or die $!;
    my $value = 1;
    my $pool = $class->new(
        min_workers => 0, max_workers => 1,
        keep_fds => [$gate],
        code => sub {
            sysread($gate, my $byte, 1) == 1 or die 'no byte' if @_;
            return $value;
        },
    );
    my $first = $pool->call(args => ['wait']);
    my $second = $pool->call(args => []);
    $value = 2;
    my $restart = $pool->restart;
    my $start = $pool->start;
    my @weak;
    for (1..100) {
        my $other = $pool->restart;
        push @weak, $other;
        weaken $weak[-1];
        $other->cancel;
    }
    is scalar(grep { defined } @weak), 0, 'cancelled restart waiters released';
    my $again = $pool->restart;
    my $later = $pool->call(args => [], priority => 10);
    is $pool->workers, 1;
    ok !$restart->is_ready && !$start->is_ready && !$again->is_ready;
    syswrite($release, 'x') == 1 or die $!;
    is [$restart->get, $again->get, $start->get], [];
    ok $first->is_done && $second->is_done;
    is [$first->get, $second->get, $later->get], [1, 1, 2];
    for (3..5) {
        $value = $_;
        is [$pool->restart->get], [];
        is $pool->workers, 0, 'zero minimum remains lazy';
        is scalar $pool->call(args => [])->get, $value;
    }
    $pool->stop->get;
};

{
    package Local::Restart;
    sub STORABLE_freeze { $_[0]{hook}->(); return 'x' }
    sub STORABLE_thaw   {}
}

for my $fail (0, 1) {
    subtest "the first reservation precedes a callback change (freeze failure $fail)" => sub {
        my $pool = $class->new(min_workers => 0, max_workers => 1, codec => 'Storable', code => sub { 'old' });
        my ($change, $later, $workers);
        my $arg = bless { hook => sub {
            $change = $pool->configure(code => sub { 'new' }, min_workers => 1);
            $later = $pool->call(args => [], priority => 5);
            $workers = $pool->workers;
            die "freeze failed\n" if $fail;
        } }, 'Local::Restart';
        my $first = $pool->call(args => [$arg]);
        is $workers, 0, 'no fork during preparation';
        is [$change->get], [];
        if ($fail) {
            is [$first->failure], [match(qr/freeze failed/), 'encode'];
        }
        else {
            is scalar $first->get, 'old';
        }
        is scalar $later->get, 'new';
        $pool->stop->get;
    };
}

subtest 'stop during a live change still retires a worker already at the limit' => sub {
    my $count = 0;
    my $pool = $class->new(min_workers => 0, max_workers => 1, codec => 'Storable', code => sub { ++$count });
    is scalar $pool->call(args => [])->get, 1;
    my ($resize, $stop);
    my $arg = bless { hook => sub {
        $resize = $pool->configure(max_worker_calls => 1);
        $stop = $pool->stop;
    } }, 'Local::Restart';
    my $last = $pool->call(args => [$arg]);
    is [$stop->get], [];
    is (($resize->failure)[1], 'stopped');
    is scalar $last->get, 1, 'remaining demand used a fresh worker';
};

subtest 'old demand may replace a worker but never overlap collection' => sub {
    my @workers;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub {
        push @workers, PoolWorker->new;
        return $workers[-1];
    };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
    my $pool = $class->new(max_workers => 1, code => sub {}, min_workers => 1, max_worker_calls => 1);
    my ($first, $second) = map { $pool->call(args => []) } 1..2;
    my $restart = $pool->restart;
    my $later = $pool->call(args => [], priority => 9);
    my $urgent;
    $restart->on_done(sub {
        is $pool->workers_busy, 1, 'the held call already owns the replacement';
        $urgent = $pool->call(args => [], priority => 10);
    });
    $workers[0]->answer('A');
    is scalar @workers, 1;
    $workers[0]->collect;
    is $pool->workers_busy, 1;
    $workers[1]->answer('B');
    is scalar @workers, 2;
    ok !$restart->is_ready && !$later->is_ready;
    is scalar $second->get, 'B';
    $workers[1]->collect;
    is scalar @workers, 3;
    is [$restart->get], [], 'restart does not await later replies';
    $workers[2]->answer('C');
    ok $later->is_done && !$urgent->is_ready, 'a restart observer cannot jump the assignment';
    my $stop = $pool->stop;
    $workers[2]->collect;
    $workers[3]->answer('D');
    $workers[3]->collect;
    is [$first->get, $later->get, $urgent->get], ['A', 'C', 'D'];
    $stop->get;
};

for my $initial (0, 1) {
    subtest $initial ? 'failed initial startup fails a waiting restart'
                     : 'failed replacement leaves the selected callback in force' => sub {
        my $partial = PoolWorker->new;
        my $pool = $class->new(min_workers => 2, code => sub { 'initial' });
        $pool->start->get unless $initial;
        my ($start, $restart, $held);
        my $attempts = 0;
        my $rollback = $pool->_new_future;
        {
            no warnings 'redefine';
            local *Future::IO::Function::Worker::new = sub {
                return $partial unless $attempts++;
                $rollback->done;
                die "launch refused\n";
            };
            $start = $pool->start if $initial;
            is (($pool->configure(exit_on_die => 1)->failure)[1], 'busy') if $initial;
            $restart = $initial ? $pool->restart : $pool->configure(code => sub { 'new' });
            $held = $pool->call(args => []);
            $rollback->get;
            is $partial->{stops}, 1;
            ok !$restart->is_ready && !$held->is_ready;
        }
        my @order;
        $start->on_fail(sub { push @order, 'start' }) if $initial;
        $restart->on_fail(sub { push @order, 'restart' });
        my $another = $pool->start;
        $partial->collect;
        is [$restart->failure], [match(qr/launch refused/), 'worker'];
        is [$another->failure], [$restart->failure];
        is [$start->failure], [$restart->failure] if $initial;
        is \@order, [qw(start restart)] if $initial;
        is scalar $held->get, $initial ? 'initial' : 'new', 'ordinary demand resumed';
        $pool->stop->get;
    };
}

done_testing;
