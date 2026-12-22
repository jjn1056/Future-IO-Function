use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO::Channel ();
use Future::IO::Function;
use POSIX ();

alarm 30;

subtest 'constructor rejects invalid pool settings' => sub {
    my $class = 'Future::IO::Function';
    like dies { $class->new }, qr/code/;
    like dies { $class->new(code => sub {}, typo => 1) }, qr/typo/;
    for my $key (qw(max_workers max_worker_calls)) {
        for my $value (0, -1, 'two', 1.5) {
            like dies { $class->new(code => sub {}, $key => $value) }, qr/$key/;
        }
    }
    like dies { $class->new(code => sub {}, init_code => 1) }, qr/init_code/;
    like dies { $class->new(code => sub {}, codec => 'typo') }, qr/codec/;
    like dies { $class->new(code => sub {}, 'extra') }, qr/pairs/;
    for my $limit (undef, 0, -1, 1.5, 'two', 4_294_967_296) {
        like dies { $class->new(code => sub {}, max_frame_size => $limit) }, qr/max_frame_size/;
    }
    pipe(my $read, my $write) or die $!;
    close $read;
    for my $bad (undef, $write, [fileno $write], [$read]) {
        like dies { $class->new(code => sub {}, keep_fds => $bad) }, qr/keep_fds/;
    }
};

subtest 'a single worker snapshots arguments while calls queue' => sub {
    my $count;
    my $fn = Future::IO::Function->new(
        max_workers => 1,
        init_code => sub { $count = 100 },
        code => sub { return ($$, ++$count, @_) },
    );
    is $fn->workers, 0, 'lazy startup';
    my $first = $fn->call(args => ['first']);
    my $data = { n => 7 };
    my $second = $fn->call(args => [$data]);
    $data->{n} = 99;
    my $third = $fn->call(args => ['third']);
    is $fn->workers_busy, 1;
    my ($pid, @rest) = $first->get;
    isnt $pid, $$, 'executed in a worker';
    is \@rest, [101, 'first'];
    is [$second->get], [$pid, 102, {n => 7}];
    is [$third->get], [$pid, 103, 'third'];
    is $fn->workers_idle, 1;
    is $count, undef, 'init_code only ran in the child';
    $fn->stop->get;
    is $fn->workers, 0;
    is waitpid($pid, POSIX::WNOHANG()), -1, 'already reaped';
};

subtest 'two workers can finish out of order without blocking the loop' => sub {
    pipe(my $read, my $write) or die $!;
    my $fn = Future::IO::Function->new(
        max_workers => 2,
        keep_fds => [$read],
        code => sub {
            if ($_[0]) {
                sysread($read, my $byte, 1) == 1 or die 'no byte';
            }
            return $$;
        },
    );
    my $slow = $fn->call(args => [1]);
    my $fast = $fn->call(args => [0]);
    my $more = $fn->call(args => [0]);
    is $fn->workers_busy, 2, 'bounded concurrency';
    my $pid = $fast->get;
    is scalar $more->get, $pid, 'first free worker handles the backlog';
    ok !$slow->is_ready, 'a blocked call has not tied up the loop';
    syswrite($write, 'x') or die $!;
    isnt scalar $slow->get, $pid;
    $fn->stop->get;
};

subtest 'a cancelled queued call never runs and a running one still finishes' => sub {
    my @seen;
    my $fn = Future::IO::Function->new(max_workers => 1, code => sub { push @seen, @_; return @seen });
    my $running = $fn->call(args => [1]);
    my $queued = $fn->call(args => [2]);
    my $last = $fn->call(args => [3]);
    $running->cancel;
    $queued->cancel;
    my $stop = $fn->stop;
    ok !$stop->is_ready, 'accepted work is still outstanding';
    $stop->cancel;
    my $late = $fn->call(args => [4]);
    ok $late->is_failed;
    like scalar $late->failure, qr/stop/i;
    $fn->stop->get;
    is [$last->get], [1, 3], 'stop drains accepted work exactly once';
    ok $running->is_cancelled && $queued->is_cancelled;
    is $fn->workers, 0;
};

subtest 'a failed job leaves the next call usable' => sub {
    my $fn = Future::IO::Function->new(max_workers => 1, code => sub {
        die "broken\n" if $_[0] == 1;
        die ['write failed', 'storage', 27] if $_[0] == 2;
        die ['0', 'storage'] if $_[0] == 3;
        return $$;
    });
    my $pid = $fn->call(args => [0])->get;
    is [$fn->call(args => [1])->await->failure], ["broken", 'error'];
    is [$fn->call(args => [2])->await->failure], ['write failed', 'storage', 27];
    my ($message, $category) = $fn->call(args => [3])->await->failure;
    is $category, 'error', 'false exception cannot reach Future->fail';
    like $message, qr/invalid.*failure/i, 'explain the malformed exception';
    is scalar $fn->call(args => [0])->get, $pid, 'ordinary exceptions do not kill the worker';
    $fn->stop->get;
};

subtest 'a worker lost mid-call is replaced without retrying its side effects' => sub {
    my $fn = Future::IO::Function->new(max_workers => 1, code => sub { POSIX::_exit(9) if $_[0]; return $$ });
    my $pid = $fn->call(args => [0])->get;
    my $dead = $fn->call(args => [1]);
    my $next = $fn->call(args => [0]);
    $dead->await;
    ok $dead->is_failed;
    is(($dead->failure)[1], 'worker');
    isnt scalar $next->get, $pid;
    $fn->stop->get;
    is waitpid($pid, POSIX::WNOHANG()), -1;
};

subtest 'recycle workers after a bounded number of calls' => sub {
    my $fn = Future::IO::Function->new(max_workers => 1, code => sub { $$ }, max_worker_calls => 2);
    my @calls = map { $fn->call(args => []) } 1..3;
    $fn->stop->get;
    my @pids = map { scalar $_->get } @calls;
    is $pids[0], $pids[1];
    isnt $pids[0], $pids[2];
    is $fn->workers, 0;
};

subtest 'a failing initializer reports its error and does not spin' => sub {
    my $fn = Future::IO::Function->new(max_workers => 1, init_code => sub { die "bad init\n" }, code => sub { 5 });
    my $f = $fn->call(args => []);
    like scalar $f->await->failure, qr/bad init/;
    is (($f->failure)[1], 'init', 'preserves init category');
    $fn->stop->get;
    is $fn->workers, 0;
};

subtest 'failure counts toward the worker call limit' => sub {
    my $fn = Future::IO::Function->new(
        max_workers => 1,
        max_worker_calls => 2,
        code => sub { die "last call\n" if @_; return $$ },
    );
    my $pid = $fn->call(args => [])->get;
    my $failed = $fn->call(args => ['fail']);
    my $next = $fn->call(args => []);
    is [$failed->await->failure], ["last call", 'error'];
    isnt scalar $next->get, $pid, 'failed call exhausted the worker limit';
    $fn->stop->get;
};

subtest 'a malformed reply retires the worker' => sub {
    for my $reply (['unknown', 'unexpected', 'bogus'], ['retire', 'oops', 'error'],
                   ['retire', 'oops', 'init', 1], ['retire', {}, 'init'],
                   ['fail', '0'], ['fail'], [], 'invalid') {
        # A replacement could already be idle by the time await returns.
        my $fn = Future::IO::Function->new(
            min_workers => 0, max_workers => 1, code => sub { 'ok' },
        );
        no warnings 'redefine';
        local *Future::IO::Function::_Worker::runloop = sub {
            my ($code, $in, $out) = @_;
            $out->send($reply) while defined $in->recv;
        };
        is (($fn->call(args => [])->await->failure)[1], 'worker', 'invalid reply fails the assigned call');
        is $fn->workers_idle, 0, 'invalid reply never leaves an idle worker';
        $fn->stop->get;
    }
};

subtest 'a write error cannot send a second frame' => sub {
    my $fn = Future::IO::Function->new(max_workers => 1, code => sub { 'ok' });
    my $bad;
    {
        no warnings 'redefine';
        my $send = \&Future::IO::Channel::send;
        my $writes = 0;
        local *Future::IO::Channel::send = sub {
            die "write failed\n" unless $writes++;
            return $send->(@_);
        };
        $bad = $fn->call(args => []);
    }
    is (($bad->await->failure)[1], 'worker', 'write failure propagates without a fallback');
    is scalar $fn->call(args => [])->get, 'ok', 'a later worker can reply';
    $fn->stop->get;
};

subtest 'a later lazy launch rejects a closed handle' => sub {
    pipe(my $read, my $write) or die $!;
    my $pool = Future::IO::Function->new(
        min_workers => 0, max_workers => 1,
        keep_fds => [$read], max_worker_calls => 1, code => sub { $$ },
    );
    my $pid = $pool->call(args => [])->get;
    close $read or die $!;
    my $next = $pool->call(args => [])->await;
    is (($next->failure)[1], 'worker', 'dead handle rejected at launch');
    like scalar $next->failure, qr/keep_fds/;
    $pool->stop->get;
    is waitpid($pid, POSIX::WNOHANG()), -1, 'first child reaped';
    is $pool->workers, 0;
};

subtest 'a second pool cannot use a worker pool inherited from its parent' => sub {
    my $original = Future::IO::Function->new(code => sub { $$ });
    my $first = $original->call(args => [])->get;
    my $other = Future::IO::Function->new(code => sub {
        eval { $original->call(args => []) };
        my $call_error = $@;
        eval { $original->stop };
        return ($$, $call_error, $@);
    });
    my ($second, $call_error, $stop_error) = $other->call(args => [])->get;
    like $call_error, qr/inherited/;
    like $stop_error, qr/inherited/;
    $original->stop->get;
    is scalar $other->call(args => [])->get, $second, 'other worker still alive';
    $other->stop->get;
    is waitpid($first, POSIX::WNOHANG()), -1;
    is waitpid($second, POSIX::WNOHANG()), -1;
    is waitpid(-1, POSIX::WNOHANG()), -1, 'no extra process';
};

done_testing;
