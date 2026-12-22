use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO::Function;
use POSIX ();

alarm 30;

# Drive each public Routine observer independently. The replacement
# uses real channels and a fresh child.
{
    package ControlledWorker;
    our @ISA = ('Future::IO::Function::Worker');
    sub DESTROY {}
    sub recv          { $_[0]{reply} }
    sub result_future { $_[0]{exit} }
    sub stop          { $_[0]{stops}++; $_[0]{closed} }
}

for my $mode (qw(throw fail cancel later_fail later_cancel later_done)) {
    subtest "a buffered reply survives the optional timer ($mode)" => sub {
        my $pool = Future::IO::Function->new(min_workers => 0, max_workers => 1, code => sub {});
        my $worker = bless {
            reply => Future->done(['r', 42]), exit => Future->done, closed => Future->done,
        }, 'ControlledWorker';
        my ($sent, $timer);
        my $sleep = \&Future::IO::sleep;
        no warnings 'redefine';
        local *Future::IO::Function::Worker::new = sub { $worker };
        local *Future::IO::Function::Worker::send_encoded = sub { $sent = 1; Future->done };
        local *Future::IO::sleep = sub {
            return $sleep->(@_) unless $sent;  # real backend prototype
            die "timer refused\n" if $mode eq 'throw';
            return Future->fail("timer failed\n") if $mode eq 'fail';
            return Future->new->cancel if $mode eq 'cancel';
            return $timer = Future->new;
        };
        my $call = $pool->call(args => []);
        my $stop = $pool->stop;
        if ($mode =~ /^later_/) {
            ok !$call->is_ready && !$stop->is_ready, 'still assigned until the timer settles';
            $timer->done if $mode eq 'later_done';
            $timer->fail("timer failed\n") if $mode eq 'later_fail';
            $timer->cancel if $mode eq 'later_cancel';
        }
        is [$stop->get], [], 'shutdown completes';
        ok $call->is_done, 'no spurious worker failure' or diag scalar $call->failure;
        is [$call->get], [42], 'complete reply delivered' if $call->is_done;
    };
}

for my $order ('already exited', 'exit first', 'reply first', 'stop first', 'idle') {
    subtest "last reply and process status, $order" => sub {
        my $worker = bless {
            reply => Future->new, exit => Future->new, closed => Future->new, stops => 0,
        }, 'ControlledWorker';
        my @exit = ('Worker 1234 exited with code 9', 'worker', 1234, 9 << 8, undef);
        my $retire = $order eq 'reply first' || $order eq 'stop first';
        my $fn = Future::IO::Function->new(
            min_workers => 0, max_workers => 1,
            code => sub { $_[0] },
            $retire ? (max_worker_calls => 1) : (),
        );
        my $warnings = warnings {
            my $first;
            {
                no warnings 'redefine';
                local *Future::IO::Function::Worker::new = sub { $worker };
                local *Future::IO::Function::Worker::send_encoded = sub { Future->done };
                $worker->{exit}->fail(@exit) if $order eq 'already exited';
                $first = $fn->call(args => [42]);
            }
            my $following;
            $following = $fn->call(args => [43]) unless $order eq 'idle';
            $worker->{exit}->fail(@exit) if $order eq 'exit first';
            is $worker->{stops}, 0, 'no drain while the reply is pending';
            is $fn->workers_busy, 1, 'waiting for the last read';
            ok !$first->is_ready, 'status alone cannot settle the call';

            $worker->{reply}->done(['r', 42]);
            is [$first->get], [42], 'valid last reply wins';
            is $fn->workers_idle, $order eq 'idle' ? 1 : 0, 'only a live worker can be reused';
            if ($order eq 'stop first') {
                $worker->{closed}->fail(@exit);
                is $fn->workers_busy, 0, 'no replacement before the status observer fires';
            }
            $worker->{exit}->fail(@exit) unless $worker->{exit}->is_ready;
            is $worker->{stops}, 1, 'one retirement';
            $following //= $fn->call(args => [43]);
            my $stop = $fn->stop;
            unless ($worker->{closed}->is_ready) {
                is $fn->workers, 1, 'retiring worker still counts';
                is $fn->workers_busy, 0, 'replacement waits for cleanup';
                ok !$stop->is_ready, 'shutdown waits too';
                $worker->{closed}->fail(@exit);
            }
            is [$stop->get], [], 'reported exit does not fail shutdown';
            is scalar $following->get, 43, 'replacement handles the next call';
            is $fn->workers, 0;
        };
        is $warnings, [match qr/1234.*code 9/], 'one warning with the PID and status';
    };
}

for my $exit_first (0, 1) {
    subtest $exit_first ? 'a child exits before reply delivery' : 'a child exits while idle' => sub {
        pipe(my $read, my $write) or die $!;
        no warnings 'redefine';
        local *Future::IO::Function::_Worker::runloop = sub {
            my ($code, $in, $out) = @_;
            my $args = $in->recv;
            $out->send(['r', $args->[0], $$]);
            unless ($exit_first) {
                sysread($read, my $byte, 1) == 1 or die 'no byte';
            }
            POSIX::_exit(9);
        };

        # For the exit-first case, keep the real receive pending in
        # Function until a second observer has seen the child status.
        my $status;
        my $recv = \&Future::IO::Function::Worker::recv;
        local *Future::IO::Function::Worker::recv = sub {
            my ($routine) = @_;
            $status = $routine->result_future;
            my $reply = $recv->($routine);
            return $reply unless $exit_first;
            return Future->wait_all($status)->then(sub { $reply });
        };
        my $fn = Future::IO::Function->new(min_workers => 0, max_workers => 1, code => sub {}, keep_fds => [$read]);
        my ($answer, $pid);
        my $warnings = warnings {
            my $complete = $fn->call(args => [42]);
            $complete->on_ready(sub {
                is !!$status->is_ready, !!$exit_first, 'expected delivery order';
            });
            ($answer, $pid) = $complete->get;
            unless ($exit_first) {
                is $fn->workers_idle, 1, 'idle before exit';
                syswrite($write, 'x') == 1 or die $!;
            }
            is (($status->await->failure)[1], 'worker', 'abnormal exit');
            is [$fn->stop->get], [], 'worker exit alone does not fail stop';
        };
        is $answer, 42, 'reply delivered';
        is $warnings, [match qr/\b$pid\b.*code 9/], 'one warning for this PID and exit code';
        is waitpid($pid, POSIX::WNOHANG()), -1, 'already collected';
    };
}

for my $cancel (0, 1) {
    subtest $cancel ? 'abandoned lost reply' : 'lost reply' => sub {
        pipe(my $read, my $write) or die $!;
        my $fn = Future::IO::Function->new(
            min_workers => 0, max_workers => 1,
            keep_fds => [$write],
            code => sub {
                return 43 unless $_[0];
                syswrite($write, 'x') == 1 or die $!;
                POSIX::_exit(9);
            },
        );
        my $warnings = warnings {
            my $lost = $fn->call(args => [1]);
            $lost->cancel if $cancel;
            my $following = $fn->call(args => [0]);
            $fn->stop->get;
            if ($cancel) {
                ok $lost->is_cancelled, 'abandoned observer stays cancelled';
            }
            else {
                is (($lost->failure)[1], 'worker', 'missing reply');
            }
            is scalar $following->get, 43, 'replacement serves the queued request';
        };
        is $warnings, $cancel ? [match qr/Abandoned worker call failed/] : [],
            'failure reported once';
        close $write or die $!;
        local $/;
        is scalar <$read>, 'x', 'no repeat dispatch';
    };
}

done_testing;
