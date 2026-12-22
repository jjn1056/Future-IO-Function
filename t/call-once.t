use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use PoolWorker;
use Future::IO::Function;
use POSIX ();

alarm 30;
my $class = 'Future::IO::Function';

subtest 'one invocation owns one child through collection' => sub {
    my ($pid, @values) = $class->call_once(
        code => sub { return ($$, @_) }, args => [42, undef, ['ok']],
    )->get;
    isnt $pid, $$;
    is \@values, [42, undef, ['ok']];
    is waitpid($pid, POSIX::WNOHANG()), -1, 'already reaped on success';

    my $failed = $class->call_once(code => sub { die ['duplicate', 'ledger', $$] });
    my ($message, $category, $child) = $failed->await->failure;
    is [$message, $category], ['duplicate', 'ledger'];
    isnt $child, $$;
    is waitpid($child, POSIX::WNOHANG()), -1, 'already reaped on failure';
};

subtest 'named functions and empty results' => sub {
    is [$class->call_once(module => 'List::Util', func => 'sum', args => [20, 22])->get], [42];
    is [$class->call_once(code => sub { return })->get], [];
    is [$class->call_once(code => sub { return undef })->get], [undef];
    is [$class->call_once(code => sub { return [] })->get], [[]];
};

subtest 'a reply waits for collection, even if the caller leaves' => sub {
    my $worker;
    no warnings 'redefine';
    local *Future::IO::Function::Worker::new = sub { $worker = PoolWorker->new };
    local *Future::IO::Function::Worker::send_encoded = sub { Future->done };

    my $result = $class->call_once(code => sub {});
    $worker->answer(123);
    ok !$result->is_ready, 'reply alone cannot settle the Future';
    $worker->collect("lost status\n", 'reap');
    is [$result->failure], ["lost status\n", 'worker'];

    my $cancelled = $class->call_once(code => sub {});
    $cancelled->cancel;
    ok !$worker->{reply}->is_cancelled, 'worker still owns the call';
    my $warnings = warnings {
        $worker->{reply}->done(['e', 'late error', 'ledger']);
        is $worker->{stops}, 1, 'still collecting the child';
        $worker->collect;
    };
    is $warnings, [match qr/late error/], 'an abandoned failure is reported once';
    ok $cancelled->is_cancelled;

    my $both = $class->call_once(code => sub {});
    $worker->{reply}->done(['e', 'transaction failed', 'ledger']);
    is warnings { $worker->collect("cleanup failed\n", 'reap') }, [match qr/transaction failed/];
    is [$both->failure], ["cleanup failed\n", 'worker'];
};

done_testing;
