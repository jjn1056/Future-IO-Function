use strict;
use warnings;
use Test2::V0;

# Intercept the fork op before compiling either the pool or its launcher.
my $fork_count = 0;
BEGIN { *CORE::GLOBAL::fork = sub () { ++$fork_count; die "unexpected fork\n" } }
use Future::IO::Function;

{
    package Local::NoPoll;
    sub sleep   { Future->new }
    sub waitpid { die "unexpected process watch" }
}

my $fn = Future::IO::Function->new(code => sub { die 'must not run' });
my $call = $fn->call(args => []);
ok $call->is_failed;
like scalar $call->failure, qr/waitpid/;
is $fork_count, 0, 'reject the default implementation before forking';
is $fn->workers, 0;
$fn->stop->get;

subtest 'preflight needs poll as well as waitpid' => sub {
    local $Future::IO::IMPL = 'Local::NoPoll';
    my $pool = Future::IO::Function->new(code => sub {});
    my $unsupported = $pool->call(args => []);
    is (($unsupported->failure)[1], 'worker', 'missing poll');
    like scalar $unsupported->failure, qr/poll/;
    is $fork_count, 0, 'capability failure before fork';
    is $pool->workers, 0;
    $pool->stop->get;
};

subtest 'stop before first call needs no backend' => sub {
    local $Future::IO::IMPL;
    my $pool = Future::IO::Function->new(code => sub {}, max_frame_size => 1);
    is [$pool->stop->get], [];
    is $Future::IO::IMPL, undef, 'left backend selection to the caller';
    is $fork_count, 0;
};

done_testing;
