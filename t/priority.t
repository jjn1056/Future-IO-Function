use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO::Function;

alarm 30;

for my $case (
    [[0, 1, 1, 2], [4, 2, 3, 1]],
    [[-1, 0, 1], [2, 3, 1]],
    [[0.5, 0.25, 0.5, 0], [1, 3, 2, 4]],
) {
    my ($priorities, $expected) = @$case;
    subtest "queued priorities @$priorities" => sub {
        pipe(my $read, my $write) or die $!;
        my $serial = 0;
        my $pool = Future::IO::Function->new(
            max_workers => 1,
            keep_fds => [$read],
            code => sub {
                if (!$serial) {
                    sysread($read, my $byte, 1) == 1 or die 'no byte';
                }
                return $serial++;
            },
        );
        my $running = $pool->call(args => []);
        my @queued = map {
            $_ == 0 ? $pool->call(args => []) : $pool->call(args => [], priority => $_)
        } @$priorities;
        my $head = $pool->call(args => [], priority => 10);
        $head->cancel;
        my $stop = $pool->stop;
        syswrite($write, 'x') == 1 or die $!;
        $stop->get;
        is scalar $running->get, 0, 'assignment was not preempted';
        is [map { scalar $_->get } @queued], $expected, 'IO::Async insertion order with FIFO ties';
        ok $head->is_cancelled, 'withdrawn head never ran';
    };
}

subtest 'only named parameters affect scheduling' => sub {
    my $pool = Future::IO::Function->new(code => sub { @_ });
    my $data = { priority => 1 };
    is [$pool->call(args => [$data, 2])->get], [$data, 2], 'literal positional hash';
    is [$pool->call(args => ['args', [1,2]])->get], ['args', [1,2]], 'option names inside args are data';
    is [$pool->call(args => [$data], priority => 2)->get], [$data], 'no metadata';
    $pool->stop->get;
    is (($pool->call(args => [])->failure)[1], 'stopped', 'same shutdown rule');
};

subtest 'validation before reservation' => sub {
    my $pool = Future::IO::Function->new(code => sub {});
    like dies { my $f = $pool->call() }, qr/args/;
    like dies { $pool->call(args => []) }, qr/return a Future/;
    like dies { $pool->call(args => [], on_result => sub {}, on_error => sub {}) }, qr/on_error/;
    for my $options (undef, {}, 1, bless([], 'Local::Options')) {
        like dies { my $f = $pool->call(args => $options) }, qr/array/i;
    }
    like dies { my $f = $pool->call(args => [], typo => 2) }, qr/typo/;
    for my $value (undef, [], 'bad', 'NaN', 'Inf', '-Inf', '1e99999') {
        like dies { my $f = $pool->call(args => [], priority => $value) }, qr/priority/;
    }
    is $pool->workers, 0, 'invalid calls have no effect';
    $pool->stop->get;
};

done_testing;
