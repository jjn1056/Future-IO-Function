use v5.40;
use Conduit;
use Future::AsyncAwait;
use Future::IO::Impl::UV;
use Future::IO::Function;
use Future::Selector;
use HTTP::Response;
use List::Util qw(sum max);

# The blocking sleeps run in the workers.
my $total = Future::IO::Function->new(
    max_workers => 1,
    code => sub { sleep 3; return sum @_ },
);
my $largest = Future::IO::Function->new(
    max_workers => 1,
    code => sub { sleep 1; return max @_ },
);

my $events = Future::Selector->new;
my $ticks = 0;
my %latest = (total => '-', largest => '-');

my $server = Conduit->new(
    port => $ARGV[0] // 8080,
    responder => async sub ($request) {
        if ($request->method eq 'POST') {
            my @sales = split ' ', $request->content;
            $events->add(data => 'total',   f => $total->call(args => \@sales));
            $events->add(data => 'largest', f => $largest->call(args => \@sales));
            return HTTP::Response->new(202, undef, [], "Queued\n");
        }

        return HTTP::Response->new(200, undef, [],
            "ticks=$ticks total=$latest{total} largest=$latest{largest}\n");
    },
);

$events->add(data => 'http', f => $server->run);
$events->add(data => 'tick', gen => sub { Future::IO->sleep(0.2) });

$| = 1;
say 'Listening on port ', $server->port;
while (1) {
    for my ($name, $future) (await $events->select) {
        if ($name eq 'tick') { ++$ticks; next }
        $latest{$name} = $future->result;
    }
}

__END__

=head1 NAME

job-server.pl - Two job queues, a timer and Conduit on one event loop

=head1 TRY IT

With Perl 5.40 and a sibling Future-IO-Routine checkout, run

    cpanm Conduit Future::IO::Impl::UV
    perl -Ilib -I../Future-IO-Routine/lib examples/job-server.pl

In another terminal, submit two batches and watch the results arrive.

    curl -d '10 20' http://localhost:8080/
    curl -d '7 8'   http://localhost:8080/
    for i in 1 2 3 4 5 6 7 8; do
        curl -s http://localhost:8080/
        sleep 1
    done

The clock keeps ticking. The largest sale changes from 20 to 8
before either total arrives. Then the totals appear in order, 30
followed by 15.

Conduit may listen on all interfaces. Run this demo on a trusted
network and press Ctrl-C to stop it.

=cut
