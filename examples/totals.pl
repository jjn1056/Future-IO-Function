use v5.40;
use Future::IO;
use Future::IO::Function 0.002000;

Future::IO->load_best_impl;

my $totals = Future::IO::Function->new(
    model       => 'spawn',
    module      => 'List::Util',
    func        => 'sum',
    min_workers => 1,
    max_workers => 1,
    max_pending => 2,
);
$totals->start->get;

# One worker is busy and two calls can wait. Print each total as it arrives.
my $first = $totals->call(args => [1200, 1850]);
$first->on_done(sub ($cents) { say "First batch  $cents cents" });
my $second = $totals->call(args => [640, 925]);
$second->on_done(sub ($cents) { say "Second batch $cents cents" });
my $sale = $totals->call(args => [450, 275], priority => 10);
$sale->on_done(sub ($cents) { say "At checkout  $cents cents" });

# This script is the only producer. Wait before submitting the last batch.
$totals->when_writable->get;
my $last = $totals->call(args => [2500, 690]);
$last->on_done(sub ($cents) { say "Last batch   $cents cents" });

$totals->stop->get;
$_->get for ($first, $second, $sale, $last);  # Surface any call failure.

__END__

=head1 NAME

totals.pl - Prioritize a checkout while a spawned worker totals sales

=head1 RUNNING THE EXAMPLE

Use Perl 5.40 or later on a POSIX system with C<fork>. Install the
distribution's dependencies and a L<Future::IO> backend with C<poll>,
C<sleep> and PID-specific C<waitpid>. From the distribution root, run

    perl -Ilib examples/totals.pl

If IOAsync is your only backend, load it explicitly. Automatic selection
can miss the wrapper before L<IO::Async> loads.

    PERL_FUTURE_IO_IMPL=IOAsync perl -Ilib examples/totals.pl

To select a backend and use a sibling Future-IO-Routine checkout, try

    PERL_FUTURE_IO_IMPL=UV perl -Ilib -I../Future-IO-Routine/lib examples/totals.pl

The first batch already has the worker. The checkout takes the next
turn ahead of the waiting second batch. As soon as a place opens in
the queue, the producer submits one more batch and starts shutdown.

    First batch  3050 cents
    At checkout  725 cents
    Second batch 1565 cents
    Last batch   3190 cents

With several producers another caller can take the available place.
Always check each call's result, even after C<when_writable> succeeds.

=cut
