use v5.40;
use Future::IO;
use Future::IO::Function;

# With Routine installed, run perl -Ilib examples/ledger.pl from the root.
if (@ARGV) {
    my $driver = shift;
    die "Invalid driver name\n" unless $driver =~ /\A[A-Za-z]\w*\z/;
    require "Future/IO/Impl/$driver.pm";
}
else {
    Future::IO->load_best_impl;
}

# One worker owns the SQLite connection for the life of this ledger.
my $db;
my $sale = Future::IO::Function->new(
    max_workers => 1,
    exit_on_die => 0,  # Keep the in-memory database after a rollback.
    init_code => sub {
        require DBI;
        $db = DBI->connect('dbi:SQLite:dbname=:memory:', '', '',
            { RaiseError => 1, PrintError => 0 });
        $db->do('CREATE TABLE sales (ticket INTEGER PRIMARY KEY, cents INTEGER)');
    },
    code => sub ($ticket, $cents) {
        $db->begin_work;
        try {
            $db->do('INSERT INTO sales VALUES (?, ?)', undef, $ticket, $cents);
            $db->commit;
        } catch ($error) {
            $db->rollback;
            die ["Ticket $ticket was rolled back", 'ledger', "$error"];
        }
        return $db->selectrow_array('SELECT COUNT(*), SUM(cents) FROM sales');
    },
);

my @calls = (
    $sale->call(args => [101, 1200]),
    $sale->call(args => [101, 500]),
    $sale->call(args => [102, 1850]),
);
my $shutdown = $sale->stop;
for my $call (@calls) {
    $call->await;
    if ($call->is_failed) {
        my ($message, $category, $detail) = $call->failure;
        die $message unless $category eq 'ledger' && $detail =~ /UNIQUE/;
        say $message;
        next;
    }
    my ($count, $total) = $call->get;
    say "Tickets: $count, total: $total cents";
}
$shutdown->get;

__END__

=head1 NAME

ledger.pl - Commit and roll back sales in a single SQLite worker

=head1 RUNNING THE EXAMPLE

Use Perl 5.40 or later on a system with C<fork>. Install the distribution's
dependencies, L<DBI>, L<DBD::SQLite> and a L<Future::IO> backend with
C<poll>, C<sleep> and C<waitpid> support. From the Future-IO-Function
directory, run

    perl -Ilib examples/ledger.pl

If Future-IO-Routine is a sibling checkout, add its library directory.

    perl -Ilib -I../Future-IO-Routine/lib examples/ledger.pl

The worker keeps one in-memory database across three calls. The duplicate
ticket rolls back and the final sale succeeds on the same connection.

    Tickets: 1, total: 1200 cents
    Ticket 101 was rolled back
    Tickets: 2, total: 3050 cents

=head1 CHOOSING A BACKEND

By default the script calls L<Future::IO/load_best_impl>. Set
C<PERL_FUTURE_IO_IMPL> to try a particular backend first.

    PERL_FUTURE_IO_IMPL=UV perl -Ilib examples/ledger.pl
    PERL_FUTURE_IO_IMPL=IOAsync perl -Ilib examples/ledger.pl

To require a specific backend, pass its short name.

    perl -Ilib examples/ledger.pl UV

=cut
