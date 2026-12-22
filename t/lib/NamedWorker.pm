package NamedWorker;

use strict;
use warnings;

my $loaded_with = $ENV{NAMED_WORKER};
my ($value, $count);

sub init {
    die "initialized twice\n" if defined $count;
    ($value) = @_;
    $count = 0;
}

sub record_init {
    my ($path) = @_;
    open my $fh, '>>', $path or die $!;
    print {$fh} 'ready';
    close $fh or die $!;
}

sub fail_init { die "cannot initialize\n" }

sub report {
    die "expected list context\n" unless wantarray;
    return ($value, ++$count, @_);
}

sub reversed { return reverse report(@_) }

sub environment { return ($loaded_with, $ENV{PARENT_ONLY}) }

1;
