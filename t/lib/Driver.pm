package Driver;

use strict;
use warnings;
use Test2::V0;
use Future::IO;

# Only installations with no requested driver may skip for lack of one.
# A backend-specific file (use Driver 'UV') runs in its own process.
sub import {
    my ($class, $only) = @_;
    my $requested = $ENV{FIO_TEST_BACKEND};
    skip_all "Requires $only, running $requested"
        if defined $only && defined $requested && $only ne $requested;

    my $selected = $requested // $only;
    for my $name (defined $selected ? ($selected) : qw(UV IOAsync AnyEvent KQueue)) {
        die "Invalid FIO_TEST_BACKEND '$name'\n" unless $name =~ /\A[A-Za-z]\w*\z/;
        my $package = "Future::IO::Impl::$name";
        local $@;
        my $loaded = eval {
            local $Future::IO::IMPL;
            require "Future/IO/Impl/$name.pm";
            my $impl = $Future::IO::IMPL // $package;
            for my $op (qw(poll sleep waitpid)) {
                my $method = $impl->can($op);
                die "Missing $op support\n" if !$method ||
                    ($op eq 'waitpid' && $method == Future::IO::_DefaultImpl->can($op));
            }
            $impl;
        };
        if ($loaded) {
            $Future::IO::IMPL = $loaded;
            return;
        }
        die "Cannot use requested $package: $@" if defined $requested;
    }
    skip_all defined $only ? "Optional Future::IO::Impl::$only unavailable"
                           : 'No supported Future::IO test driver installed';
}

1;
