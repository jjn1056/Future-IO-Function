requires 'perl', '5.026';
requires 'Future', '0.52';
requires 'Future::AsyncAwait', '0.66';
requires 'Future::IO', '0.23';
requires 'Future::Selector', '0.05';
requires 'Future::IO::Channel', '0.002000';
requires 'Future::IO::Routine', '0.002000';
requires 'namespace::autoclean', '0.31';
requires 'Carp';
requires 'parent';
requires 'List::Util';
requires 'Struct::Dumb', '0.14';
requires 'Scalar::Util';

# Use Sereal when both halves are available.
recommends 'Sereal::Encoder';
recommends 'Sereal::Decoder';

on 'test' => sub {
    requires 'File::Temp';
    requires 'POSIX';
    requires 'Test2::V0', '0.000159';
    requires 'Test::Pod', '1.41';
};

on 'develop' => sub {
    requires 'Dist::Zilla', '6.030';
    requires 'Dist::Zilla::Plugin::MetaJSON';
    requires 'Dist::Zilla::Plugin::MetaNoIndex';
    requires 'Dist::Zilla::Plugin::MetaProvides::Package';
    requires 'Dist::Zilla::Plugin::Prereqs::FromCPANfile';
    requires 'Dist::Zilla::Plugin::PkgVersion';
    requires 'Dist::Zilla::Plugin::ReadmeAnyFromPod';
    # Example scripts and author checks under xt/
    requires 'Conduit', '0.03';
    requires 'HTTP::Response';
    requires 'HTTP::Tiny';
    requires 'Future::IO::Impl::UV';
    requires 'Time::HiRes';
    requires 'Archive::Tar';
    requires 'Future::IO::Impl::IOAsync';
    requires 'IO::Async::Channel', '0.805';
    requires 'IO::Async::Function', '0.805';
    requires 'IO::Async::Routine', '0.805';
    requires 'JSON::PP';
    requires 'DBI';
    requires 'DBD::SQLite';
};
