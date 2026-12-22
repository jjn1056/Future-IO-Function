use v5.26;
use strict;
use warnings;
use Archive::Tar;
use JSON::PP qw(decode_json);
use Test2::V0;

for my $dist (qw(Routine Function)) {
    subtest "Future-IO-$dist" => sub {
        my $key = uc($dist) . '_TGZ';
        my $path = $ENV{$key} or die "Set $key to the built archive\n";
        my $tar = Archive::Tar->new;
        $tar->read($path, 1) or die "Cannot read $path";
        my @files = $tar->list_files;
        my @private = grep { m{^[^/]+/(?:docs|xt|\.superpowers)(?:/|$)} } @files;
        is \@private, [], 'no planning or workspace-only files';

        my ($manifest) = grep { m{^[^/]+/MANIFEST$} } @files;
        die "Missing MANIFEST in $path" unless $manifest;
        my %listed = map { $_ => 1 } grep { length && !/^#/ }
            split /\n/, $tar->get_content($manifest);
        my @contents = map { $_->full_path =~ s{^[^/]+/}{}r }
            grep { $_->is_file } $tar->get_files;
        is [sort @contents], [sort keys %listed], 'manifest matches the archive';
        is [sort grep { /^(?:LICENSE|NOTICE)/ } keys %listed], ['LICENSE'],
            'one license file for the whole distribution';
        my ($license) = grep { m{^[^/]+/LICENSE$} } @files;
        my $terms = $license ? $tar->get_content($license) : '';
        ok $terms =~ /John Napiorkowski/, 'credits the author';
        ok $terms =~ /Paul Evans/, 'credits the upstream author';
        ok $terms =~ /GNU GENERAL PUBLIC LICENSE/, 'includes the GPL';
        ok $terms =~ /The Perl Artistic License/, 'includes the Artistic License';

        my @examples = $dist eq 'Function' ? qw(job-server ledger totals) : qw(echo progress sqlite pipeline);
        ok $listed{"examples/$_.pl"}, "includes $_ example" for @examples;
        my @modules = $dist eq 'Function'
            ? qw(Function Function/_Worker)
            : qw(Channel Routine Routine/_Backend Routine/_Fork);
        is [sort grep { m{^lib/} } @contents],
            [map { "lib/Future/IO/$_.pm" } @modules], 'only distribution modules under lib';

        my ($file) = grep { m{^[^/]+/META\.json$} } @files;
        die "Missing META.json in $path" unless $file;
        my $meta = decode_json($tar->get_content($file));
        is $meta->{name}, "Future-IO-$dist", 'correct distribution';
        is $meta->{license}, ['perl_5'], 'same terms as Perl 5';
        is $meta->{version}, '0.002000', 'release under test';

        my $prereqs = $meta->{prereqs};
        my @required_drivers;
        for my $phase (qw(configure build runtime test)) {
            for my $module (sort keys %{$prereqs->{$phase}{requires} // {}}) {
                push @required_drivers, "$phase $module"
                    if $module =~ /\A(?:Future::IO::Impl|IO::Async|UV|AnyEvent|IO::KQueue|MCE|PAGI|DBI|DBD|Conduit)(?:::|\z)/;
            }
        }
        is \@required_drivers, [], 'no imposed backend, framework or database';
        my $requires = $prereqs->{runtime}{requires};
        is $requires->{perl}, ($dist eq 'Function' ? '5.026' : '5.024'), 'Perl floor';
        is $requires->{'Future::Selector'}, ($dist eq 'Function' ? '0.05' : undef),
            'only the dynamic pool needs a selector';
        is $requires->{Future}, '0.52', 'Future minimum';
        is $requires->{'Future::IO'}, '0.23', 'Future::IO minimum';
        if ($dist eq 'Function') {
            is [sort grep { /^Future::IO::/ } keys %$requires],
                [qw(Future::IO::Channel Future::IO::Routine)], 'pool depends only on Channel and Routine';
            is [sort keys %{$meta->{provides} // {}}], ['Future::IO::Function'],
                'only the public pool is indexed';
            is [grep { exists $requires->{$_} } qw(IO::Handle POSIX Socket Storable)], [],
                'no direct runtime dependencies for transport or reaping';
        } else {
            is [sort keys %{$meta->{provides} // {}}],
                [qw(Future::IO::Channel Future::IO::Routine)],
                'only the public modules are indexed';
        }
        for my $module (qw(Future::IO::Channel Future::IO::Routine)) {
            if ($dist eq 'Function') {
                is $requires->{$module}, '0.002000', "requires $module";
            } else {
                is $meta->{provides}{$module}{version}, '0.002000', "provides $module";
            }
        }
    };
}

done_testing;
