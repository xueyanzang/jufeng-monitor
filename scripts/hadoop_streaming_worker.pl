#!/usr/bin/env perl
use strict;
use warnings;
use utf8;
binmode(STDIN);
binmode(STDOUT);

my @sensor_fields = qw(timestamp station_id region temperature humidity light_lux pm25 soil_moisture wind_speed rain_mm fire_risk alert_level);
my @camera_fields = qw(timestamp camera_id region species confidence event_type smoke_score);

sub number {
    my ($row, $key) = @_;
    return 0 + ($row->{$key} // 0);
}

sub date_of {
    my ($value) = @_;
    return (split / /, $value)[0];
}

sub hour_of {
    my ($value) = @_;
    my $time = (split / /, $value)[1] // '00:00:00';
    return substr($time, 0, 2) . ':00';
}

sub parse_row {
    my ($line, $job_key) = @_;
    my @fields = $job_key eq 'species_count' ? @camera_fields : @sensor_fields;
    my @values = split /,/, $line, -1;
    return undef if @values && $values[0] eq $fields[0];
    return undef if @values != @fields;
    my %row;
    @row{@fields} = @values;
    return \%row;
}

sub emit_pair {
    my ($key, $value) = @_;
    my @parts;
    for my $name (sort keys %{$value}) {
        push @parts, "$name=$value->{$name}";
    }
    print "$key\t", join(';', @parts), "\n";
}

sub parse_value {
    my ($text) = @_;
    my %value;
    for my $part (split /;/, $text) {
        my ($k, $v) = split /=/, $part, 2;
        $value{$k} = defined $v ? $v : '';
    }
    return \%value;
}

sub avg {
    my (@values) = @_;
    return 0 unless @values;
    my $sum = 0;
    $sum += $_ for @values;
    return $sum / @values;
}

sub round2 {
    my ($value) = @_;
    return sprintf('%.2f', $value) + 0;
}

sub json_quote {
    my ($value) = @_;
    $value //= '';
    $value =~ s/\\/\\\\/g;
    $value =~ s/"/\\"/g;
    return '"' . $value . '"';
}

sub json_object {
    my (@pairs) = @_;
    my @items;
    while (@pairs) {
        my $key = shift @pairs;
        my $value = shift @pairs;
        if (defined $value && $value =~ /^-?\d+(?:\.\d+)?$/) {
            push @items, json_quote($key) . ':' . $value;
        } else {
            push @items, json_quote($key) . ':' . json_quote($value);
        }
    }
    return '{' . join(',', @items) . '}';
}

sub mapper {
    my ($job_key) = @_;
    while (my $line = <STDIN>) {
        chomp $line;
        my $row = parse_row($line, $job_key);
        next unless $row;
        if ($job_key eq 'daily_weather') {
            emit_pair(date_of($row->{timestamp}), {
                temperature => number($row, 'temperature'),
                humidity => number($row, 'humidity'),
                pm25 => number($row, 'pm25'),
                fire_risk => number($row, 'fire_risk'),
                count => 1,
            });
        } elsif ($job_key eq 'station_anomaly') {
            my $anomaly = number($row, 'temperature') >= 34 || number($row, 'humidity') <= 35 || number($row, 'pm25') >= 75 || number($row, 'fire_risk') >= 70;
            emit_pair($row->{station_id}, { count => 1, region => $row->{region} }) if $anomaly;
        } elsif ($job_key eq 'pm25_distribution') {
            my $pm25 = number($row, 'pm25');
            my $level = $pm25 <= 35 ? '优' : ($pm25 <= 75 ? '良' : ($pm25 <= 115 ? '轻度污染' : '中重度污染'));
            emit_pair($level, { count => 1 });
        } elsif ($job_key eq 'region_fire_risk') {
            emit_pair($row->{region}, { risk => number($row, 'fire_risk'), count => 1 });
        } elsif ($job_key eq 'hourly_load') {
            emit_pair(hour_of($row->{timestamp}), { count => 1 });
        } elsif ($job_key eq 'species_count') {
            emit_pair($row->{species}, { count => 1, confidence => number($row, 'confidence') });
        } elsif ($job_key eq 'alert_level') {
            emit_pair($row->{alert_level}, { count => 1 });
        } elsif ($job_key eq 'soil_rain') {
            emit_pair($row->{region}, { soil => number($row, 'soil_moisture'), rain => number($row, 'rain_mm'), count => 1 });
        } else {
            die "unknown job: $job_key\n";
        }
    }
}

sub reducer {
    my ($job_key) = @_;
    my %groups;
    while (my $line = <STDIN>) {
        chomp $line;
        next unless $line =~ /\t/;
        my ($key, $payload) = split /\t/, $line, 2;
        push @{$groups{$key}}, parse_value($payload);
    }
    for my $key (sort keys %groups) {
        my @values = @{$groups{$key}};
        if ($job_key eq 'daily_weather') {
            print json_object(
                date => $key,
                avg_temperature => round2(avg(map { number($_, 'temperature') } @values)),
                avg_humidity => round2(avg(map { number($_, 'humidity') } @values)),
                avg_pm25 => round2(avg(map { number($_, 'pm25') } @values)),
                max_fire_risk => round2((sort { $b <=> $a } map { number($_, 'fire_risk') } @values)[0]),
                samples => scalar(@values),
            ), "\n";
        } elsif ($job_key eq 'station_anomaly') {
            print json_object(station_id => $key, region => $values[0]->{region}, anomaly_count => scalar(@values)), "\n";
        } elsif ($job_key eq 'pm25_distribution' || $job_key eq 'alert_level') {
            print json_object(category => $key, count => scalar(@values)), "\n";
        } elsif ($job_key eq 'region_fire_risk') {
            my $avg_risk = avg(map { number($_, 'risk') } @values);
            my $level = $avg_risk >= 60 ? '高' : ($avg_risk >= 45 ? '中' : '低');
            print json_object(region => $key, avg_fire_risk => round2($avg_risk), level => $level, samples => scalar(@values)), "\n";
        } elsif ($job_key eq 'hourly_load') {
            print json_object(hour => $key, records => scalar(@values)), "\n";
        } elsif ($job_key eq 'species_count') {
            print json_object(species => $key, count => scalar(@values), avg_confidence => round2(avg(map { number($_, 'confidence') } @values))), "\n";
        } elsif ($job_key eq 'soil_rain') {
            print json_object(
                region => $key,
                avg_soil_moisture => round2(avg(map { number($_, 'soil') } @values)),
                rain_total => round2(eval join('+', map { number($_, 'rain') } @values)),
                samples => scalar(@values),
            ), "\n";
        } else {
            die "unknown job: $job_key\n";
        }
    }
}

my ($mode, $job_key) = @ARGV;
die "usage: hadoop_streaming_worker.pl mapper|reducer <job_key>\n" unless defined $mode && defined $job_key && ($mode eq 'mapper' || $mode eq 'reducer');
$mode eq 'mapper' ? mapper($job_key) : reducer($job_key);
