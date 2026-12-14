[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Root,
    [ValidateSet('Setup', 'Run', 'Restore')][string]$Action = 'Run',
    [string]$RunName = 'full',
    [ValidateRange(1, 200000000)][int]$KeyCount = 104857600,
    [ValidateRange(1, 10)][int]$Repetitions = 3,
    [ValidateRange(1, 120)][int]$WindowSeconds = 30,
    [int[]]$ReadPercent = @(95, 50),
    [switch]$Load,
    [switch]$FlushExperimentData,
    [switch]$BaselineOnly,
    [ValidateRange(1, 64)][int]$IoThreads = 8
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$inventory = Get-Content "$Root/valkey-inventory.json" -Raw | ConvertFrom-Json
$shards = @($inventory.Shards)
$port = [int]$shards[0].Port
if (@($shards | Where-Object { $_.Port -ne $port }).Count) { throw 'All shards must use the same port.' }
$servers = @($inventory.Servers)
$clients = @($inventory.Clients)
$cli = "$Root/bin/valkey-cli"
$result = "$Root/$RunName"
$processes = @()
$samplers = @()
$sequence = 0
$measurements = [Collections.Generic.List[object]]::new()
$windows = [Collections.Generic.List[object]]::new()
$telemetry = $null

function Write-Json([string]$Path, $Value) {
    $Value | ConvertTo-Json -Depth 40 | Set-Content "$Path.tmp"
    [IO.File]::Move("$Path.tmp", $Path, $true)
}

function Invoke-Remote([string]$Address, [string]$Script) {
    $PSNativeCommandUseErrorActionPreference = $false
    $encoded = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes(
        '$ErrorActionPreference="Stop"; $PSNativeCommandUseErrorActionPreference=$true; ' + $Script))
    $output = @(& ssh -o BatchMode=yes -o LogLevel=ERROR -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 `
        "guser@$Address" "pwsh -NoProfile -EncodedCommand $encoded" 2>&1)
    if ($LASTEXITCODE -ne 0) { throw "Remote $Address failed: $output" }
    $json = @($output | Where-Object { "$_" -match '^\{' })[-1]
    if (-not $json) { throw "No JSON reply from $Address : $output" }
    return ($json | ConvertFrom-Json)
}

function Invoke-ClientHosts([string]$Script) {
    $addresses = @($clients | ForEach-Object { $_.Address } | Select-Object -Unique)
    $encoded = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes(
        '$ErrorActionPreference="Stop"; $PSNativeCommandUseErrorActionPreference=$true; ' + $Script))
    $addresses | ForEach-Object -Parallel {
        $PSNativeCommandUseErrorActionPreference = $false
        $output = @(& ssh -o BatchMode=yes -o LogLevel=ERROR -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 `
            "guser@$_" "pwsh -NoProfile -EncodedCommand $using:encoded" 2>&1)
        if ($LASTEXITCODE -ne 0) { throw "Client host $_ failed: $output" }
        $json = @($output | Where-Object { "$_" -match '^\{' })[-1]
        if (-not $json) { throw "No client JSON from $_ : $output" }
        $json | ConvertFrom-Json
    } -ThrottleLimit 4
}

function Command([string]$Address, [string[]]$Arguments) {
    $text = (& $cli --json -h $Address -p $port @Arguments | Out-String).Trim()
    if (-not $text) { throw "Empty reply: $Address $Arguments" }
    $reply = if ($Arguments[0] -eq 'INFO' -or ($Arguments[0] -eq 'CLUSTER' -and $Arguments[1] -in @('INFO','NODES'))) {
        $text
    } else {
        ConvertFrom-Json -InputObject $text -NoEnumerate
    }
    if ($reply -is [string] -and $reply -match '^(ERR |OOM |CLUSTERDOWN |NOAUTH |DENIED )') {
        throw "$Address $Arguments : $reply"
    }
    return ,$reply
}

function Info([string]$Address) {
    $fields = @{}
    foreach ($line in ((Command $Address @('INFO', 'ALL')) -split "`r?`n")) {
        if ($line -match '^([^#:\s]+):(.*)$') { $fields[$Matches[1]] = $Matches[2] }
    }
    return $fields
}

function Get-JobMap($Entry) {
    $map = @{}
    if ($Entry -is [pscustomobject]) {
        foreach ($property in $Entry.PSObject.Properties) { $map[$property.Name] = $property.Value }
    } elseif ($Entry -is [array] -and $Entry.Count % 2 -eq 0) {
        for ($i = 0; $i -lt $Entry.Count; $i += 2) { $map[[string]$Entry[$i]] = $Entry[$i + 1] }
    } else {
        throw 'Unexpected atomic migration job response.'
    }
    if (-not $map.ContainsKey('state') -or -not $map.ContainsKey('name')) { throw 'Incomplete migration job response.' }
    return $map
}

function Assert-Health([bool]$CheckClients = $true) {
    foreach ($server in $servers) {
        $info = Info $server.Address
        if ([long]$info.evicted_keys -ne 0) { throw "$($server.Vm) evicted keys." }
        if ([long]$info.used_memory_rss + [long]$info.current_cow_size -gt 230GB) {
            throw "$($server.Vm) exceeded the 230-GiB RSS plus fork-COW guard."
        }
        if ($info.role -eq 'master' -and [int]$info.connected_slaves -ne 1) {
            throw "$($server.Vm) lost its replica."
        }
        if ($info.role -eq 'slave' -and ($info.master_link_status -ne 'up' -or $info.master_sync_in_progress -ne '0')) {
            throw "$($server.Vm) is not synchronized."
        }
        if ($telemetry) {
            $telemetry.WriteLine((@{
                Utc=[DateTime]::UtcNow; Vm=$server.Vm; Memory=[long]$info.used_memory;
                Rss=[long]$info.used_memory_rss; CpuUser=$info.used_cpu_user; CpuSys=$info.used_cpu_sys;
                PrimaryOffset=$info.master_repl_offset; ReplicaOffset=$info.slave_repl_offset;
                Errors=$info.total_error_replies; ForkMicroseconds=$info.latest_fork_usec;
                CurrentCow=$info.current_cow_size; ReplicationBuffer=$info.mem_total_replication_buffers;
                NetworkInput=$info.total_net_input_bytes; NetworkOutput=$info.total_net_output_bytes;
                Commands=$info.total_commands_processed
            } | ConvertTo-Json -Compress))
        }
    }
    if (-not $CheckClients) { return }
    $failed = @(Invoke-ClientHosts @"
`$files=@(Get-ChildItem '$Root/$RunName' -Recurse -Filter '*failure.json' -ErrorAction SilentlyContinue);
@{ Failures=@(`$files | ForEach-Object { Get-Content `$_.FullName -Raw }) } | ConvertTo-Json -Depth 8 -Compress
"@)
    if (@($failed | ForEach-Object Failures).Count) { throw "Foreground worker failed: $($failed | ConvertTo-Json -Depth 8)" }
}

function Wait-Replicas {
    $sync = @()
    for ($i = 0; $i -lt $shards.Count; $i++) {
        $primary = Info $shards[$i].Address
        $offset = [long]$primary.master_repl_offset
        $started = [DateTime]::UtcNow
        $deadline = [DateTime]::UtcNow.AddMinutes(5)
        do {
            $replica = Info $servers[$i+6].Address
            if ($replica.master_link_status -eq 'up' -and $replica.master_sync_in_progress -eq '0' -and
                [long]$replica.slave_repl_offset -ge $offset -and $replica.master_replid -eq $primary.master_replid) { break }
            if ([DateTime]::UtcNow -gt $deadline) { throw "Replica did not catch up for $($shards[$i].Address)." }
            Start-Sleep -Milliseconds 100
        } while ($true)
        $sync += @{
            Primary=$shards[$i].Address; Replica=$servers[$i+6].Address;
            RequiredOffset=$offset; ObservedOffset=[long]$replica.slave_repl_offset;
            ObservedUtc=[DateTime]::UtcNow; WaitSeconds=([DateTime]::UtcNow-$started).TotalSeconds
        }
    }
    if (Test-Path $result) {
        Write-Json "$result/replication-$([DateTime]::UtcNow.ToString('HHmmssfff')).json" $sync
    }
}

function Moved-Keys([int]$Index) {
    $slots = $shards[$Index].EndSlot - $shards[$Index].StartSlot + 1
    $moving = [int][Math]::Floor($slots / 10)
    return [long]([Math]::Floor($KeyCount / $slots) * $moving + [Math]::Min($KeyCount % $slots, $moving))
}

function Assert-Counts([bool]$Moved) {
    Wait-Replicas
    $counts = for ($i = 0; $i -lt 6; $i++) {
        $expected = [long]$KeyCount
        if ($Moved) {
            if ($i -lt 3) { $expected -= Moved-Keys $i } else { $expected += Moved-Keys ($i - 3) }
        }
        foreach ($index in @($i, ($i + 6))) {
            $count = [long](Command $servers[$index].Address @('DBSIZE'))
            if ($count -ne $expected) { throw "$($servers[$index].Vm): $count keys, expected $expected." }
            @{ Vm=$servers[$index].Vm; Count=$count; Expected=$expected }
        }
    }
    Write-Json "$result/counts-$([DateTime]::UtcNow.ToString('HHmmssfff')).json" $counts
    foreach ($shard in $shards) {
        $slots = Command $shard.Address @('CLUSTER','SLOTS')
        for ($i = 0; $i -lt 3; $i++) {
            $slot = $shards[$i].StartSlot
            $expected = $shards[$(if ($Moved) { $i+3 } else { $i })].Address
            $entry = @($slots | Where-Object { [int]$_[0] -le $slot -and [int]$_[1] -ge $slot })
            if ($entry.Count -ne 1 -or $entry[0][2][0] -ne $expected) {
                throw "Slot $slot ownership has not converged on $($shard.Address)."
            }
        }
    }
}

function Start-Clients([string]$Name, [bool]$Loading, [int]$Reads) {
    $script:processes = @()
    for ($i = 0; $i -lt $clients.Count; $i++) {
        $directory = "$Root/$RunName/$Name/client-$i"
        $config = @{
            Address=$shards[0].Address; Port=$port; ClusterBench=$true; Online=$true;
            SkipLoad=(-not $Loading); NumThreads=@(64); UseFixedWorkerPool=$true;
            Client='GarnetClientSession'; BatchSize=@(64); KeyLength=8; ValueLength=1024;
            DbSize=$KeyCount; OpWorkload=@('GET','SET'); OpPercent=@($Reads,(100-$Reads));
            MigrationDataset="$Root/valkey-dataset.json"; MigrationWorkloadDirectory=$directory;
            MigrationClientCount=6; MigrationClientIndex=$i; MigrationRequestTimeoutMs=60000;
            WorkloadSeed=(48271+$i); RunTime=0; ReplicaOpsPercent=0
        } | ConvertTo-Json -Compress
        $base64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($config))
        $cpu = if ($i -in @(1,3)) { '64-127' } else { '0-63' }
        $reply = Invoke-Remote $clients[$i].Address @"
if (Test-Path '$directory') { throw 'Client directory already exists' }
New-Item -ItemType Directory '$directory' -Force | Out-Null
[IO.File]::WriteAllText('$directory/options.json',[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('$base64')))
`$p=Start-Process taskset -ArgumentList '-c','$cpu','dotnet','$Root/client/Resp.benchmark.dll','--config','$directory/options.json' -PassThru -RedirectStandardOutput '$directory/stdout.log' -RedirectStandardError '$directory/stderr.log'
@{ ProcessId=`$p.Id; Directory='$directory'; Client=$i; Address='$($clients[$i].Address)' } | ConvertTo-Json -Compress
"@
        $script:processes += $reply
    }
    $deadline = [DateTime]::UtcNow.AddMinutes($(if ($Loading) { 90 } else { 5 }))
    do {
        $status = @(Invoke-ClientHosts @"
`$dirs=@(Get-ChildItem '$Root/$RunName/$Name' -Directory);
`$ready=@(`$dirs | Where-Object { Test-Path (Join-Path `$_.FullName '$(if ($Loading) { 'loaded.json' } else { 'ready.json' })') }).Count
`$failed=@(`$dirs | ForEach-Object { Get-ChildItem `$_.FullName -Filter '*failure.json'; if ((Test-Path (Join-Path `$_.FullName 'stderr.log')) -and (Get-Item (Join-Path `$_.FullName 'stderr.log')).Length -gt 0) { Get-Item (Join-Path `$_.FullName 'stderr.log') } })
if ('$Loading' -eq 'False') {
    foreach (`$dir in `$dirs) {
        `$path=Join-Path `$dir.FullName 'ready.json'
        if (-not (Test-Path `$path)) { continue }
        `$actual=Get-Content `$path -Raw | ConvertFrom-Json
        if (`$actual.NumThreads.Count -ne 1 -or `$actual.NumThreads[0] -ne 64 -or
            `$actual.BatchSize.Count -ne 1 -or `$actual.BatchSize[0] -ne 64 -or
            -not `$actual.UseFixedWorkerPool -or `$actual.Client -ne 'GarnetClientSession') {
            throw "Effective client settings do not match the experiment: `$(Get-Content `$path -Raw)"
        }
    }
}
@{ Ready=`$ready; Failures=@(`$failed | ForEach-Object { Get-Content `$_.FullName -Raw }) } | ConvertTo-Json -Depth 8 -Compress
"@)
        if (@($status | ForEach-Object Failures).Count) { throw "Client startup/load failed: $($status | ConvertTo-Json -Depth 8)" }
        $ready = ($status | Measure-Object Ready -Sum).Sum
        if ($ready -eq 6) { break }
        if ([DateTime]::UtcNow -gt $deadline) { throw "Client readiness deadline exceeded ($ready/6)." }
        if ($Loading) {
            $counts = @($shards | ForEach-Object { Command $_.Address @('DBSIZE') })
            Write-Host "$([DateTime]::UtcNow.ToString('o')) LOAD ready=$ready/6 counts=$($counts -join ',')"
            foreach ($server in $servers) {
                $info = Info $server.Address
                if ([long]$info.used_memory_rss -gt 230GB -or [long]$info.evicted_keys -ne 0) { throw 'Load memory/eviction guard failed.' }
            }
        }
        Start-Sleep -Seconds $(if ($Loading) { 5 } else { 1 })
    } while ($true)
}

function Control([string]$Name, [bool]$Running, [bool]$Validate = $false, [bool]$Stop = $false,
    [Nullable[DateTime]]$StartUtc = $null, [Nullable[DateTime]]$EndUtc = $null) {
    $script:sequence++
    $control = @{
        Sequence=$sequence; Phase=$Name; Running=$Running; Validate=$Validate; Stop=$Stop
        WindowStartUtc=$StartUtc; WindowEndUtc=$EndUtc
    } | ConvertTo-Json -Compress
    $base64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($control))
    $path = "$Root/$RunName/mix-$script:mix"
    $replies = @(Invoke-ClientHosts @"
`$dirs=@(Get-ChildItem '$path' -Directory);
foreach (`$dir in `$dirs) {
    `$request=Join-Path `$dir.FullName 'request.json'
    [IO.File]::WriteAllText("`$request.tmp",[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('$base64')))
    [IO.File]::Move("`$request.tmp", `$request, `$true)
}
`$deadline=[DateTime]::UtcNow.AddMinutes(10)
do {
    `$failures=@(`$dirs | ForEach-Object { Get-ChildItem `$_.FullName -Filter '*failure.json' })
    if (`$failures.Count) { throw (`$failures | ForEach-Object { Get-Content `$_.FullName -Raw } | Out-String) }
    `$files=@(`$dirs | ForEach-Object { Join-Path `$_.FullName 'reply-$sequence.json' })
    if (@(`$files | Where-Object { -not (Test-Path `$_) }).Count -eq 0) { break }
    foreach (`$dir in `$dirs) {
        if (Test-Path (Join-Path `$dir.FullName 'reply-$sequence.json')) { continue }
        `$clientId=(Get-Content (Join-Path `$dir.FullName 'ready.json') -Raw | ConvertFrom-Json).ProcessId
        if (-not (Get-Process -Id `$clientId -ErrorAction SilentlyContinue)) {
            `$stderr=Get-Content (Join-Path `$dir.FullName 'stderr.log') -Tail 20 | Out-String
            throw "Client `$clientId exited before acknowledging phase $sequence in `$(`$dir.FullName): `$stderr"
        }
    }
    if ([DateTime]::UtcNow -gt `$deadline) { throw 'Phase acknowledgement deadline exceeded' }
    Start-Sleep -Milliseconds 20
} while (`$true)
@{ Replies=@(`$files | ForEach-Object { Get-Content `$_ -Raw | ConvertFrom-Json }) } | ConvertTo-Json -Depth 40 -Compress
"@)
    Write-Json "$result/mix-$script:mix-control-$sequence.json" $replies
    if ($StartUtc -and $EndUtc) {
        $script:windows.Add(@{ Name=$Name; ReadPercent=$script:mix; StartUtc=$StartUtc; EndUtc=$EndUtc; Replies=$replies })
        Write-Json "$result/windows.json" $script:windows.ToArray()
    }
    return $replies
}

function Migrate([bool]$Reverse, [string]$Label) {
    $jobs = @()
    $allStart = [DateTime]::UtcNow
    for ($i = 0; $i -lt 3; $i++) {
        $from = if ($Reverse) { $i + 3 } else { $i }
        $to = if ($Reverse) { $i } else { $i + 3 }
        $source = $shards[$from].Address
        $targetId = Command $shards[$to].Address @('CLUSTER','MYID')
        $rangeStart = $shards[$i].StartSlot
        $rangeEnd = $rangeStart + [int][Math]::Floor(($shards[$i].EndSlot - $rangeStart + 1) / 10) - 1
        $prior = @(foreach ($entry in (Command $source @('CLUSTER','GETSLOTMIGRATIONS'))) { (Get-JobMap $entry).name })
        $start = [DateTime]::UtcNow
        $reply = Command $source @('CLUSTER','MIGRATESLOTS','SLOTSRANGE',"$rangeStart","$rangeEnd",'NODE',"$targetId")
        if ($reply -ne 'OK') { throw "Atomic migration was not accepted: $reply" }
        $jobs += [pscustomobject]@{
            Source=$source; Target=$shards[$to].Address; FirstSlot=$rangeStart; LastSlot=$rangeEnd;
            Prior=$prior; StartUtc=$start; EndUtc=$null; Keys=(Moved-Keys $i); Job=$null
        }
    }
    $timer = [Diagnostics.Stopwatch]::StartNew()
    $nextHealth = 2.0
    do {
        foreach ($job in $jobs | Where-Object { -not $_.EndUtc }) {
            $entries = Command $job.Source @('CLUSTER','GETSLOTMIGRATIONS')
            foreach ($entry in $entries) {
                $map = Get-JobMap $entry
                if ($map.operation -ne 'EXPORT' -or $map.name -in $job.Prior) { continue }
                if ($map.state -in @('failed','cancelled')) { throw "Migration failed: $($map | ConvertTo-Json -Compress)" }
                $job.Job = $map
                if ($map.state -eq 'success') { $job.EndUtc = [DateTime]::UtcNow }
            }
        }
        if (@($jobs | Where-Object { -not $_.EndUtc }).Count -eq 0) { break }
        if ($timer.Elapsed.TotalSeconds -ge $nextHealth) {
            Assert-Health $false
            $nextHealth = $timer.Elapsed.TotalSeconds + 2
        }
        if ($timer.Elapsed.TotalMinutes -gt 15) { throw 'Atomic migration exceeded 15 minutes.' }
        Start-Sleep -Milliseconds 20
    } while ($true)
    $end = ($jobs.EndUtc | Sort-Object | Select-Object -Last 1)
    Wait-Replicas
    $replicasCaughtUp = [DateTime]::UtcNow
    foreach ($job in $jobs) {
        $seconds = ($job.EndUtc - $job.StartUtc).TotalSeconds
        $script:measurements.Add(@{
            Label=$Label; Reverse=$Reverse; ReadPercent=$script:mix;
            Source=$job.Source; Target=$job.Target; FirstSlot=$job.FirstSlot; LastSlot=$job.LastSlot;
            StartUtc=$job.StartUtc; EndUtc=$job.EndUtc; Seconds=$seconds; Keys=$job.Keys;
            ReplicasCaughtUpUtc=$replicasCaughtUp;
            UsefulGBps=($job.Keys * 1032 / 1e9 / $seconds); PairsPerSecond=($job.Keys / $seconds); Job=$job.Job
        })
    }
    $seconds = ($end - $allStart).TotalSeconds
    $total = ($jobs | Measure-Object Keys -Sum).Sum
    $aggregate = @{
        Label=$Label; Reverse=$Reverse; Aggregate=$true; ReadPercent=$script:mix; StartUtc=$allStart; EndUtc=$end;
        Seconds=$seconds; Keys=$total; UsefulGBps=($total * 1032 / 1e9 / $seconds); PairsPerSecond=($total / $seconds)
        ReplicasCaughtUpUtc=$replicasCaughtUp; ReplicaCatchupObservedSeconds=($replicasCaughtUp-$end).TotalSeconds
    }
    $script:measurements.Add($aggregate)
    Write-Json "$result/migrations.json" $script:measurements.ToArray()
    Write-Host "$([DateTime]::UtcNow.ToString('o')) $Label seconds=$([Math]::Round($seconds,3)) GB/s=$([Math]::Round($aggregate.UsefulGBps,3))"
    return $aggregate
}

if ($Action -eq 'Setup') {
    for ($i = 0; $i -lt $servers.Count; $i++) {
        $address = $servers[$i].Address
        $config = @"
bind $address
port $port
protected-mode no
daemonize yes
dir $Root/server
pidfile $Root/server/server.pid
logfile $Root/server/server.log
cluster-enabled yes
cluster-config-file nodes.conf
cluster-node-timeout 60000
cluster-announce-ip $address
save ""
appendonly no
maxmemory 192gb
maxmemory-policy noeviction
maxclients 50000
timeout 0
tcp-backlog 65535
tcp-keepalive 60
io-threads $IoThreads
hz 10
dynamic-hz yes
repl-diskless-sync yes
repl-diskless-sync-delay 0
repl-compression no
repl-diskless-load flush-before-load
repl-disable-tcp-nodelay no
repl-backlog-size 4gb
repl-backlog-ttl 0
client-output-buffer-limit replica 16gb 8gb 120
client-output-buffer-limit normal 0 0 0
slot-migration-max-failover-repl-bytes 1048576
cluster-slot-migration-log-max-len 1000
rdbcompression no
"@
        $base64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($config))
        $reply = Invoke-Remote $address @"
New-Item -ItemType Directory '$Root/server' -Force | Out-Null
[IO.File]::WriteAllText('$Root/server/valkey.conf',[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('$base64')))
if (Test-Path '$Root/server/server.pid') {
    `$serverId=[int](Get-Content '$Root/server/server.pid')
    if ((Get-Item "/proc/`$serverId/exe").Target -ne '$Root/bin/valkey-server') { throw 'Pidfile does not identify this experiment server' }
} else {
    prlimit --nofile=131072:131072 -- '$Root/bin/valkey-server' '$Root/server/valkey.conf' | Out-Null
}
`$deadline=[DateTime]::UtcNow.AddSeconds(10)
while (-not (Test-Path '$Root/server/server.pid')) {
    if ([DateTime]::UtcNow -gt `$deadline) { throw (Get-Content '$Root/server/server.log' -Tail 30 | Out-String) }
    Start-Sleep -Milliseconds 20
}
@{ Pid=(Get-Content '$Root/server/server.pid'); Address='$address' } | ConvertTo-Json -Compress
"@
        Write-Host "Started $address PID $($reply.Pid)"
    }
    for ($i = 1; $i -lt $servers.Count; $i++) {
        $null = Command $shards[0].Address @('CLUSTER','MEET',$servers[$i].Address,"$port")
    }
    $deadline = [DateTime]::UtcNow.AddMinutes(2)
    do {
        $complete = $true
        foreach ($server in $servers) {
            if ((Command $server.Address @('CLUSTER','INFO')) -notmatch 'cluster_known_nodes:12') { $complete = $false }
        }
        if ($complete) { break }
        if ([DateTime]::UtcNow -gt $deadline) { throw 'Cluster meet did not converge.' }
        Start-Sleep -Seconds 1
    } while ($true)
    for ($i = 0; $i -lt 6; $i++) {
        if ((Command $shards[$i].Address @('CLUSTER','INFO')) -match 'cluster_slots_assigned:0(?:\r?\n|$)') {
            $null = Command $shards[$i].Address @('CLUSTER','ADDSLOTSRANGE',"$($shards[$i].StartSlot)","$($shards[$i].EndSlot)")
        } else {
            $nodes = Command $shards[$i].Address @('CLUSTER','NODES')
            $self = @($nodes -split "`r?`n" | Where-Object { $_ -match 'myself' })[0]
            if ($self -notmatch "(?:^| )$($shards[$i].StartSlot)-$($shards[$i].EndSlot)(?: |$)") {
                $null = Command $shards[$i].Address @('CLUSTER','ADDSLOTSRANGE',"$($shards[$i].StartSlot)","$($shards[$i].EndSlot)")
            }
        }
        $id = Command $shards[$i].Address @('CLUSTER','MYID')
        $null = Command $servers[$i+6].Address @('CLUSTER','REPLICATE',"$id")
    }
    Start-Sleep -Seconds 10
    Wait-Replicas
    Assert-Health
    Write-Host 'SETUP COMPLETE: six primaries, each with a dedicated replica.'
    return
}

if (Test-Path $result) { throw "Run already exists: $result" }
New-Item -ItemType Directory $result | Out-Null
if ($Action -eq 'Restore') {
    $script:mix = 0
    $null = Migrate $true 'restore'
    Assert-Counts $false
    return
}
Write-Json "$result/specification.json" @{
    KeyCountPerPrimary=$KeyCount; KeyBytes=8; ValueBytes=1024; Replicas=1;
    ClientProcesses=6; WorkersPerProcess=64; UseFixedWorkerPool=$true; BatchSize=64;
    Client='GarnetClientSession'; ReadPercent=$ReadPercent; Repetitions=$Repetitions; WindowSeconds=$WindowSeconds;
    NominalVmOutboundGBps=6.75; Migration='Valkey atomic, three disjoint pairs, first floor(slot count / 10) slots';
    Latency='Logical command issue to observed asynchronous reply completion, including redirect retries and client scheduling';
    Persistence='No AOF or scheduled saves; diskless replication send/receive; rdbcompression no'
}
try {
    if ($FlushExperimentData) {
        foreach ($shard in $shards) { $null = Command $shard.Address @('FLUSHALL','SYNC') }
        Wait-Replicas
    }
    if ($Load) {
        Start-Clients 'load' $true 95
        $processes = @()
    }
    Assert-Counts $false
    foreach ($server in $servers) {
        $info = Info $server.Address
        Write-Json "$result/$($server.Vm)-initial-info.json" $info
        Write-Json "$result/$($server.Vm)-effective-config.json" (Command $server.Address @(
            'CONFIG','GET','save','appendonly','maxmemory','maxmemory-policy','maxclients','io-threads',
            'repl-diskless-sync','repl-diskless-load','repl-backlog-size','repl-disable-tcp-nodelay',
            'client-output-buffer-limit','slot-migration-max-failover-repl-bytes','rdbcompression',
            'tcp-backlog','tcp-keepalive','cluster-enabled','cluster-announce-ip','bind','port'))
        $null = Command $server.Address @('CONFIG','RESETSTAT')
        $peer = if ($server.Address -eq $shards[0].Address) { $shards[1].Address } else { $shards[0].Address }
        $reply = Invoke-Remote $server.Address @"
`$p=Start-Process pwsh -ArgumentList '-NoProfile','-File','$Root/sample-nic.ps1','-Peer','$peer','-OutputPath','$Root/$RunName-$($server.Vm)-nic.csv' -PassThru -RedirectStandardOutput '$Root/$RunName-$($server.Vm)-nic-stdout.log' -RedirectStandardError '$Root/$RunName-$($server.Vm)-nic-error.log'
@{ Pid=`$p.Id; Address='$($server.Address)'; Vm='$($server.Vm)' } | ConvertTo-Json -Compress
"@
        $samplers += $reply
    }
    $telemetry = [IO.StreamWriter]::new("$result/server-telemetry.jsonl")
    $telemetry.AutoFlush = $true
    foreach ($mix in $ReadPercent) {
        $script:mix = $mix
        $sequence = 0
        Start-Clients "mix-$mix" $false $mix
        $null = Control 'warmup' $true
        Start-Sleep -Seconds 5
        if (-not $BaselineOnly) {
            $warmup = Migrate $false 'warmup-forward'
            $null = Control 'warmup-paused' $false $true
            Assert-Counts $true
            $null = Migrate $true 'warmup-return'
            Assert-Counts $false
        }
        $null = Control 'baseline' $true
        $start = [DateTime]::UtcNow
        Start-Sleep -Seconds $WindowSeconds
        $end = [DateTime]::UtcNow
        $null = Control 'baseline-complete' $false $false $false $start $end
        for ($pass = 1; -not $BaselineOnly -and $pass -le $Repetitions; $pass++) {
            $null = Control "migration-$pass" $true
            Start-Sleep -Seconds 2
            $forward = Migrate $false "pass-$pass"
            $null = Control "migration-$pass-complete" $false $true $false $forward.StartUtc $forward.EndUtc
            Assert-Counts $true
            if ($pass -eq $Repetitions) {
                $null = Control 'recovery' $true
                $start = [DateTime]::UtcNow
                Start-Sleep -Seconds $WindowSeconds
                $end = [DateTime]::UtcNow
                $null = Control 'recovery-complete' $false $true $false $start $end
            }
            $null = Migrate $true "return-$pass"
            Assert-Counts $false
        }
        $null = Control 'stopped' $false $true $true
        $processes = @()
        Assert-Health
    }
    Write-Json "$result/completed.json" @{ Utc=[DateTime]::UtcNow; Status='validated'; KeyCountPerPrimary=$KeyCount }
} catch {
    Write-Json "$result/failed.json" @{ Utc=[DateTime]::UtcNow; Error=$_.ToString(); Stack=$_.ScriptStackTrace }
    throw
} finally {
    if ($null -ne $telemetry) { $telemetry.Dispose() }
    foreach ($process in $processes) {
        $null = Invoke-Remote $process.Address "Stop-Process -Id $($process.ProcessId) -ErrorAction SilentlyContinue; @{ Stopped=$($process.ProcessId) } | ConvertTo-Json -Compress"
    }
    foreach ($sampler in $samplers) {
        $null = Invoke-Remote $sampler.Address "Stop-Process -Id $($sampler.Pid); @{ Stopped=$($sampler.Pid) } | ConvertTo-Json -Compress"
        & scp -o BatchMode=yes -o StrictHostKeyChecking=accept-new "guser@$($sampler.Address):$Root/$RunName-$($sampler.Vm)-nic.csv" "$result/$($sampler.Vm)-nic.csv"
    }
}
