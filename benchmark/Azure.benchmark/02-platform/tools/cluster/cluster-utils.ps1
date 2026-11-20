function Get-ClusterNodeName {
    param([object]$Node)
    if ($Node.Name) { return $Node.Name }
    return $Node.Vm
}

function Resolve-ClusterNodes {
    param([object[]]$Nodes)

    if (-not $Nodes.Count) { throw 'Cluster definition must contain Nodes.' }
    $byName = @{}
    $resolved = @()
    foreach ($node in $Nodes) {
        if ($node.Vm -isnot [string] -or $node.Vm -notmatch '^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$') {
            throw 'Each node must have a valid short VM name.'
        }
        $name = Get-ClusterNodeName -Node $node
        if ($name -isnot [string] -or ($name -ne $node.Vm -and $name -ne "$($node.Vm):$($node.Port)")) {
            throw "Invalid VM instance name: $name"
        }
        if ($byName.ContainsKey($name)) { throw "Duplicate VM instance: $name" }
        if ($node.Role -notin @('Primary', 'Replica')) { throw "Invalid role for $($node.Vm)." }
        $allowed = @('Vm', 'Name', 'Role', 'Slots', 'Primary', 'Ip', 'Port', 'Cpu')
        foreach ($property in $node.PSObject.Properties.Name) {
            if ($property -notin $allowed) { throw "Unknown node property: $property" }
        }
        $copy = [pscustomobject]@{
            Vm = $node.Vm
            Name = $name
            Role = $node.Role
            Slots = $node.Slots
            Primary = $node.Primary
            Ip = $node.Ip
            Port = $node.Port
        }
        if ($null -ne $node.Cpu) {
            if (($node.Cpu -isnot [int] -and $node.Cpu -isnot [long]) -or $node.Cpu -lt 0) {
                throw 'CPU IDs must be nonnegative integers.'
            }
            $copy | Add-Member Cpu $node.Cpu
        }
        if ($copy.Role -eq 'Primary' -and $copy.Primary) { throw "Primary $($copy.Vm) cannot replicate another node." }
        if ($copy.Role -eq 'Replica' -and $null -ne $copy.Slots) { throw "Replica $($copy.Vm) cannot own slots." }
        $byName[$copy.Name] = $copy
        $resolved += $copy
    }

    $primaries = @($resolved | Where-Object Role -eq 'Primary')
    if ($primaries.Count -lt 1 -or $primaries.Count -gt 16384) { throw 'A cluster needs between 1 and 16384 primaries.' }
    foreach ($replica in $resolved | Where-Object Role -eq 'Replica') {
        $targets = @($primaries | Where-Object {
            $_.Name -eq $replica.Primary -or $_.Vm -eq $replica.Primary -or
                "$($_.Vm):$($_.Port)" -eq $replica.Primary
        })
        if (-not $replica.Primary -or $targets.Count -eq 0) {
            throw "Replica $($replica.Vm) must reference a declared primary."
        }
        if ($targets.Count -ne 1) { throw "Primary '$($replica.Primary)' is ambiguous; use VM:port to select one instance." }
        $replica.Primary = $targets[0].Name
    }

    $automatic = @($primaries | Where-Object { $_.Slots -is [string] -and $_.Slots -eq 'auto' })
    if ($automatic.Count -gt 0 -and $automatic.Count -ne $primaries.Count) {
        throw 'Use either explicit ranges for every primary or auto for every primary, not both.'
    }
    if ($automatic.Count) {
        $start = 0
        $width = [int][math]::Floor(16384 / $primaries.Count)
        $remainder = 16384 % $primaries.Count
        for ($i = 0; $i -lt $primaries.Count; $i++) {
            $length = $width + [int]($i -lt $remainder)
            $primaries[$i].Slots = ,@($start, ($start + $length - 1))
            $start += $length
        }
    }

    $assigned = [System.Collections.Generic.HashSet[int]]::new()
    foreach ($primary in $primaries) {
        if ($primary.Slots -isnot [array]) { throw "Missing slot ranges for $($primary.Vm)." }
        foreach ($range in $primary.Slots) {
            if ($range -isnot [array] -or $range.Count -ne 2) { throw "Invalid slot range for $($primary.Vm)." }
            foreach ($value in $range) {
                if (($value -isnot [int] -and $value -isnot [long]) -or $value -lt 0 -or $value -gt 16383) {
                    throw "Slots must be integers between 0 and 16383 ($($primary.Vm))."
                }
            }
            if ($range[0] -gt $range[1]) { throw "Reversed slot range for $($primary.Vm)." }
            foreach ($slot in $range[0]..$range[1]) {
                if (-not $assigned.Add($slot)) { throw "Overlapping slot assignment: $slot" }
            }
        }
    }
    if ($assigned.Count -ne 16384) { throw "Slot assignments must cover all 16384 slots; found $($assigned.Count)." }
    return $resolved
}

function Expand-ClusterDefinitionNodes {
    param([object]$Definition, [hashtable]$ProcessorIds = @{})

    $properties = $Definition.PSObject.Properties.Name
    if ($properties -contains 'Nodes') {
        if ($properties -contains 'Primaries' -or $properties -contains 'Replicas') {
            throw 'Use Nodes or Primaries/Replicas, not both.'
        }
        if ($Definition.Nodes -isnot [array]) { throw 'Nodes must be an array.' }
        return $Definition.Nodes
    }

    $nodes = [System.Collections.Generic.List[object]]::new()
    $counts = @{}
    $legacyVms = @{}
    $nextPorts = @{}
    $usedPorts = @{}
    $processorVms = @{}
    $defaultPort = if ($null -ne $Definition.Port) { $Definition.Port } else { 7000 }
    foreach ($role in @('Primary', 'Replica')) {
        $name = if ($role -eq 'Primary') { 'Primaries' } else { 'Replicas' }
        if ($role -eq 'Replica' -and $properties -notcontains $name) { continue }
        $groups = $Definition.$name
        if ($groups -isnot [array] -or ($role -eq 'Primary' -and $groups.Count -eq 0)) {
            throw "$name must be an array$(if ($role -eq 'Primary') { ' with at least one group' })."
        }
        foreach ($group in $groups) {
            if ($group -isnot [pscustomobject]) { throw "Each $name group must be an object." }
            $allowed = if ($role -eq 'Primary') { @('VMs', 'Slots') } else { @('VMs', 'Primary') }
            foreach ($property in $group.PSObject.Properties.Name) {
                if ($property -notin $allowed) { throw "Unknown $name group property: $property" }
            }
            if ($group.VMs -isnot [array] -or $group.VMs.Count -eq 0) {
                throw "$name group VMs must be a nonempty array."
            }
            if ($role -eq 'Primary') {
                $automatic = $group.Slots -is [string] -and $group.Slots -eq 'auto'
                if (-not $automatic -and $group.Slots -isnot [array]) {
                    throw 'Primary group Slots must be auto or explicit ranges.'
                }
            } elseif ($group.Primary -isnot [string] -or -not $group.Primary) {
                throw 'Replica groups must name one primary using Primary.'
            }
            $groupCount = 0
            foreach ($entry in $group.VMs) {
                $useNproc = $false
                if ($entry -is [string]) {
                    $vm = $entry
                    $count = 1
                } elseif ($entry -is [pscustomobject]) {
                    foreach ($property in $entry.PSObject.Properties.Name) {
                        if ($property -notin @('name', 'count', 'port')) { throw "Unknown VMs entry property: $property" }
                    }
                    $vm = $entry.name
                    $count = $entry.count
                    $useNproc = $count -is [string] -and $count -eq 'nproc'
                    if ($entry.PSObject.Properties.Name -notcontains 'count' -or
                        (-not $useNproc -and (($count -isnot [int] -and $count -isnot [long]) -or $count -lt 1))) {
                        throw "VM count must be a positive integer or 'nproc'."
                    }
                } else {
                    throw 'VMs entries must be objects with name and count, or legacy VM strings.'
                }
                if ($vm -isnot [string] -or $vm -notmatch '^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$') {
                    throw 'Each node must have a valid short VM name.'
                }
                if ($processorVms.ContainsKey($vm) -or ($useNproc -and $counts.ContainsKey($vm))) {
                    throw "nproc requires exactly one VMs entry per physical VM: $vm"
                }
                if ($useNproc) {
                    if ($Definition.System -ne 'valkey') { throw 'nproc placement is supported only for Valkey.' }
                    if (-not $ProcessorIds.ContainsKey($vm)) { throw "nproc requires processor discovery for $vm." }
                    $cpus = @(ConvertFrom-ClusterCpuList -Text ($ProcessorIds[$vm] -join ','))
                    $count = $cpus.Count
                    $processorVms[$vm] = $true
                }
                if ($counts.ContainsKey($vm) -and ($entry -is [string] -or $legacyVms.ContainsKey($vm))) {
                    throw "Duplicate VM: $vm. Use name/count entries for multiple instances."
                }
                if ($entry -is [string]) { $legacyVms[$vm] = $true }
                $offset = if ($counts.ContainsKey($vm)) { $counts[$vm] } else { 0 }
                $port = if ($nextPorts.ContainsKey($vm)) { $nextPorts[$vm] } else { $defaultPort }
                if ($entry -is [pscustomobject] -and $entry.PSObject.Properties.Name -contains 'port') { $port = $entry.port }
                if ($port -is [array]) {
                    if ($port.Count -ne $count) { throw "Explicit port array must contain exactly count ports on $vm." }
                    $ports = $port
                } else {
                    if (($port -isnot [int] -and $port -isnot [long]) -or $port -lt 1 -or $port -gt 65535) {
                        throw "Starting port must be an integer between 1 and 65535 on $vm."
                    }
                    $lastPort = [long]$port + $count - 1
                    if ($lastPort -gt 65535) { throw "Instance ports exceed 65535 on $vm." }
                    if ($Definition.System -eq 'valkey' -and ($lastPort -gt 55535 -or $count -gt 10000)) {
                        throw "Valkey client and cluster bus ports must not overlap or exceed 65535 on $vm."
                    }
                    $ports = @($port..$lastPort)
                }
                if (-not $usedPorts.ContainsKey($vm)) { $usedPorts[$vm] = [System.Collections.Generic.HashSet[int]]::new() }
                $instanceIndex = 0
                foreach ($instancePort in $ports) {
                    if (($instancePort -isnot [int] -and $instancePort -isnot [long]) -or $instancePort -lt 1 -or $instancePort -gt 65535) {
                        throw "Instance ports must be integers between 1 and 65535 on $vm."
                    }
                    if ($Definition.System -eq 'valkey' -and $instancePort -gt 55535) { throw "Valkey cluster bus ports exceed 65535 on $vm." }
                    if (-not $usedPorts[$vm].Add([int]$instancePort) -or
                        ($Definition.System -eq 'valkey' -and -not $usedPorts[$vm].Add([int]($instancePort + 10000)))) {
                        throw "Duplicate instance port or overlapping Valkey client and cluster bus ports on $vm."
                    }
                    $node = [pscustomobject]@{ Vm = $vm; Role = $role; Port = [int]$instancePort }
                    if ($useNproc) { $node | Add-Member Cpu $cpus[$instanceIndex] }
                    if ($role -eq 'Primary') { $node | Add-Member -NotePropertyName Slots -NotePropertyValue $group.Slots }
                    else { $node | Add-Member -NotePropertyName Primary -NotePropertyValue $group.Primary }
                    $nodes.Add($node)
                    $instanceIndex++
                }
                $nextPort = [int](($ports | Measure-Object -Maximum).Maximum) + 1
                if ($nextPorts.ContainsKey($vm)) { $nextPort = [Math]::Max($nextPorts[$vm], $nextPort) }
                $nextPorts[$vm] = $nextPort
                $counts[$vm] = $offset + $count
                $groupCount += $count
            }
            if ($role -eq 'Primary' -and -not $automatic -and $group.Slots.Count -gt 0 -and $groupCount -ne 1) {
                throw 'Explicit slot assignments require one VM instance per primary group.'
            }
        }
    }
    foreach ($node in $nodes) {
        $name = if ($counts[$node.Vm] -eq 1) { $node.Vm } else { "$($node.Vm):$($node.Port)" }
        $node | Add-Member -NotePropertyName Name -NotePropertyValue $name
        $node
    }
}

function Read-ClusterDefinitionDocument {
    param([string]$Path, [switch]$RequireInstanceConfig)

    $definitionPath = (Resolve-Path -LiteralPath $Path -ErrorAction Stop).Path
    $json = Get-Content -LiteralPath $definitionPath -Raw
    $document = [System.Text.Json.JsonDocument]::Parse($json)
    $document.Dispose()
    $definition = $json | ConvertFrom-Json
    $allowed = @('SchemaVersion', 'Kind', 'System', 'InstanceConfig', 'VmDomain', 'SshUser', 'Port', 'Nodes', 'Primaries', 'Replicas')
    foreach ($property in $definition.PSObject.Properties.Name) {
        if ($property -notin $allowed) { throw "Unknown cluster definition property: $property" }
    }
    if (($definition.SchemaVersion -isnot [int] -and $definition.SchemaVersion -isnot [long]) -or
        $definition.SchemaVersion -ne 1 -or $definition.Kind -ne 'Cluster') { throw 'Expected a SchemaVersion 1 Cluster definition.' }
    if ($definition.System -notin @('garnet', 'valkey')) { throw 'System must be garnet or valkey.' }
    if ($definition.PSObject.Properties.Name -contains 'VmDomain' -and ($definition.VmDomain -isnot [string] -or
        [Uri]::CheckHostName($definition.VmDomain) -ne [UriHostNameType]::Dns -or
        $definition.VmDomain -match '[^a-zA-Z0-9.-]')) {
        throw 'VmDomain must be a DNS domain name.'
    }
    if ($definition.PSObject.Properties.Name -contains 'SshUser' -and
        ($definition.SshUser -isnot [string] -or $definition.SshUser -notmatch '^[a-zA-Z_][a-zA-Z0-9_.-]*$')) {
        throw 'SshUser must be a valid SSH username.'
    }
    if ($definition.PSObject.Properties.Name -contains 'Port' -and
        (($definition.Port -isnot [int] -and $definition.Port -isnot [long]) -or $definition.Port -lt 1 -or $definition.Port -gt 65535)) {
        throw 'Port must be an integer between 1 and 65535.'
    }
    if ($definition.InstanceConfig -isnot [string] -or -not $definition.InstanceConfig) { throw 'InstanceConfig is required.' }
    $instancePath = $definition.InstanceConfig
    if (-not [IO.Path]::IsPathRooted($instancePath)) {
        $instancePath = Join-Path (Split-Path -Parent $definitionPath) $instancePath
    }
    if ($RequireInstanceConfig -and -not (Test-Path -LiteralPath $instancePath -PathType Leaf)) {
        throw "Instance configuration not found: $instancePath"
    }
    $definition.InstanceConfig = [IO.Path]::GetFullPath($instancePath)
    return $definition
}

function Get-ClusterDefinitionVmNames {
    param([object]$Definition, [switch]$NprocOnly)
    if ($Definition.PSObject.Properties.Name -contains 'Nodes') {
        if (-not $NprocOnly) { $Definition.Nodes.Vm | Select-Object -Unique }
        return
    }
    $names = foreach ($group in @($Definition.Primaries) + @($Definition.Replicas)) {
        foreach ($entry in $group.VMs) {
            if ($NprocOnly -and ($entry -is [string] -or $entry.count -ne 'nproc')) { continue }
            $name = if ($entry -is [string]) { $entry } else { $entry.name }
            if ($name -isnot [string] -or $name -notmatch '^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$') {
                throw 'Each node must have a valid short VM name.'
            }
            $name
        }
    }
    $names | Select-Object -Unique
}

function Read-ClusterDefinition {
    param([string]$Path, [switch]$RequireInstanceConfig, [hashtable]$ProcessorIds = @{})

    $definition = Read-ClusterDefinitionDocument -Path $Path -RequireInstanceConfig:$RequireInstanceConfig
    $expanded = @(Expand-ClusterDefinitionNodes -Definition $definition -ProcessorIds $ProcessorIds)
    foreach ($node in $expanded) {
        if ($node.Ip -or ($definition.PSObject.Properties.Name -contains 'Nodes' -and $node.Port)) {
            throw 'Node-level Ip and Port overrides are not supported; declare ports in grouped VMs entries.'
        }
        if (-not $node.Port) {
            $port = if ($null -ne $definition.Port) { [int]$definition.Port } else { 7000 }
            $node | Add-Member -NotePropertyName Port -NotePropertyValue $port -Force
        }
        if ($definition.System -eq 'valkey' -and $node.Port -gt 55535) { throw 'Valkey cluster bus port exceeds 65535.' }
    }
    $nodes = @(Resolve-ClusterNodes -Nodes $expanded)
    foreach ($node in $nodes) {
        if ($definition.VmDomain) {
            $node | Add-Member -NotePropertyName HostName -NotePropertyValue "$($node.Vm).$($definition.VmDomain)"
        }
    }
    $definition | Add-Member -NotePropertyName Nodes -NotePropertyValue $nodes -Force
    return $definition
}

function ConvertFrom-ClusterCpuList {
    param([string]$Text)
    if ($Text -notmatch '^\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*$') { throw 'Invalid or empty CPU list.' }
    $seen = [Collections.Generic.HashSet[int]]::new()
    foreach ($part in $Text.Split(',')) {
        $range = $part.Split('-')
        $first = [int]$range[0]
        $last = if ($range.Count -eq 2) { [int]$range[1] } else { $first }
        if ($last -lt $first -or $last -gt 1048575) { throw 'Invalid CPU range.' }
        foreach ($cpu in $first..$last) {
            if (-not $seen.Add($cpu)) { throw "Duplicate CPU ID: $cpu" }
            $cpu
        }
    }
}

function Get-ClusterProcessorIds {
    $output = @(& nproc)
    if ($LASTEXITCODE -ne 0 -or $output.Count -ne 1 -or $output[0] -notmatch '^[1-9]\d*$') {
        throw 'Unable to determine processor count with nproc.'
    }
    $count = [int]$output[0]
    $status = @(Get-Content -LiteralPath '/proc/self/status' | Where-Object { $_ -match '^Cpus_allowed_list:' })
    if ($status.Count -ne 1) { throw 'Unable to determine allowed CPU IDs.' }
    $allowed = @(ConvertFrom-ClusterCpuList -Text (($status[0] -split ':', 2)[1].Trim()))
    $online = @(ConvertFrom-ClusterCpuList -Text (Get-Content -LiteralPath '/sys/devices/system/cpu/online' -Raw).Trim())
    $cpus = @($allowed | Where-Object { $_ -in $online } | Sort-Object)
    if ($cpus.Count -ne $count) { throw 'nproc and allowed online CPU IDs disagree; refusing ambiguous CPU placement.' }
    return $cpus
}

function Get-ClusterPlanPath {
    param([string]$DefinitionPath, [string]$EnvironmentName)
    $path = [IO.Path]::GetFullPath($DefinitionPath)
    $hash = [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([Text.Encoding]::UTF8.GetBytes("$path`n$EnvironmentName")))
    Join-Path (Join-Path (Split-Path -Parent $path) '.cluster-plans') "$([IO.Path]::GetFileNameWithoutExtension($path)).$($hash.Substring(0, 16)).json"
}

function Save-ClusterPlan {
    param([object]$Cluster, [string]$Path)
    $json = [pscustomobject]@{ SchemaVersion = 1; System = $Cluster.System; Nodes = $Cluster.Nodes } | ConvertTo-Json -Depth 20
    $null = [IO.Directory]::CreateDirectory((Split-Path -Parent $Path))
    $stream = [IO.File]::Open($Path, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::None)
    try {
        $bytes = [Text.Encoding]::UTF8.GetBytes($json)
        $stream.Write($bytes)
        $stream.Flush($true)
    } finally { $stream.Dispose() }
}

function Read-ClusterPlan {
    param([string]$Path)
    $plan = Get-Content -LiteralPath $Path -Raw -ErrorAction Stop | ConvertFrom-Json
    if ($plan.SchemaVersion -ne 1 -or $plan.System -ne 'valkey' -or $plan.Nodes -isnot [array]) {
        throw "Invalid saved cluster plan: $Path"
    }
    $nodes = @(Resolve-ClusterNodes -Nodes @($plan.Nodes | Select-Object Vm, Name, Role, Slots, Primary, Ip, Port, Cpu))
    for ($i = 0; $i -lt $nodes.Count; $i++) {
        $hostName = $plan.Nodes[$i].HostName
        if ([Uri]::CheckHostName($hostName) -ne [UriHostNameType]::Dns -or $hostName -match '[^a-zA-Z0-9.-]' -or
            $nodes[$i].Port -lt 1 -or $nodes[$i].Port -gt 55535) { throw "Invalid endpoint in saved plan: $Path" }
        $nodes[$i] | Add-Member HostName $hostName
    }
    [pscustomobject]@{ System = $plan.System; Nodes = $nodes; InstanceConfig = '' }
}

function Get-ClusterDataPlaneIp {
    $output = & ip -j -4 addr show eth1
    if ($LASTEXITCODE -ne 0) { throw 'Unable to query eth1.' }
    $interfaces = ($output -join "`n") | ConvertFrom-Json
    $addresses = @($interfaces.addr_info | Where-Object { $_.family -eq 'inet' } | ForEach-Object local)
    if ($addresses.Count -ne 1) { throw 'Expected exactly one IPv4 data-plane address on eth1.' }
    return $addresses[0]
}

function Get-ClusterCli {
    param([string]$System, [switch]$UseTls)
    if ($UseTls) {
        $metadata = Get-Content '/opt/azurebench/tls/metadata.json' -Raw | ConvertFrom-Json
        if ($metadata.targetHost -notmatch '^[a-zA-Z0-9][a-zA-Z0-9.-]*$') { throw 'Invalid TLS target host in certificate metadata.' }
        return [pscustomobject]@{
            Name = 'valkey-cli-tls'
            Arguments = @('--tls', '--cacert', '/opt/azurebench/tls/ca.crt', '--sni', $metadata.targetHost)
        }
    }
    return [pscustomobject]@{ Name = $(if ($System -eq 'valkey') { 'valkey-cli' } else { 'redis-cli' }); Arguments = @() }
}

function Invoke-ClusterCommand {
    param([object]$Cli, [object]$Node, [string[]]$Arguments, [switch]$ExpectOk)
    $cliArguments = @($Cli.Arguments) + @('--raw', '-h', $Node.Ip, '-p', [string]$Node.Port) + $Arguments
    $output = & $Cli.Name @cliArguments 2>&1
    $code = $LASTEXITCODE
    $reply = ($output | Out-String).Trim()
    if ($code -ne 0 -or ($ExpectOk -and $reply -ne 'OK')) {
        throw "Cluster command '$($Arguments -join ' ')' on $($Node.Ip):$($Node.Port) failed (exit $code): $reply"
    }
    return $reply
}

function Wait-ClusterCondition {
    param([scriptblock]$Condition, [string]$Description, [int]$TimeoutSec = 60)
    $deadline = [datetime]::UtcNow.AddSeconds($TimeoutSec)
    do {
        if (& $Condition) { return }
        Start-Sleep -Milliseconds 250
    } while ([datetime]::UtcNow -lt $deadline)
    throw "Timed out waiting for $Description."
}

function New-ClusterTopology {
    param([object[]]$Nodes, [object]$Cli, [int]$TimeoutSec = 60)

    $Nodes = @(Resolve-ClusterNodes -Nodes $Nodes)
    $ips = @{}
    foreach ($node in $Nodes) {
        $address = $null
        if (-not [Net.IPAddress]::TryParse([string]$node.Ip, [ref]$address) -or
            $address.AddressFamily -ne [Net.Sockets.AddressFamily]::InterNetwork -or
            $node.Port -lt 1 -or $node.Port -gt 65535 -or $ips.ContainsKey("$($node.Ip):$($node.Port)")) {
            throw "Invalid or duplicate endpoint for $($node.Vm)."
        }
        $ips["$($node.Ip):$($node.Port)"] = $true
    }
    $ids = @{}
    foreach ($node in $Nodes) {
        $id = Invoke-ClusterCommand -Cli $Cli -Node $node -Arguments @('CLUSTER', 'MYID')
        if ($id -notmatch '^[a-fA-F0-9]{40}$' -or $id -in $ids.Values) { throw "Invalid or duplicate node ID for $($node.Vm): $id" }
        $ids[$node.Name] = $id
    }
    foreach ($node in $Nodes | Where-Object { $_.Role -eq 'Primary' -and $_.Slots.Count -gt 0 }) {
        $arguments = @('CLUSTER', 'ADDSLOTSRANGE')
        foreach ($range in $node.Slots) { $arguments += @([string]$range[0], [string]$range[1]) }
        Invoke-ClusterCommand -Cli $Cli -Node $node -Arguments $arguments -ExpectOk | Out-Null
    }
    for ($i = 0; $i -lt $Nodes.Count; $i++) {
        Invoke-ClusterCommand -Cli $Cli -Node $Nodes[$i] -Arguments @('CLUSTER', 'SET-CONFIG-EPOCH', [string]($i + 1)) -ExpectOk | Out-Null
    }
    for ($i = 1; $i -lt $Nodes.Count; $i++) {
        Invoke-ClusterCommand -Cli $Cli -Node $Nodes[0] -Arguments @('CLUSTER', 'MEET', $Nodes[$i].Ip, [string]$Nodes[$i].Port) -ExpectOk | Out-Null
    }
    foreach ($node in $Nodes | Where-Object Role -eq 'Replica') {
        $primaryId = $ids[$node.Primary]
        Wait-ClusterCondition -TimeoutSec $TimeoutSec -Description "$($node.Vm) to discover primary $($node.Primary)" -Condition {
            $known = Invoke-ClusterCommand -Cli $Cli -Node $node -Arguments @('CLUSTER', 'NODES')
            return $known -match "(?m)^$primaryId\s"
        }
        Invoke-ClusterCommand -Cli $Cli -Node $node -Arguments @('CLUSTER', 'REPLICATE', $primaryId) -ExpectOk | Out-Null
    }
    Confirm-ClusterTopology -Nodes $Nodes -Cli $Cli -NodeIds $ids -TimeoutSec $TimeoutSec
}

function Confirm-ClusterTopology {
    param([object[]]$Nodes, [object]$Cli, [hashtable]$NodeIds, [int]$TimeoutSec = 60)

    foreach ($node in $Nodes) {
        Wait-ClusterCondition -TimeoutSec $TimeoutSec -Description "$($node.Vm) cluster state, role, slots and replication" -Condition {
            $info = Invoke-ClusterCommand -Cli $Cli -Node $node -Arguments @('CLUSTER', 'INFO')
            if ($info -notmatch '(?m)^cluster_state:ok\r?$' -or $info -notmatch '(?m)^cluster_slots_ok:16384\r?$') { return $false }
            $members = Invoke-ClusterCommand -Cli $Cli -Node $node -Arguments @('CLUSTER', 'NODES')
            $self = @($members -split '\r?\n' | Where-Object { ($_ -split '\s+')[0] -eq $NodeIds[(Get-ClusterNodeName -Node $node)] })
            if ($self.Count -ne 1) { return $false }
            $fields = $self[0] -split '\s+'
            $flags = $fields[2] -split ','
            if ($node.Role -eq 'Replica') {
                if ('slave' -notin $flags -or $fields[3] -ne $NodeIds[$node.Primary]) { return $false }
                $replication = Invoke-ClusterCommand -Cli $Cli -Node $node -Arguments @('INFO', 'replication')
                return $replication -match '(?m)^master_link_status:up\r?$' -and
                    $replication -match '(?mi)^master_sync_in_progress:(?:0|false)\r?$'
            }
            if ('master' -notin $flags) { return $false }
            $actual = [System.Collections.Generic.HashSet[int]]::new()
            foreach ($token in $fields | Select-Object -Skip 8) {
                if ($token -notmatch '^(\d+)(?:-(\d+))?$') { return $false }
                $start = [int]$Matches[1]
                $end = if ($Matches[2]) { [int]$Matches[2] } else { $start }
                foreach ($slot in $start..$end) { $null = $actual.Add($slot) }
            }
            $expected = @($node.Slots | ForEach-Object { $_[0]..$_[1] })
            return $actual.SetEquals([int[]]$expected)
        }
    }

    $summary = foreach ($node in $Nodes) {
        $ping = Invoke-ClusterCommand -Cli $Cli -Node $node -Arguments @('PING')
        if ($ping -ne 'PONG') { throw "PING failed on $($node.Vm) ($($node.Ip):$($node.Port)): $ping" }
        [pscustomobject]@{
            VM = $node.Vm
            Endpoint = "$($node.Ip):$($node.Port)"
            Role = $node.Role
            Primary = $(if ($node.Role -eq 'Replica') { $node.Primary } else { '-' })
            Slots = $(if ($node.Role -eq 'Primary') { ($node.Slots | ForEach-Object { "$($_[0])-$($_[1])" }) -join ', ' } else { '-' })
            Status = 'UP'
            Replication = $(if ($node.Role -eq 'Replica') { 'up / synced' } else { '-' })
            Instance = Get-ClusterNodeName -Node $node
        }
    }
    $primaryCount = @($Nodes | Where-Object Role -eq 'Primary').Count
    $replicaCount = @($Nodes | Where-Object Role -eq 'Replica').Count
    Write-Host ''
    Write-Host '==== Cluster setup summary ====' -ForegroundColor Cyan
    Write-Host (($summary | Format-Table -AutoSize -Wrap | Out-String -Width 200).TrimEnd())
    Write-Host "Cluster is UP: $primaryCount primary node(s), $replicaCount replica node(s), all 16384 slots healthy." -ForegroundColor Green
    Write-Host 'Validated: PING on every node, cluster state, declared roles and slot ownership, replica links and full-sync completion.' -ForegroundColor Green
}
