# Stops a process and its descendants without WMI or compiled code; exits 1 naming each process that survived.
param([Parameter(Mandatory = $true)][int]$Id, [string]$Object = 'Process')
$ErrorActionPreference = 'Stop'

$root = Get-Process -Id $Id -ErrorAction SilentlyContinue
if (-not $root) { exit 0 }

# One Get-Counter call samples both counters at one instant, so an instance path pairs them.
$children = @{}
$pid_of = @{}
$samples = (Get-Counter "\$Object(*)\ID Process", "\$Object(*)\Creating Process ID" -ErrorAction SilentlyContinue).CounterSamples
# Counter names are English-only; without them only the root would die, so stop nothing.
if (-not $samples) {
    [Console]::Error.WriteLine("process counters unavailable: \$Object(*) - tree of $Id left running")
    exit 1
}
foreach ($s in $samples) {
    $instance = Split-Path -Parent $s.Path
    if ($s.Path -like '*\id process') { $pid_of[$instance] = [int]$s.CookedValue }
}
foreach ($s in $samples) {
    if ($s.Path -notlike '*\creating process id') { continue }
    $instance = Split-Path -Parent $s.Path
    if ($pid_of.ContainsKey($instance)) { $children[[int]$s.CookedValue] += @($pid_of[$instance]) }
}

# A recycled parent pid is not parentage: a child counts only when it started after its parent.
$tree = New-Object Collections.Generic.List[Diagnostics.Process]
$seen = New-Object Collections.Generic.HashSet[int]
$tree.Add($root)
[void]$seen.Add($root.Id)
for ($i = 0; $i -lt $tree.Count; $i++) {
    $parent = $tree[$i]
    try { $born = $parent.StartTime } catch { continue }
    foreach ($child in @($children[$parent.Id])) {
        if ($null -eq $child -or -not $seen.Add($child)) { continue }
        $p = Get-Process -Id $child -ErrorAction SilentlyContinue
        if (-not $p) { continue }
        try { if ($p.StartTime -gt $born) { $tree.Add($p) } } catch { }
    }
}

$survivors = @()
foreach ($p in $tree) {
    try { Stop-Process -Id $p.Id -Force }
    catch { if (Get-Process -Id $p.Id -ErrorAction SilentlyContinue) { $survivors += "$($p.Id) $($p.ProcessName): $($_.Exception.Message)" } }
}
if ($survivors) {
    [Console]::Error.WriteLine("survived: " + ($survivors -join '; '))
    exit 1
}
