param(
    [switch]$Select,
    [switch]$Wait,
    [switch]$NextSample,
    [switch]$Details,
    [switch]$Json,
    [switch]$Realtime,
    [switch]$RetryOnConflict,
    [switch]$RetryOnFailure,
    [string]$Only,
    [string[]]$Exclude,
    [string[]]$Run,
    [string]$Project,
    [string]$Arch = 'A5',
    [int]$Count,
    [string]$Pick,
    [switch]$HcclProbe,
    [string]$HcclHosts,
    [switch]$Recover,
    [switch]$Reserve,
    [switch]$Follow,
    [switch]$Queue,
    [string]$ReservationStatus,
    [string]$ReservationLogs,
    [string]$ReservationCancel,
    [string]$CancelIfQueued,
    [string]$RequestId,
    [int]$ExpectedAttempts = -1,
    [int]$QueueRevision,
    [int]$Tail = 200,
    [string]$TaskKey,
    [int]$MaxAttempts,
    [switch]$AllowDuplicate,
    [double]$ExpectedMinutes,
    [double]$MaxWaitMinutes,
    [DateTimeOffset]$LatestStart,
    [switch]$FallbackOnWaitTimeout,
    [DateTimeOffset]$StopAt
)
$ErrorActionPreference = 'Stop'
if ($env:NPU_POOL_PYTHON) { $python = $env:NPU_POOL_PYTHON }
elseif (Get-Command python -ErrorAction SilentlyContinue) { $python = (Get-Command python).Source }
elseif (Get-Command python3 -ErrorAction SilentlyContinue) { $python = (Get-Command python3).Source }
else { throw 'python not found; set NPU_POOL_PYTHON' }
$env:PYTHONIOENCODING = 'utf-8'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
$options = @('--ensure-service')
if ($Select) { $options += '--select' }
if ($Wait) { $options += '--wait' }
if ($NextSample) { $options += '--next-sample' }
if ($Details) { $options += '--details' }
if ($Json) { $options += '--json' }
if ($Only) { $options += @('--only', $Only) }
if ($Project) { $options += @('--project', $Project) }
if ($Arch) { $options += @('--arch', $Arch) }
if ($PSBoundParameters.ContainsKey('Count')) { $options += @('--count', $Count) }
if ($Pick) { $options += @('--pick', $Pick) }
if ($HcclProbe) { $options += '--hccl-probe' }
if ($HcclHosts) { $options += @('--hccl-hosts', $HcclHosts) }
if ($Recover) { $options += '--recover' }
if ($Reserve) { $options += '--reserve' }
if ($Follow) { $options += '--follow' }
if ($Queue) { $options += '--queue' }
if ($ReservationStatus) { $options += @('--reservation-status', $ReservationStatus) }
if ($ReservationLogs) { $options += @('--reservation-logs', $ReservationLogs) }
if ($CancelIfQueued) {
    if ($ReservationCancel -or !$RequestId -or !$Project -or !$TaskKey -or $ExpectedAttempts -lt 0 -or $QueueRevision -lt 1) {
        throw "CancelIfQueued requires request ID, project, task key, expected attempts and queue revision"
    }
    $options += @('--cancel-if-queued',$CancelIfQueued,'--request-id',$RequestId,'--expected-attempts',"$ExpectedAttempts",'--queue-revision',"$QueueRevision")
}
if ($ReservationCancel) { $options += @('--reservation-cancel', $ReservationCancel) }
if ($PSBoundParameters.ContainsKey('Tail')) { $options += @('--tail', $Tail) }
if ($TaskKey) { $options += @('--task-key', $TaskKey) }
if ($PSBoundParameters.ContainsKey('MaxAttempts')) { $options += @('--max-attempts', $MaxAttempts) }
if ($AllowDuplicate) { $options += '--allow-duplicate' }
foreach ($hostAddress in $Exclude) { $options += @('--exclude', $hostAddress) }
if ($PSBoundParameters.ContainsKey('ExpectedMinutes')) {
    $options += @('--expected-minutes', $ExpectedMinutes.ToString([Globalization.CultureInfo]::InvariantCulture))
}
if ($PSBoundParameters.ContainsKey('MaxWaitMinutes')) {
    $options += @('--max-wait-minutes', $MaxWaitMinutes.ToString([Globalization.CultureInfo]::InvariantCulture))
}
if ($PSBoundParameters.ContainsKey('LatestStart')) { $options += @('--latest-start-epoch', $LatestStart.ToUnixTimeSeconds().ToString()) }
if ($FallbackOnWaitTimeout) { $options += '--fallback-on-wait-timeout' }
if ($RetryOnConflict) { $options += '--retry-on-conflict' }
if ($RetryOnFailure) { $options += '--retry-on-failure' }
if ($PSBoundParameters.ContainsKey('StopAt')) { $options += @('--stop-at-epoch', $StopAt.ToUnixTimeSeconds().ToString()) }
if ($Run) { $options += @('--run') + $Run }
# -Realtime is retained for callers that request the latest completed sample.
# ssh 与远端容器会往 stderr 写登录横幅；PowerShell 7 会把它变成
# NativeCommandError，在 $ErrorActionPreference='Stop' 下直接终止派发。
# 这里临时放宽为 Continue，只保留真实退出码。
$previousPreference = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$repoRoot = Split-Path -Parent $PSScriptRoot
if (Test-Path (Join-Path (Split-Path -Parent $repoRoot) 'src')) { $repoRoot = Split-Path -Parent $repoRoot }
$src = Join-Path $repoRoot 'src'
if (-not (Test-Path (Join-Path $src 'npu_pool'))) { $src = Join-Path $PSScriptRoot '..\src' }
$env:PYTHONPATH = [IO.Path]::GetFullPath($src) + $(if ($env:PYTHONPATH) { ';' + $env:PYTHONPATH } else { '' })
& $python -u -m npu_pool.client.cli @options
$exitCode = $LASTEXITCODE
$ErrorActionPreference = $previousPreference
exit $exitCode
