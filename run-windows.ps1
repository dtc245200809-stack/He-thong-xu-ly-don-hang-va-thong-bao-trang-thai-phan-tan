<#
.SYNOPSIS
    Khởi chạy Hệ thống Xử lý Đơn hàng Phân tán (.NET 10) trên Windows.
.DESCRIPTION
    Hỗ trợ 2 chế độ:
      - Local  (mặc định): Kiểm tra .NET 10 SDK, khởi động PostgreSQL & RabbitMQ bằng Docker Compose
                           (hoặc sử dụng PostgreSQL & RabbitMQ chạy sẵn trên máy), build solution,
                           và mở OrderApi, OrderWorker, NotificationService ở các cửa sổ độc lập.
      - Docker           : Chạy toàn bộ hệ thống bằng `docker compose up --build`.
.EXAMPLE
    .\run-windows.ps1
.EXAMPLE
    .\run-windows.ps1 -Mode Local -NoBrowser -WithClient
.EXAMPLE
    .\run-windows.ps1 -Mode Docker
#>
[CmdletBinding()]
param(
    [ValidateSet('Local', 'Docker')]
    [string]$Mode = 'Local',

    [switch]$NoBrowser,

    [switch]$SkipBuild,

    [switch]$WithClient,

    [ValidateRange(1, 5)]
    [int]$WorkerCount = 1
)

$ErrorActionPreference = 'Stop'

try {
    [Console]::InputEncoding = [System.Text.Encoding]::UTF8
    [Console]::OutputEncoding = [System.Text.Encoding]::UTF8
} catch {
    # Bỏ qua nếu host không hỗ trợ đổi console encoding
}

$RepoRoot = $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($RepoRoot)) {
    $RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
}
$PidFile = Join-Path $RepoRoot '.windows-pids.local'

function Write-Step {
    param([string]$Message)
    Write-Host "`n==> $Message" -ForegroundColor Cyan
}

function Write-Ok {
    param([string]$Message)
    Write-Host "  [OK] $Message" -ForegroundColor Green
}

function Write-Warn {
    param([string]$Message)
    Write-Host "  [!] $Message" -ForegroundColor Yellow
}

function Write-Err {
    param([string]$Message)
    Write-Host "  [LỖI] $Message" -ForegroundColor Red
}

function Test-CommandAvailable {
    param([string]$Name)
    $cmd = Get-Command $Name -ErrorAction SilentlyContinue
    return ($null -ne $cmd)
}

function Test-DockerDaemonRunning {
    param([int]$TimeoutMs = 8000)

    if (-not (Test-CommandAvailable 'docker')) {
        return $false
    }

    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = 'docker'
    $psi.Arguments = 'info --format "{{.ServerVersion}}"'
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.CreateNoWindow = $true

    $proc = New-Object System.Diagnostics.Process
    $proc.StartInfo = $psi

    try {
        [void]$proc.Start()
        $exited = $proc.WaitForExit($TimeoutMs)
        if (-not $exited) {
            try { $proc.Kill() } catch {}
            return $false
        }
        return ($proc.ExitCode -eq 0)
    } catch {
        return $false
    } finally {
        $proc.Dispose()
    }
}

function Test-TcpPortOpen {
    param(
        [string]$HostName = '127.0.0.1',
        [int]$Port,
        [int]$TimeoutMs = 1000
    )

    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $async = $client.BeginConnect($HostName, $Port, $null, $null)
        $connected = $async.AsyncWaitHandle.WaitOne($TimeoutMs, $false)
        if ($connected -and $client.Connected) {
            $client.EndConnect($async)
            return $true
        }
        return $false
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

function Wait-ContainerHealthy {
    param(
        [string]$ContainerName,
        [int]$TimeoutSeconds = 90
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $status = & docker inspect --format "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}" $ContainerName 2>$null
        if ($LASTEXITCODE -eq 0 -and $status -eq 'healthy') {
            Write-Ok "Container '$ContainerName' đã sẵn sàng (healthy)."
            return $true
        }
        Start-Sleep -Seconds 2
    }

    Write-Err "Container '$ContainerName' chưa đạt trạng thái healthy sau $TimeoutSeconds giây."
    return $false
}

function Wait-HttpEndpoint {
    param(
        [string]$Url,
        [string]$DisplayName,
        [int]$TimeoutSeconds = 35
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $resp = Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 3 -ErrorAction Stop
            if ($resp.StatusCode -ge 200 -and $resp.StatusCode -lt 300) {
                Write-Ok "$DisplayName đã sẵn sàng tại $Url"
                return $true
            }
        } catch {
            # Tiếp tục chờ đến khi service khởi động xong
        }
        Start-Sleep -Seconds 1
    }

    Write-Warn "$DisplayName chưa phản hồi tại $Url sau $TimeoutSeconds giây (vui lòng kiểm tra cửa sổ log của service)."
    return $false
}

function Start-ServiceWindow {
    param(
        [string]$ServiceName,
        [string]$ProjectRelPath,
        [hashtable]$EnvVars = @{},
        [switch]$NoBuild
    )

    $escapedRoot = $RepoRoot.Replace("'", "''")
    $escapedTitle = $ServiceName.Replace("'", "''")
    $escapedProj = $ProjectRelPath.Replace("'", "''")

    $envLines = New-Object System.Collections.Generic.List[string]
    foreach ($key in $EnvVars.Keys) {
        $val = ([string]$EnvVars[$key]).Replace("'", "''")
        $envLines.Add("`$env:$key = '$val'")
    }
    $envBlock = ($envLines.ToArray() -join "`r`n")

    $dotnetCommand = "& dotnet run --project '$escapedProj'"
    if ($NoBuild) {
        $dotnetCommand = "& dotnet run --project '$escapedProj' --no-build"
    }

    $childScript = @"
try {
    [Console]::InputEncoding = [System.Text.Encoding]::UTF8
    [Console]::OutputEncoding = [System.Text.Encoding]::UTF8
} catch {}
`$Host.UI.RawUI.WindowTitle = '$escapedTitle'
Set-Location -LiteralPath '$escapedRoot'
$envBlock
Write-Host '======================================================' -ForegroundColor Cyan
Write-Host '  $escapedTitle' -ForegroundColor Cyan
Write-Host '======================================================' -ForegroundColor Cyan
$dotnetCommand
if (`$LASTEXITCODE -ne 0) {
    Write-Host "`nService kết thúc với mã lỗi `$LASTEXITCODE." -ForegroundColor Red
}
"@

    $bytes = [System.Text.Encoding]::Unicode.GetBytes($childScript)
    $encoded = [Convert]::ToBase64String($bytes)

    $proc = Start-Process -FilePath 'powershell.exe' `
        -ArgumentList @('-NoExit', '-NoProfile', '-ExecutionPolicy', 'Bypass', '-EncodedCommand', $encoded) `
        -WorkingDirectory $RepoRoot `
        -PassThru

    Write-Ok "Đã mở cửa sổ $ServiceName (PID: $($proc.Id))."
    return [PSCustomObject]@{
        Name      = $ServiceName
        Pid       = $proc.Id
        Project   = $ProjectRelPath
        StartedAt = (Get-Date).ToString('o')
    }
}

function Show-Urls {
    Write-Host ""
    Write-Host "=================================================================" -ForegroundColor Green
    Write-Host "  HỆ THỐNG XỬ LÝ ĐƠN HÀNG PHÂN TÁN - ĐÃ SẴN SÀNG" -ForegroundColor Green
    Write-Host "=================================================================" -ForegroundColor Green
    Write-Host "  Web Dashboard (SignalR) : http://localhost:5002"
    Write-Host "  Order API (Swagger UI)  : http://localhost:5001/swagger"
    Write-Host "  Order API Health        : http://localhost:5001/health"
    Write-Host "  Notification Health     : http://localhost:5002/health"
    Write-Host "  RabbitMQ Management UI  : http://localhost:15672  (guest / guest)"
    Write-Host "-----------------------------------------------------------------" -ForegroundColor DarkGray
    Write-Host "  Chạy Console Client     : dotnet run --project src/OrderClient"
    Write-Host "  Dừng các service local  : .\stop-windows.ps1"
    Write-Host "  Dừng cả Docker infra    : .\stop-windows.ps1 -StopInfra"
    Write-Host "=================================================================" -ForegroundColor Green
    Write-Host ""
}

Set-Location -LiteralPath $RepoRoot

Write-Host "=================================================================" -ForegroundColor Cyan
Write-Host "  Distributed Order System (.NET 10) - Windows Launcher" -ForegroundColor Cyan
Write-Host "  Chế độ: $Mode" -ForegroundColor Cyan
Write-Host "=================================================================" -ForegroundColor Cyan

# ==============================================================================
# CHẾ ĐỘ DOCKER
# ==============================================================================
if ($Mode -eq 'Docker') {
    Write-Step "Kiểm tra Docker Desktop / Docker Engine"
    if (-not (Test-CommandAvailable 'docker')) {
        Write-Err "Không tìm thấy lệnh 'docker'. Vui lòng cài đặt Docker Desktop cho Windows."
        exit 1
    }

    if (-not (Test-DockerDaemonRunning)) {
        Write-Err "Docker Engine chưa chạy!"
        Write-Host "  Vui lòng mở Docker Desktop trên Windows, chờ đến khi trạng thái báo 'Engine running', rồi chạy lại." -ForegroundColor Yellow
        exit 1
    }
    Write-Ok "Docker Engine đang hoạt động."

    Write-Step "Khởi chạy toàn bộ hệ thống bằng Docker Compose (docker compose up --build)"
    Write-Host "  Sau khi các container khởi động xong, truy cập:" -ForegroundColor Yellow
    Write-Host "    - Web Dashboard (SignalR) : http://localhost:5002"
    Write-Host "    - Order API (Swagger UI)  : http://localhost:5001/swagger"
    Write-Host "    - RabbitMQ Management UI  : http://localhost:15672 (guest / guest)"
    Write-Host "  Nhấn Ctrl+C để dừng, hoặc chạy '.\stop-windows.ps1 -StopInfra' ở cửa sổ khác.`n"

    & docker compose up --build
    exit $LASTEXITCODE
}

# ==============================================================================
# CHẾ ĐỘ LOCAL (.NET 10 SDK)
# ==============================================================================
Write-Step "1/5 Kiểm tra .NET 10 SDK"
if (-not (Test-CommandAvailable 'dotnet')) {
    Write-Err "Không tìm thấy lệnh 'dotnet'."
    Write-Host "  Vui lòng cài đặt .NET 10 SDK tại: https://dotnet.microsoft.com/download/dotnet/10.0" -ForegroundColor Yellow
    exit 1
}

$sdkList = & dotnet --list-sdks 2>$null
$hasNet10 = $false
foreach ($line in $sdkList) {
    if ($line -match '^10\.') {
        $hasNet10 = $true
        Write-Ok "Đã phát hiện .NET 10 SDK: $line"
    }
}

if (-not $hasNet10) {
    Write-Err "Không tìm thấy .NET 10 SDK (chỉ có các phiên bản khác)."
    Write-Host "  Vui lòng cài đặt .NET 10 SDK tại: https://dotnet.microsoft.com/download/dotnet/10.0" -ForegroundColor Yellow
    exit 1
}

Write-Step "2/5 Kiểm tra hạ tầng PostgreSQL (5432) & RabbitMQ (5672)"
$dockerRunning = Test-DockerDaemonRunning

if ($dockerRunning) {
    Write-Ok "Docker Engine đang chạy. Khởi động postgres và rabbitmq bằng Docker Compose..."
    & docker compose up -d postgres rabbitmq
    if ($LASTEXITCODE -ne 0) {
        Write-Err "Không thể khởi động postgres/rabbitmq bằng docker compose."
        exit 1
    }

    $pgOk = Wait-ContainerHealthy -ContainerName 'order-postgres' -TimeoutSeconds 90
    $rmqOk = Wait-ContainerHealthy -ContainerName 'order-rabbitmq' -TimeoutSeconds 90
    if (-not ($pgOk -and $rmqOk)) {
        Write-Err "Hạ tầng Docker chưa sẵn sàng. Kiểm tra log bằng lệnh: docker compose logs postgres rabbitmq"
        exit 1
    }
} else {
    Write-Warn "Docker Desktop chưa chạy (hoặc chưa cài đặt). Kiểm tra PostgreSQL & RabbitMQ chạy local..."
    $pgLocal = Test-TcpPortOpen -HostName '127.0.0.1' -Port 5432
    $rmqLocal = Test-TcpPortOpen -HostName '127.0.0.1' -Port 5672

    if ($pgLocal -and $rmqLocal) {
        Write-Ok "Phát hiện PostgreSQL (localhost:5432) và RabbitMQ (localhost:5672) đang chạy local."
    } else {
        Write-Err "Chưa có hạ tầng PostgreSQL và/hoặc RabbitMQ sẵn sàng!"
        if (-not $pgLocal) { Write-Host "    - Cổng 5432 (PostgreSQL) chưa mở." -ForegroundColor Red }
        if (-not $rmqLocal) { Write-Host "    - Cổng 5672 (RabbitMQ) chưa mở." -ForegroundColor Red }
        Write-Host ""
        Write-Host "  Hướng dẫn khắc phục:" -ForegroundColor Yellow
        Write-Host "    Cách 1 (Khuyến nghị): Mở Docker Desktop trên Windows, chờ đến khi 'Engine running', rồi chạy lại script này."
        Write-Host "    Cách 2: Cài đặt và khởi động PostgreSQL (port 5432, db 'order_system', postgres/postgres)"
        Write-Host "            và RabbitMQ (port 5672, guest/guest) trực tiếp trên Windows."
        exit 1
    }
}

Write-Step "3/5 Kiểm tra cổng dịch vụ (5001, 5002)"
$portConflict = $false
if (Test-TcpPortOpen -HostName '127.0.0.1' -Port 5001 -TimeoutMs 500) {
    Write-Err "Cổng 5001 (OrderApi) đang được sử dụng!"
    $portConflict = $true
}
if (Test-TcpPortOpen -HostName '127.0.0.1' -Port 5002 -TimeoutMs 500) {
    Write-Err "Cổng 5002 (NotificationService) đang được sử dụng!"
    $portConflict = $true
}
if ($portConflict) {
    Write-Host "  Hãy chạy '.\stop-windows.ps1' để dừng các phiên chạy cũ trước khi khởi động lại." -ForegroundColor Yellow
    exit 1
}
Write-Ok "Cổng 5001 và 5002 đều đang trống."

Write-Step "4/5 Build solution DistributedOrderSystem.sln"
if ($SkipBuild) {
    Write-Warn "Bỏ qua bước build theo tham số -SkipBuild."
} else {
    & dotnet build DistributedOrderSystem.sln -c Debug
    if ($LASTEXITCODE -ne 0) {
        Write-Err "Build solution thất bại (mã lỗi $LASTEXITCODE)."
        exit $LASTEXITCODE
    }
    Write-Ok "Build thành công."
}

Write-Step "5/5 Khởi chạy các service .NET độc lập"
$startedProcesses = New-Object System.Collections.Generic.List[object]

$startedProcesses.Add((Start-ServiceWindow `
    -ServiceName 'OrderApi (http://localhost:5001)' `
    -ProjectRelPath 'src\OrderApi\OrderApi.csproj' `
    -EnvVars @{
        'ASPNETCORE_ENVIRONMENT' = 'Development'
        'ASPNETCORE_URLS'        = 'http://localhost:5001'
    } `
    -NoBuild))

for ($w = 1; $w -le $WorkerCount; $w++) {
    $workerLabel = if ($WorkerCount -eq 1) { 'worker-1' } else { "worker-$w" }
    $startedProcesses.Add((Start-ServiceWindow `
        -ServiceName "OrderWorker [$workerLabel]" `
        -ProjectRelPath 'src\OrderWorker\OrderWorker.csproj' `
        -EnvVars @{
            'DOTNET_ENVIRONMENT' = 'Development'
            'Worker__WorkerId'   = $workerLabel
        } `
        -NoBuild))
}

$startedProcesses.Add((Start-ServiceWindow `
    -ServiceName 'NotificationService (http://localhost:5002)' `
    -ProjectRelPath 'src\NotificationService\NotificationService.csproj' `
    -EnvVars @{
        'ASPNETCORE_ENVIRONMENT' = 'Development'
        'ASPNETCORE_URLS'        = 'http://localhost:5002'
    } `
    -NoBuild))

if ($WithClient) {
    $startedProcesses.Add((Start-ServiceWindow `
        -ServiceName 'OrderClient (Console Client)' `
        -ProjectRelPath 'src\OrderClient\OrderClient.csproj' `
        -EnvVars @{
            'ORDER_API_URL'        = 'http://localhost:5001'
            'NOTIFICATION_HUB_URL' = 'http://localhost:5002/hubs/orders'
        } `
        -NoBuild))
}

$pidPayload = [PSCustomObject]@{
    StartedAt = (Get-Date).ToString('o')
    Processes = $startedProcesses.ToArray()
}
$pidPayload | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath $PidFile -Encoding UTF8

Write-Step "Chờ các HTTP service sẵn sàng"
[void](Wait-HttpEndpoint -Url 'http://localhost:5001/health' -DisplayName 'OrderApi' -TimeoutSeconds 35)
[void](Wait-HttpEndpoint -Url 'http://localhost:5002/health' -DisplayName 'NotificationService' -TimeoutSeconds 35)

Show-Urls

if (-not $NoBrowser) {
    try {
        Start-Process 'http://localhost:5002'
    } catch {
        Write-Warn "Không thể tự động mở trình duyệt. Vui lòng mở thủ công: http://localhost:5002"
    }
}
