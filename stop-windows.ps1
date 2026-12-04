<#
.SYNOPSIS
    Dừng các service local của Hệ thống Xử lý Đơn hàng Phân tán trên Windows.
.DESCRIPTION
    Dừng sạch các tiến trình OrderApi, OrderWorker, NotificationService, OrderClient đã khởi chạy
    (bao gồm cả cửa sổ PowerShell và các tiến trình dotnet con).
    Thêm tham số -StopInfra để dừng luôn các container Docker (postgres, rabbitmq, ...).
.EXAMPLE
    .\stop-windows.ps1
.EXAMPLE
    .\stop-windows.ps1 -StopInfra
#>
[CmdletBinding()]
param(
    [switch]$StopInfra
)

$ErrorActionPreference = 'Continue'

try {
    [Console]::InputEncoding = [System.Text.Encoding]::UTF8
    [Console]::OutputEncoding = [System.Text.Encoding]::UTF8
} catch {}

$RepoRoot = $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($RepoRoot)) {
    $RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
}
$PidFile = Join-Path $RepoRoot '.windows-pids.local'

function Write-Info {
    param([string]$Message)
    Write-Host "  [*] $Message" -ForegroundColor Cyan
}

function Write-Ok {
    param([string]$Message)
    Write-Host "  [OK] $Message" -ForegroundColor Green
}

function Write-Warn {
    param([string]$Message)
    Write-Host "  [!] $Message" -ForegroundColor Yellow
}

function Stop-ProcessTree {
    param([int]$ParentPid)

    $children = Get-CimInstance Win32_Process -Filter "ParentProcessId = $ParentPid" -ErrorAction SilentlyContinue
    foreach ($child in $children) {
        Stop-ProcessTree -ParentPid ([int]$child.ProcessId)
    }

    $proc = Get-Process -Id $ParentPid -ErrorAction SilentlyContinue
    if ($null -ne $proc) {
        try {
            Stop-Process -Id $ParentPid -Force -ErrorAction Stop
            Write-Ok "Đã dừng tiến trình $($proc.ProcessName) (PID: $ParentPid)."
        } catch {
            Write-Warn "Không thể dừng PID ${ParentPid}: $($_.Exception.Message)"
        }
    }
}

Write-Host "=================================================================" -ForegroundColor Cyan
Write-Host "  Distributed Order System - Dừng các service trên Windows" -ForegroundColor Cyan
Write-Host "=================================================================" -ForegroundColor Cyan

$stoppedAny = $false

# 1. Dừng các tiến trình được lưu trong .windows-pids.local
if (Test-Path -LiteralPath $PidFile) {
    Write-Info "Đọc danh sách tiến trình từ $PidFile"
    try {
        $data = Get-Content -LiteralPath $PidFile -Raw -Encoding UTF8 | ConvertFrom-Json
        foreach ($entry in @($data.Processes)) {
            if ($null -ne $entry -and $null -ne $entry.Pid) {
                $targetPid = [int]$entry.Pid
                $existing = Get-Process -Id $targetPid -ErrorAction SilentlyContinue
                if ($null -ne $existing) {
                    Write-Info "Đang dừng $($entry.Name) (PID: $targetPid)..."
                    Stop-ProcessTree -ParentPid $targetPid
                    $stoppedAny = $true
                }
            }
        }
    } catch {
        Write-Warn "Không thể đọc file PID: $($_.Exception.Message)"
    } finally {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
    }
}

# 2. Quét bổ sung các tiến trình service còn sót lại (chạy thủ công hoặc mất file PID)
$serviceNames = @('OrderApi', 'OrderWorker', 'NotificationService', 'OrderClient')
$allProcs = Get-CimInstance Win32_Process -ErrorAction SilentlyContinue
foreach ($p in $allProcs) {
    if ($p.ProcessId -eq $PID) { continue }

    $nameMatch = $false
    foreach ($svc in $serviceNames) {
        if ($p.Name -ieq "$svc.exe") {
            $nameMatch = $true
            break
        }
        if ($p.Name -ieq 'dotnet.exe' -and $null -ne $p.CommandLine) {
            if ($p.CommandLine -match "(?i)(src[\\/]$svc|$svc\.dll|$svc\.csproj)") {
                $nameMatch = $true
                break
            }
        }
    }

    if ($nameMatch) {
        Write-Info "Phát hiện tiến trình đang chạy: $($p.Name) (PID: $($p.ProcessId))"
        Stop-ProcessTree -ParentPid ([int]$p.ProcessId)
        $stoppedAny = $true
    }
}

if (-not $stoppedAny) {
    Write-Ok "Không có service .NET local nào đang chạy."
}

# 3. Tùy chọn dừng các container Docker
if ($StopInfra) {
    Write-Info "Đang dừng các container Docker (docker compose down)..."
    $dockerCmd = Get-Command docker -ErrorAction SilentlyContinue
    if ($null -eq $dockerCmd) {
        Write-Warn "Không tìm thấy lệnh 'docker'."
    } else {
        Set-Location -LiteralPath $RepoRoot
        & docker compose down
        if ($LASTEXITCODE -eq 0) {
            Write-Ok "Đã dừng và gỡ bỏ các container Docker Compose."
        } else {
            Write-Warn "Lệnh 'docker compose down' trả về mã lỗi $LASTEXITCODE (có thể Docker Desktop chưa chạy)."
        }
    }
} else {
    Write-Info "Các container Docker (postgres, rabbitmq) vẫn được giữ nguyên. Dùng '.\stop-windows.ps1 -StopInfra' nếu muốn tắt luôn Docker."
}

Write-Host ""
Write-Ok "Hoàn tất."
