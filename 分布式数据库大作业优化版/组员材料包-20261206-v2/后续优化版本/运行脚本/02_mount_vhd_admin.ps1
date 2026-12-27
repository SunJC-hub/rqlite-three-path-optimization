$ErrorActionPreference = 'Stop'
$logPath = Join-Path $PSScriptRoot '..\环境核验\VHD管理员挂载.log'
try {
    $output = & wsl.exe --mount --vhd 'C:\WSL\rqlite-data.vhdx' --bare 2>&1
    $code = $LASTEXITCODE
    $output | Out-File -LiteralPath $logPath -Encoding utf8
    "exit_code=$code" | Out-File -LiteralPath $logPath -Append -Encoding utf8
} catch { $_ | Out-File -LiteralPath $logPath -Encoding utf8 }
