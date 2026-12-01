[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'

function New-RandomToken {
    param(
        [Parameter(Mandatory = $true)]
        [System.Security.Cryptography.RandomNumberGenerator]$Generator,
        [Parameter(Mandatory = $true)]
        [int]$Size,
        [switch]$KeepPadding
    )

    $bytes = New-Object byte[] $Size
    $Generator.GetBytes($bytes)
    $token = [Convert]::ToBase64String($bytes).Replace('+', '-').Replace('/', '_')
    if (-not $KeepPadding) {
        $token = $token.TrimEnd('=')
    }
    return $token
}

$destination = Join-Path $PSScriptRoot '.env'
if (Test-Path -LiteralPath $destination) {
    Write-Output "Existing configuration preserved: $destination"
    return
}

$template = Join-Path $PSScriptRoot '.env.example'
$content = [System.IO.File]::ReadAllText($template)
$generator = [System.Security.Cryptography.RandomNumberGenerator]::Create()
try {
    $generated = @{
        KAFKA_CLUSTER_ID       = New-RandomToken -Generator $generator -Size 16
        AIRFLOW_DB_PASSWORD    = New-RandomToken -Generator $generator -Size 32
        AIRFLOW_FERNET_KEY     = New-RandomToken -Generator $generator -Size 32 -KeepPadding
        AIRFLOW_SECRET_KEY     = New-RandomToken -Generator $generator -Size 32
        AIRFLOW_ADMIN_PASSWORD = New-RandomToken -Generator $generator -Size 32
    }
}
finally {
    $generator.Dispose()
}

foreach ($name in $generated.Keys) {
    $placeholder = "(?m)^${name}=(?=\r?$)"
    if ([regex]::Matches($content, $placeholder).Count -ne 1) {
        throw "Expected one empty ${name} entry in $template."
    }
    $content = [regex]::Replace($content, $placeholder, "${name}=$($generated[$name])")
}

# CreateNew also protects an existing file if two invocations race.
$bytes = [System.Text.Encoding]::UTF8.GetBytes($content)
$stream = [System.IO.File]::Open($destination, [System.IO.FileMode]::CreateNew)
try {
    $stream.Write($bytes, 0, $bytes.Length)
}
finally {
    $stream.Dispose()
}
Write-Output "Local configuration created: $destination"
