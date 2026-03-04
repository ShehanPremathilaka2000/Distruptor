param(
    [string]$JMeterHome = "C:\OtherReq\apache-jmeter-5.6.3",
    [string]$JdkPath = "",
    [string]$TestPlan = "d:\R&D\Distruptor\src\test\jmeter\disruptor-poc-jms-p2p.jmx"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Get-JavaVersion {
    param([string]$JavaExe)

    try {
        $output = (& $JavaExe -version 2>&1 | Out-String)
        if ([string]::IsNullOrWhiteSpace($output)) {
            return $null
        }

        $versionLine = ($output -split "`r?`n" | Where-Object { $_ -match 'version' } | Select-Object -First 1)
        if (-not $versionLine) {
            $versionLine = ($output -split "`r?`n" | Select-Object -First 1)
        }

        if ($versionLine -match '"(?<major>\d+)(?:\.\d+)?') {
            return [int]$Matches['major']
        }

        if ($output -match 'version\s+"(?<major>\d+)(?:\.\d+)?') {
            return [int]$Matches['major']
        }

        return $null
    } catch {
        return $null
    }
}

function Find-CompatibleJdk {
    $directCandidates = @(
        "C:\Program Files\Java\jdk-17",
        "C:\Program Files\Java\jdk-21",
        "C:\Program Files\Microsoft\jdk-17",
        "C:\Program Files\Microsoft\jdk-21"
    ) | Where-Object { Test-Path (Join-Path $_ "bin\java.exe") }

    $roots = @(
        "C:\Program Files\Eclipse Adoptium",
        "C:\Program Files\Java",
        "C:\Program Files\Microsoft",
        "C:\Users\$env:USERNAME\AppData\Local\Programs",
        "C:\Users\$env:USERNAME\.jdks",
        "C:\Users\$env:USERNAME\.jdk"
    ) | Where-Object { Test-Path $_ }

    $candidates = @($directCandidates)
    foreach ($root in $roots) {
        $candidates += Get-ChildItem -Path $root -Directory -Recurse -ErrorAction SilentlyContinue |
            Where-Object { Test-Path (Join-Path $_.FullName "bin\java.exe") } |
            Select-Object -ExpandProperty FullName
    }

    $ranked = @()
    foreach ($candidate in ($candidates | Select-Object -Unique)) {
        $javaExe = Join-Path $candidate "bin\java.exe"
        $major = Get-JavaVersion -JavaExe $javaExe
        if ($null -eq $major) {
            if ($candidate -match 'jdk[-_]?17(\\|$)') { $major = 17 }
            elseif ($candidate -match 'jdk[-_]?21(\\|$)') { $major = 21 }
        }
        if ($major -eq 17 -or $major -eq 21) {
            $priority = if ($major -eq 17) { 1 } else { 2 }
            $ranked += [PSCustomObject]@{
                Path = $candidate
                Major = $major
                Priority = $priority
            }
        }
    }

    return $ranked | Sort-Object Priority, Path | Select-Object -First 1
}

if (-not (Test-Path $JMeterHome)) {
    throw "JMeter home not found: $JMeterHome"
}

$jmeterBat = Join-Path $JMeterHome "bin\jmeter.bat"
if (-not (Test-Path $jmeterBat)) {
    throw "jmeter.bat not found at: $jmeterBat"
}

if ([string]::IsNullOrWhiteSpace($JdkPath)) {
    $found = Find-CompatibleJdk
    if (-not $found) {
        throw "No JDK 17 or 21 found automatically. Re-run with -JdkPath 'C:\path\to\jdk-17'"
    }
    $JdkPath = $found.Path
}

if ($JdkPath.TrimEnd('\\').ToLower().EndsWith("\\bin")) {
    $JdkPath = Split-Path -Path $JdkPath -Parent
}

$javaExePath = Join-Path $JdkPath "bin\java.exe"
if (-not (Test-Path $javaExePath)) {
    throw "java.exe not found under: $JdkPath"
}

$majorVersion = Get-JavaVersion -JavaExe $javaExePath
if ($null -eq $majorVersion) {
    if ($JdkPath -match 'jdk[-_]?17(\\|$)') { $majorVersion = 17 }
    elseif ($JdkPath -match 'jdk[-_]?21(\\|$)') { $majorVersion = 21 }
}
if ($majorVersion -ne 17 -and $majorVersion -ne 21) {
    throw "Selected JDK is version $majorVersion. Use JDK 17 or 21 for JMeter 5.6.3 + Groovy scripts."
}

$env:JAVA_HOME = $JdkPath
$env:Path = "$($env:JAVA_HOME)\bin;$($env:Path)"

Write-Host "Using JAVA_HOME: $env:JAVA_HOME" -ForegroundColor Green
& $javaExePath -version

if (Test-Path $TestPlan) {
    $safeTestPlan = $TestPlan
    if ($TestPlan -match '&') {
        $safeTestPlan = Join-Path $env:TEMP "disruptor-poc-jms-p2p-safe.jmx"
        Copy-Item -Path $TestPlan -Destination $safeTestPlan -Force
        Write-Host "Detected '&' in test plan path; using temp copy: $safeTestPlan" -ForegroundColor Yellow
    }
    Write-Host "Launching JMeter with test plan: $safeTestPlan" -ForegroundColor Cyan
    & $jmeterBat -t $safeTestPlan
} else {
    Write-Host "Test plan not found: $TestPlan" -ForegroundColor Yellow
    Write-Host "Launching JMeter without a test plan..." -ForegroundColor Cyan
    & $jmeterBat
}
