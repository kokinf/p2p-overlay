param([string]$OutputDir = ("results/pilot-" + (Get-Date -Format "yyyyMMdd-HHmmss")))
& "$PSScriptRoot/run_acceptance.ps1" -N 15 -Scheme star -Repeats 1 -OutputDir $OutputDir
