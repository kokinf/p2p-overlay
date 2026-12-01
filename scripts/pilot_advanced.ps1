param([string]$OutputDir = ("results/pilot-advanced-" + (Get-Date -Format "yyyyMMdd-HHmmss")))
& "$PSScriptRoot/run_acceptance.ps1" -N 21 -Repeats 5 -OutputDir $OutputDir
