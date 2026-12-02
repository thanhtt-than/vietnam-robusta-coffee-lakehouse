$ErrorActionPreference = "Stop"

Push-Location -LiteralPath $PSScriptRoot
try {
    python -m src.ml.baselines.run_forward_price
    if ($LASTEXITCODE -ne 0) { throw "BBW forward workflow failed" }
}
finally {
    Pop-Location
}
