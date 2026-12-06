param(
    [string]$Image = "public.ecr.aws/sam/build-python3.12:latest"
)

$ErrorActionPreference = "Stop"
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

docker run --rm `
    -v "${repoRoot}:/workspace" `
    -w /workspace `
    $Image `
    bash scripts/build_layer.sh
